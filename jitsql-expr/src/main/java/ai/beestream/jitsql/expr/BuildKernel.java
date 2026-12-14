/*
 * Copyright (c) 2026 Beestream Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ai.beestream.jitsql.expr;

import java.util.ArrayList;
import java.util.List;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.kernels.Params;

/**
 * The build side of a join on a unique integer key: rows that pass the filter store their payload columns at
 * index {@code key - lo} of arrays sized to the key's range, the array-mode hash table of Velox.
 *
 * <p>The probe side needs to tell stored keys from missing ones. When a payload column's range leaves its
 * wire's minimum unused, that minimum marks a missing key (the arrays are filled with it before each build);
 * otherwise the build also writes a byte array of its own, 1 where a key is stored.
 *
 * <p>Kernel parameters: the inputs, then the payload arrays, then the presence array if there is one, then the
 * {@code IntArray} parameters ({@code ROWS}, {@code GRID}).
 */
public final class BuildKernel {
    public final Inputs inputs;
    public final String key;
    public final long lo;
    public final long hi;
    public final List<Column> payload;
    /** Index in {@link #payload} of the column that marks missing keys, or -1 for a presence array of its own. */
    public final int sentinelColumn;
    public final Generated kernel;
    /**
     * For a build whose keys must be unique: counts the keys stored into {@code flags[1]} (over the key range,
     * {@code ROWS} = the range), where the build counted its stored rows into {@code flags[0]}. Different counts
     * mean a key repeated, and a later row overwrote an earlier one. It counts only while {@code flags[2]} is 0:
     * the build's input is the same on every run, so one check is enough. Null when not checked.
     */
    public final Generated count;
    /** Sets {@code flags[2]} after the first {@link #count} (run on one row), so later runs skip it. Null when not checked. */
    public final Generated seal;

    /** The payload column that can mark missing keys with its wire's minimum, or -1. */
    public static int sentinelColumn(List<Column> payload) {
        for (int i = 0; i < payload.size(); i++) {
            Column c = payload.get(i);
            if (c.lo() > c.wire().min && c.wire() != WireType.I64) {
                return i;
            }
        }
        return -1;
    }

    /** The value a missing key holds in the presence column. */
    public long absent() {
        return sentinelColumn < 0 ? 0 : payload.get(sentinelColumn).wire().min;
    }

    /** Stores {@code payload} (inputs read at the row) at {@code key - lo} for rows passing {@code predicate}; the key spans {@code [lo, hi]}. */
    public BuildKernel(Inputs inputs, Expr predicate, String key, long lo, long hi, List<Column> payload) {
        this(inputs, predicate, key, lo, hi, payload, false);
    }

    /**
     * As {@link #BuildKernel(Inputs, Expr, String, long, long, List)}; with {@code unique}, the kernel also counts
     * its stored rows into an {@code IntArray flags} parameter before {@code p}, for {@link #count}.
     */
    public BuildKernel(Inputs inputs, Expr predicate, String key, long lo, long hi, List<Column> payload, boolean unique) {
        this.inputs = inputs;
        this.key = key;
        this.lo = lo;
        this.hi = hi;
        this.payload = List.copyOf(payload);
        if (hi - lo + 1 > Integer.MAX_VALUE - 16) {
            throw new UnsupportedOperationException("join key " + key + " spans " + (hi - lo + 1) + " values; array-mode joins are limited to 2^31");
        }
        this.sentinelColumn = sentinelColumn(payload);
        Codegen cg = inputs.codegen();
        Inputs.Gate gate = inputs.gate(cg, predicate);
        Column k = inputs.column(key);
        String idx = "(" + inputs.read(key) + " - " + lo + (k.wire() == WireType.I64 ? "L" : "") + ")";
        if (k.wire() == WireType.I64) {
            idx = "((int) " + idx + ")";
        }
        List<String> types = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int i = 0; i < inputs.columns().size(); i++) {
            types.add(inputs.columns().get(i).wire().arrayClass);
            names.add("c" + i);
        }
        StringBuilder stores = new StringBuilder();
        for (int i = 0; i < payload.size(); i++) {
            Column c = payload.get(i);
            types.add(c.wire().arrayClass);
            names.add("o" + i);
            // A joined value is held in an int or long local: narrow it back to the column's width.
            String cast = switch (c.wire()) {
                case I8 -> "(byte) ";
                case I16 -> "(short) ";
                case I32 -> "(int) ";
                case I64 -> "";
            };
            stores.append("                    o").append(i).append(".set(j, ").append(cast).append(inputs.read(c.name())).append(");\n");
        }
        if (sentinelColumn < 0) {
            types.add("ByteArray");
            names.add("present");
            stores.append("                    present.set(j, (byte) 1);\n");
        }
        if (unique) {
            types.add("IntArray");
            names.add("flags");
            stores.append("                    stored++;\n");
        }
        types.add("IntArray");
        names.add("p");
        String body = "        int t = ctx.globalIdx;\n"
                + "        int threads = p.get(" + Params.GRID + ");\n"
                + "        if (t < threads) {\n"
                + "            int rows = p.get(" + Params.ROWS + ");\n"
                + (unique ? "            int stored = 0;\n" : "")
                + "            for (int row = t; row < rows; row += threads) {\n"
                + gate.open()
                + "                    int j = " + idx + ";\n"
                + stores
                + gate.close()
                + "            }\n"
                + (unique ? "            if (stored != 0) {\n                ctx.atomicAdd(flags, 0, stored);\n            }\n" : "")
                + "        }\n";
        this.kernel = new Generated("Build", "build", types, names, body).withPrefilter(inputs, predicate);
        if (unique) {
            WireType pw = sentinelColumn < 0 ? WireType.I8 : payload.get(sentinelColumn).wire();
            String absent = absent() + (pw == WireType.I64 ? "L" : "");
            String countBody = "        int t = ctx.globalIdx;\n"
                    + "        int threads = p.get(" + Params.GRID + ");\n"
                    + "        if (t < threads && flags.get(2) == 0) {\n"
                    + "            int n = p.get(" + Params.ROWS + ");\n"
                    + "            int stored = 0;\n"
                    + "            for (int k = t; k < n; k += threads) {\n"
                    + "                if (present.get(k) != " + absent + ") {\n"
                    + "                    stored++;\n"
                    + "                }\n"
                    + "            }\n"
                    + "            if (stored != 0) {\n"
                    + "                ctx.atomicAdd(flags, 1, stored);\n"
                    + "            }\n"
                    + "        }\n";
            this.count = new Generated("BuildCount", "count", List.of(pw.arrayClass, "IntArray", "IntArray"), List.of("present", "flags", "p"), countBody);
            String sealBody = "        int t = ctx.globalIdx;\n"
                    + "        int threads = p.get(" + Params.GRID + ");\n"
                    + "        if (t < threads) {\n"
                    + "            int n = p.get(" + Params.ROWS + ");\n"
                    + "            for (int k = t; k < n; k += threads) {\n"
                    + "                flags.set(2, 1);\n"
                    + "            }\n"
                    + "        }\n";
            this.seal = new Generated("BuildSeal", "seal", List.of("IntArray", "IntArray"), List.of("flags", "p"), sealBody);
        } else {
            this.count = null;
            this.seal = null;
        }
    }
}
