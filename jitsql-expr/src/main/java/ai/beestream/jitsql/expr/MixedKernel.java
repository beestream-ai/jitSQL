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
 * Whether the values of an integer column are not all the same per key (a {@code MIXED} aggregate), in two
 * passes without atomics. {@link #claim} stores each row's value at its key: rows race, and one value stays.
 * {@link #mark} then sets the key's flag where a row's value differs from it. A key whose values are all the
 * same keeps flag 0; one with two or more different values has a row that differs from whichever value stayed.
 *
 * <p>Kernel parameters of both: the inputs, the stored values ({@code IntArray}, {@link #ABSENT} for keys with
 * no rows), the flags ({@code ByteArray}), then the {@code IntArray} parameters ({@code ROWS}, {@code GRID}).
 */
public final class MixedKernel {
    /** The stored value of a key with no rows. */
    public static final int ABSENT = Integer.MIN_VALUE;

    public final long lo;
    public final int keys;
    public final Generated claim;
    public final Generated mark;

    public MixedKernel(Inputs inputs, Expr predicate, String key, String value) {
        Column k = inputs.column(key);
        Column v = inputs.column(value);
        if (v.wire() == WireType.I64 || v.lo() <= ABSENT) {
            throw new UnsupportedOperationException("MIXED of " + value + ": its values must fit in 32 bits");
        }
        this.lo = k.lo();
        long n = k.hi() - lo + 1;
        if (n > Integer.MAX_VALUE - 16) {
            throw new UnsupportedOperationException("key " + key + " spans " + n + " values");
        }
        this.keys = (int) n;
        Inputs.Gate gate = inputs.gate(inputs.codegen(), predicate);
        List<String> types = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int i = 0; i < inputs.columns().size(); i++) {
            types.add(inputs.columns().get(i).wire().arrayClass);
            names.add("c" + i);
        }
        types.addAll(List.of("IntArray", "ByteArray", "IntArray"));
        names.addAll(List.of("rep", "flag", "p"));
        String idx = "(" + inputs.read(key) + " - " + lo + (k.wire() == WireType.I64 ? "L" : "") + ")";
        if (k.wire() == WireType.I64) {
            idx = "((int) " + idx + ")";
        }
        String head = "        int t = ctx.globalIdx;\n"
                + "        int threads = p.get(" + Params.GRID + ");\n"
                + "        if (t < threads) {\n"
                + "            int rows = p.get(" + Params.ROWS + ");\n"
                + "            for (int row = t; row < rows; row += threads) {\n"
                + gate.open()
                + "                    int k = " + idx + ";\n"
                + "                    int x = (int) " + inputs.read(value) + ";\n";
        String tail = gate.close() + "            }\n        }\n";
        this.claim = new Generated("MixedClaim", "claim", types, names, head + "                    rep.set(k, x);\n" + tail).withPrefilter(inputs, predicate);
        this.mark = new Generated("MixedMark", "mark", types, names, head
                + "                    if (rep.get(k) != x) {\n                        flag.set(k, (byte) 1);\n                    }\n" + tail).withPrefilter(inputs, predicate);
    }
}
