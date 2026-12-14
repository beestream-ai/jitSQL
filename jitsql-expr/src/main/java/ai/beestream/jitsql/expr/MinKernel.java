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
 * The minimum of a 32-bit column per key (a {@code MIN} aggregate), without atomics. Each {@link #round} lowers
 * a key's stored value to any row's smaller value; racing rows leave one of theirs, so the stored value only
 * falls, and takes at most as many rounds as a key has distinct values. {@link #check} then counts the rows still
 * below their key's value, which the host requires to be zero.
 *
 * <p>Parameters of both: the inputs, the stored values ({@code IntArray}, {@link #ABSENT} before any row), the
 * flags ({@code IntArray}: the count lands in element 0), then the {@code IntArray} parameters ({@code ROWS},
 * {@code GRID}).
 */
public final class MinKernel {
    /** The stored value of a key with no rows. */
    public static final int ABSENT = Integer.MAX_VALUE;
    /** Rounds; a key with more distinct values may need more, which the check reports. */
    public static final int ROUNDS = 8;

    public final long lo;
    public final int keys;
    public final Generated round;
    public final Generated check;

    public MinKernel(Inputs inputs, Expr predicate, String key, String value) {
        Column k = inputs.column(key);
        Column v = inputs.column(value);
        if (v.lo() <= Integer.MIN_VALUE || v.hi() >= ABSENT) {
            throw new UnsupportedOperationException("MIN of " + value + ": its values must fit in 32 bits");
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
        types.addAll(List.of("IntArray", "IntArray", "IntArray"));
        names.addAll(List.of("rep", "flags", "p"));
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
        this.round = new Generated("MinRound", "round", types, names, head
                + "                    if (x < rep.get(k)) {\n                        rep.set(k, x);\n                    }\n" + tail).withPrefilter(inputs, predicate);
        this.check = new Generated("MinCheck", "check", types, names, head
                + "                    if (x < rep.get(k)) {\n                        ctx.atomicAdd(flags, 0, 1);\n                    }\n" + tail).withPrefilter(inputs, predicate);
    }
}
