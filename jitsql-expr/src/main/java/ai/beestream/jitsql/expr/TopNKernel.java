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
import ai.beestream.jitsql.kernels.Params;

/**
 * The first {@code limit} keys of a {@link KeyedAggregateKernel}'s result in a sort order, found in one pass:
 * thread {@code t} scans keys {@code t, t + threads, ...} that have rows and keeps its own best {@code limit}
 * candidates; the host merges the {@code threads * limit} candidates.
 *
 * <p>Values are numbered: 0 is the key itself, {@code 1 .. deps} are columns that depend on the key (stored by a
 * join's build at {@code key - lo + offset}), then one per slot. Every candidate's values are written out as
 * longs, value {@code v} of candidate {@code i} at {@code v * threads * limit + i}; a candidate with no key
 * has key index -1.
 *
 * <p>A condition on the values ({@code HAVING}) limits the candidates to keys that pass it. In collect mode
 * (no sort order) every thread keeps its first {@code limit} candidates, and writes at
 * {@code cand[threads * limit + t]} a 1 if it had more: the host then has every key that passes, unless a
 * thread overflowed.
 *
 * <p>Kernel parameters: the slot arrays, the dependent arrays, the candidate key indexes ({@code IntArray}),
 * the candidate values ({@code LongArray}), then the {@code IntArray} parameters ({@code ROWS}: the keys,
 * {@code GRID}: threads).
 */
public final class TopNKernel {
    /** One sort key: a value number and its direction. */
    public record Order(int value, boolean descending) {
    }

    public final int limit;
    public final int values;
    /** True if every passing key is kept (no sort order), with per-thread overflow flags after the candidates. */
    public final boolean collect;
    public final Generated kernel;

    public TopNKernel(long keyLo, int slots, int present, List<Column> deps, List<Long> offsets, List<Order> order, int limit) {
        this(keyLo, slots, present, deps, offsets, order, limit, null, null, false);
    }

    /**
     * @param keyLo   the key's lowest value (value 0 is {@code index + keyLo})
     * @param slots   slot arrays of the keyed aggregate
     * @param present slot whose non-zero value marks keys with rows
     * @param deps    dependent columns
     * @param offsets per dependent column, what to add to a key index to index its array
     */
    /**
     * @param having       condition on the values, or null
     * @param valueColumns per value number, a column describing it (name, type, range), for {@code having}
     * @param collect      keep every passing key rather than the best {@code limit}; {@code order} must be empty
     */
    public TopNKernel(long keyLo, int slots, int present, List<Column> deps, List<Long> offsets, List<Order> order, int limit, Expr having,
            List<Column> valueColumns, boolean collect) {
        if (collect && !order.isEmpty()) {
            throw new IllegalArgumentException("collect mode has no sort order");
        }
        this.collect = collect;
        if (limit < 1 || limit > (collect ? 4096 : 1024)) {
            throw new UnsupportedOperationException("top-N on the device needs a limit from 1 to 1024, not " + limit);
        }
        this.limit = limit;
        this.values = 1 + deps.size() + slots;
        List<String> types = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int s = 0; s < slots; s++) {
            types.add("LongArray");
            names.add("s" + s);
        }
        for (int d = 0; d < deps.size(); d++) {
            types.add(deps.get(d).wire().arrayClass);
            names.add("d" + d);
        }
        types.add("IntArray");
        names.add("cand");
        types.add("LongArray");
        names.add("vals");
        types.add("IntArray");
        names.add("p");
        List<java.util.function.Function<String, String>> value = new ArrayList<>();
        value.add(k -> "((long) " + k + " + " + keyLo + "L)");
        for (int d = 0; d < deps.size(); d++) {
            int dd = d;
            long off = offsets.get(d);
            value.add(k -> "((long) d" + dd + ".get(" + (off == 0 ? k : k + " + " + off) + "))");
        }
        for (int s = 0; s < slots; s++) {
            int ss = s;
            value.add(k -> "s" + ss + ".get(" + k + ")");
        }
        int K = limit;
        // better(a, b): a sorts before b. a and b name per-order-key value sources.
        java.util.function.BiFunction<List<String>, List<String>, String> better = (a, b) -> {
            String acc = "false";
            for (int i = order.size() - 1; i >= 0; i--) {
                String gt = order.get(i).descending() ? ">" : "<";
                acc = "(" + a.get(i) + " " + gt + " " + b.get(i) + " || (" + a.get(i) + " == " + b.get(i) + " && " + acc + "))";
            }
            return acc;
        };
        List<String> atK = new ArrayList<>();
        List<String> w = new ArrayList<>();
        List<String> x = new ArrayList<>();
        StringBuilder declW = new StringBuilder();
        StringBuilder loadW = new StringBuilder();
        StringBuilder loadX = new StringBuilder();
        StringBuilder setW = new StringBuilder();
        for (int i = 0; i < order.size(); i++) {
            atK.add(value.get(order.get(i).value()).apply("k"));
            w.add("w" + i);
            x.add("x" + i);
            declW.append("            long w").append(i).append(" = 0L;\n");
            loadW.append("        w").append(i).append(" = ").append(value.get(order.get(i).value()).apply("cw")).append(";\n");
            loadX.append("            long x").append(i).append(" = ").append(value.get(order.get(i).value()).apply("cj")).append(";\n");
            setW.append("                w").append(i).append(" = x").append(i).append(";\n");
        }
        String recompute = indent("worst = 0;\nint cw = cand.get(base);\n" + loadW
                + "for (int j = 1; j < " + K + "; j++) {\n    int cj = cand.get(base + j);\n" + loadX.toString().replace("            ", "    ")
                + "    if (" + better.apply(w, x) + ") {\n        worst = j;\n" + setW.toString().replace("                ", "        ") + "    }\n}\n",
                "                        ");
        StringBuilder out = new StringBuilder();
        for (int v = 0; v < values; v++) {
            out.append("                    vals.set(").append(v == 0 ? "" : v + " * total + ").append("base + j, ").append(value.get(v).apply("c")).append(");\n");
        }
        String exists = "s" + present + ".get(k) != 0L";
        if (having != null) {
            List<String> reads = new ArrayList<>();
            for (int v = 0; v < values; v++) {
                reads.add(value.get(v).apply("k"));
            }
            exists = exists + " && (" + Codegen.withReads(valueColumns, reads).condition(having).src() + ")";
        }
        String body = "        int t = ctx.globalIdx;\n"
                + "        int threads = p.get(" + Params.GRID + ");\n"
                + "        if (t < threads) {\n"
                + "            int n = p.get(" + Params.ROWS + ");\n"
                + "            int base = t * " + K + ";\n"
                + "            int total = threads * " + K + ";\n"
                + "            for (int j = 0; j < " + K + "; j++) {\n"
                + "                cand.set(base + j, -1);\n"
                + "            }\n"
                + "            int filled = 0;\n"
                + "            int seen = 0;\n"
                + "            int worst = 0;\n"
                + declW
                + "            for (int k = t; k < n; k += threads) {\n"
                + "                if (" + exists + ") {\n"
                + "                    seen++;\n"
                + "                    if (filled < " + K + ") {\n"
                + "                        cand.set(base + filled, k);\n"
                + "                        filled++;\n"
                + "                        if (filled == " + K + ") {\n"
                + indent(recompute.strip() + "\n", "    ")
                + "                        }\n"
                + "                    } else if (" + better.apply(atK, w) + ") {\n"
                + "                        cand.set(base + worst, k);\n"
                + recompute
                + "                    }\n"
                + "                }\n"
                + "            }\n"
                + "            for (int j = 0; j < " + K + "; j++) {\n"
                + "                int c = cand.get(base + j);\n"
                + "                if (c >= 0) {\n"
                + out
                + "                }\n"
                + "            }\n"
                + (collect ? "            cand.set(total + t, seen > " + K + " ? 1 : 0);\n" : "")
                + "        }\n";
        this.kernel = new Generated("TopN", "top", types, names, body);
    }

    private static String indent(String s, String by) {
        StringBuilder b = new StringBuilder();
        for (String l : s.split("\n")) {
            if (!l.isBlank()) {
                b.append(by).append(l.strip()).append('\n');
            }
        }
        return b.toString();
    }
}
