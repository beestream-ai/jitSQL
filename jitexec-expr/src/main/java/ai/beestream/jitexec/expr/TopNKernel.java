package ai.beestream.jitexec.expr;

import java.util.ArrayList;
import java.util.List;

import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.kernels.Params;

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
    public final Generated kernel;

    /**
     * @param keyLo   the key's lowest value (value 0 is {@code index + keyLo})
     * @param slots   slot arrays of the keyed aggregate
     * @param present slot whose non-zero value marks keys with rows
     * @param deps    dependent columns
     * @param offsets per dependent column, what to add to a key index to index its array
     */
    public TopNKernel(long keyLo, int slots, int present, List<Column> deps, List<Long> offsets, List<Order> order, int limit) {
        if (limit < 1 || limit > 1024) {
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
                + "            int worst = 0;\n"
                + declW
                + "            for (int k = t; k < n; k += threads) {\n"
                + "                if (" + exists + ") {\n"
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
