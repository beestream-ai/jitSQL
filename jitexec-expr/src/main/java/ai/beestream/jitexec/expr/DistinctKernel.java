package ai.beestream.jitexec.expr;

import java.util.ArrayList;
import java.util.List;

import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.columnar.SqlType;
import ai.beestream.jitexec.kernels.Params;

/**
 * {@code COUNT(DISTINCT value)} per group of few groups: an open-addressing hash set of the pairs
 * {@code (group, value)}, packed into one {@code long}, then a count per group of the pairs in the set.
 *
 * <p>TornadoVM's atomics on its arrays return nothing, so rows insert in rounds without compare-and-swap. In
 * {@link #claim} every row not yet in walks from its pair's slot: a slot holding its pair means the pair is in;
 * at an empty slot it writes its pair, and racing writers may overwrite one another. {@link #verify} keeps the
 * rows that read their pair back; the others walk on next round. A verified slot is never written again, since
 * claims write only into slots they read as empty. Two rows with the same pair may still fill two slots in one
 * round, so {@link #count} counts a pair only at its first slot along its walk. {@link #unplaced} counts rows
 * still out after the rounds, which the host checks is zero.
 *
 * <p>Parameters of {@link #claim}, {@link #verify} and {@link #unplaced}: the inputs, the set
 * ({@code LongArray}, {@link #EMPTY} for a free slot), the row states ({@code IntArray}: -1 before the first
 * round, the slot last written, -2 once in), the flags ({@code IntArray}), then the {@code IntArray}
 * parameters ({@code ROWS}, {@code GRID}). Of {@link #count}: the set, the counts per group ({@code LongArray}),
 * then the parameters ({@code ROWS}: the set's slots, {@code GRID}).
 */
public final class DistinctKernel {
    /** A free slot: pairs are never negative. */
    public static final long EMPTY = -1L;

    public final List<Column> groups;
    /** Values per group column: a string column's dictionary size, an integer column's range. */
    public final long[] cards;
    public final int groupCount;
    public final int bits;
    public final Generated claim;
    public final Generated verify;
    public final Generated unplaced;
    public final Generated count;

    public DistinctKernel(Inputs inputs, Expr predicate, List<Column> groups, String value, int bits) {
        this.groups = List.copyOf(groups);
        this.bits = bits;
        Column v = inputs.column(value);
        if (v.type().kind() != SqlType.Kind.INTEGER && v.type().kind() != SqlType.Kind.DATE) {
            throw new UnsupportedOperationException("COUNT(DISTINCT " + value + ") of a non-integer column");
        }
        long vRange = v.hi() - v.lo() + 1;
        cards = new long[groups.size()];
        String g = "0L";
        long total = 1;
        for (int i = 0; i < groups.size(); i++) {
            Column c = groups.get(i);
            boolean str = c.type().kind() == SqlType.Kind.STRING;
            cards[i] = str ? c.dictionary().size() : c.hi() - c.lo() + 1;
            String idx = str ? "(long) " + inputs.read(c.name()) : "((long) " + inputs.read(c.name()) + " - " + c.lo() + "L)";
            g = "(" + g + " * " + cards[i] + "L + " + idx + ")";
            total *= cards[i];
        }
        if (total > (1 << 24) || (double) total * vRange > Long.MAX_VALUE / 2.0) {
            throw new UnsupportedOperationException("COUNT(DISTINCT): " + total + " groups of " + vRange + " values");
        }
        this.groupCount = (int) total;
        String key = "(" + g + " * " + vRange + "L + ((long) " + inputs.read(value) + " - " + v.lo() + "L))";
        int mask = (1 << bits) - 1;
        String hash = HashBuildKernel.hash(List.of("key"), bits);

        List<String> types = new ArrayList<>();
        List<String> names = new ArrayList<>();
        for (int i = 0; i < inputs.columns().size(); i++) {
            types.add(inputs.columns().get(i).wire().arrayClass);
            names.add("c" + i);
        }
        types.addAll(List.of("LongArray", "IntArray", "IntArray", "IntArray"));
        names.addAll(List.of("t", "pos", "flags", "p"));
        Inputs.Gate gate = inputs.gate(inputs.codegen(), predicate);
        String head = "        int tid = ctx.globalIdx;\n"
                + "        int threads = p.get(" + Params.GRID + ");\n"
                + "        if (tid < threads) {\n"
                + "            int rows = p.get(" + Params.ROWS + ");\n"
                + "            for (int row = tid; row < rows; row += threads) {\n";
        String tail = "            }\n        }\n";

        this.claim = new Generated("DistinctClaim", "claim", types, names, head + gate.open()
                + "                int s = pos.get(row);\n"
                + "                if (s != -2) {\n"
                + "                    long key = " + key + ";\n"
                + "                    if (s == -1) {\n"
                + "                        s = " + hash + ";\n"
                + "                    }\n"
                + "                    boolean walk = true;\n"
                + "                    for (int n = 0; n <= " + mask + " && walk; n++) {\n"
                + "                        long x = t.get(s);\n"
                + "                        if (x == key) {\n"
                + "                            s = -2;\n"
                + "                            walk = false;\n"
                + "                        } else if (x == " + EMPTY + "L) {\n"
                + "                            t.set(s, key);\n"
                + "                            walk = false;\n"
                + "                        } else {\n"
                + "                            s = (s + 1) & " + mask + ";\n"
                + "                        }\n"
                + "                    }\n"
                + "                    pos.set(row, s);\n"
                + "                }\n"
                + gate.close() + tail);
        this.verify = new Generated("DistinctVerify", "verify", types, names, head + gate.open()
                + "                int s = pos.get(row);\n"
                + "                if (s >= 0) {\n"
                + "                    long key = " + key + ";\n"
                + "                    if (t.get(s) == key) {\n"
                + "                        pos.set(row, -2);\n"
                + "                    }\n"
                + "                }\n"
                + gate.close() + tail);
        this.unplaced = new Generated("DistinctLeft", "left", types, names, head
                + "                if (pos.get(row) >= 0) {\n"
                + "                    ctx.atomicAdd(flags, 1, 1);\n"
                + "                }\n" + tail);
        String countHead = "        int tid = ctx.globalIdx;\n"
                + "        int threads = p.get(" + Params.GRID + ");\n"
                + "        if (tid < threads) {\n"
                + "            int n = p.get(" + Params.ROWS + ");\n"
                + "            for (int s = tid; s < n; s += threads) {\n";
        this.count = new Generated("DistinctCount", "count", List.of("LongArray", "LongArray", "IntArray"), List.of("t", "cnt", "p"), countHead
                + "                long key = t.get(s);\n"
                + "                if (key != " + EMPTY + "L) {\n"
                + "                    boolean first = true;\n"
                + "                    for (int q = " + hash + "; q != s && first; q = (q + 1) & " + mask + ") {\n"
                + "                        if (t.get(q) == key) {\n"
                + "                            first = false;\n"
                + "                        }\n"
                + "                    }\n"
                + "                    if (first) {\n"
                + "                        ctx.atomicAdd(cnt, (int) (key / " + vRange + "L), 1L);\n"
                + "                    }\n"
                + "                }\n" + tail);
    }

    /** Group index {@code g}'s value of group column {@code i}: a dictionary code, or the integer itself. */
    public long groupValue(int g, int i) {
        long rest = g;
        for (int j = groups.size() - 1; j > i; j--) {
            rest /= cards[j];
        }
        long idx = rest % cards[i];
        Column c = groups.get(i);
        return c.type().kind() == SqlType.Kind.STRING ? idx : idx + c.lo();
    }
}
