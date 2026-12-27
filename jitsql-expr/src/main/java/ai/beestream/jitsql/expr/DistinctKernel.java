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
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.kernels.Params;

/**
 * A hash set of packed group keys, in two uses.
 *
 * <p><b>Group by</b> ({@link #grouped}): groups of any number and any columns, by hashing. Each row's group
 * columns pack into one {@code long}; the rounds below place every group in the set, then {@link #accumulate}
 * adds each row's count and sums at its group's first slot. {@link #count} writes each slot's key once more
 * where it is its group's first slot, so the host reads groups, counts and sums from the count array alone.
 *
 * <p><b>Distinct count</b>: {@code COUNT(DISTINCT value)} per group of few groups: an open-addressing hash set of the pairs
 * {@code (group, value)}, packed into one {@code long}, then a count per group of the pairs in the set.
 *
 * <p>TornadoVM's atomics on its arrays return nothing, so rows insert in rounds without compare-and-swap. In
 * {@link #claim} every row not yet in walks from its pair's slot: a slot holding its pair means the pair is in;
 * at an empty slot it writes its pair, and racing writers may overwrite one another. {@link #verify} keeps the
 * rows that read their pair back; the others walk on next round. A verified slot is never written again, since
 * claims write only into slots they read as empty. Two rows with the same pair may still fill two slots in one
 * round, so {@link #count} counts a pair only at its first slot along its walk. {@link #unplaced} counts rows
 * still out after the rounds, which the host checks is zero. Once every row is in, the remaining rounds return
 * at once (see {@link HashBuildKernel}).
 *
 * <p>A walk stops after {@link #MAX_WALK} slots. A set sized for its rows is at most half full, where walks
 * are a few slots long; a longer walk means the set is full, as when there are more groups than its slots.
 * That walk raises the flags' full mark, after which no row walks again, and accumulating is skipped once a
 * row is left out, so a full set ends in an error from the host rather than in walks of the whole set.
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
    /** The most slots a row walks in one claim; a longer walk marks the set full. */
    public static final int MAX_WALK = 1024;
    public final Generated claim;
    public final Generated verify;
    public final Generated unplaced;
    public final Generated count;
    /** Group by: adds each row's count and sums at its group's slot; null for a distinct count. */
    public final Generated accumulate;
    /** Group by: the count, then one slot per sum. */
    public final int slots;
    /** Slots that are added (the count and the sums); the rest hold minima or maxima. */
    public final int sumSlots;
    /** True if the minima and maxima are in {@code int[] ext} ({@code i << bits} on), after {@code cnt}. */
    public final boolean ints;
    public final List<Extreme> extremes;
    /** Group by: per sum, its scale. */
    public final int[] sumScales;
    /** Group by: the largest magnitude one row adds to any sum. */
    public final java.math.BigInteger maxAbs;

    /**
     * Group by {@code groups}, counting rows and summing {@code sums}, in a set of {@code 1 << bits} slots.
     * The count array ({@link #groupCount} longs) holds slot {@code s}'s count at {@code s}, its sum {@code i}
     * at {@code (1 + i) << bits}, and its group's packed key at {@code slots << bits}, or {@link #EMPTY}.
     */
    public static DistinctKernel grouped(Inputs inputs, Expr predicate, List<Column> groups, List<Expr> sums, int bits) {
        return grouped(inputs, predicate, groups, sums, List.of(), bits);
    }

    /**
     * As above, with minima or maxima ({@link Extreme}) in the slots after the sums, kept with an atomic maximum:
     * the host's compare-and-swap, so such a kernel runs on the host only.
     */
    public static DistinctKernel grouped(Inputs inputs, Expr predicate, List<Column> groups, List<Expr> sums, List<Extreme.Want> extremes, int bits) {
        return new DistinctKernel(inputs, predicate, groups, null, sums, extremes, bits);
    }

    public DistinctKernel(Inputs inputs, Expr predicate, List<Column> groups, String value, int bits) {
        this(inputs, predicate, groups, value, null, List.of(), bits);
    }

    private DistinctKernel(Inputs inputs, Expr predicate, List<Column> groups, String value, List<Expr> sums, List<Extreme.Want> wants, int bits) {
        this.groups = List.copyOf(groups);
        this.bits = bits;
        boolean grouping = sums != null;
        Column v = grouping ? null : inputs.column(value);
        if (!grouping && v.type().kind() != SqlType.Kind.INTEGER && v.type().kind() != SqlType.Kind.DATE) {
            throw new UnsupportedOperationException("COUNT(DISTINCT " + value + ") of a non-integer column");
        }
        long vRange = grouping ? 1 : v.hi() - v.lo() + 1;
        cards = new long[groups.size()];
        String g = "0L";
        long total = 1;
        for (int i = 0; i < groups.size(); i++) {
            Column c = groups.get(i);
            boolean str = c.type().kind() == SqlType.Kind.STRING;
            if (str && c.dictionary() == null) {
                throw new UnsupportedOperationException("grouping by " + c.name() + ", a string column without a dictionary");
            }
            // Strings: the dictionary's codes, and NULL's after them.
            cards[i] = c.hi() - c.lo() + 1;
            String idx = str ? "(long) " + inputs.read(c.name()) : "((long) " + inputs.read(c.name()) + " - " + c.lo() + "L)";
            g = "(" + g + " * " + cards[i] + "L + " + idx + ")";
            if ((double) total * cards[i] > Long.MAX_VALUE / 2.0) {
                throw new UnsupportedOperationException("grouping by " + groups.stream().map(Column::name).toList() + ": the packed key needs more than 62 bits");
            }
            total *= cards[i];
        }
        String key;
        Codegen.Code[] codes = new Codegen.Code[0];
        if (grouping) {
            codes = sums.stream().map(inputs.codegen()::number).toArray(Codegen.Code[]::new);
            this.extremes = wants.stream().map(w -> new Extreme(inputs.codegen(), w)).toList();
            this.sumSlots = 1 + codes.length;
            this.ints = Extreme.allNarrow(extremes);
            this.slots = sumSlots + (ints ? 0 : extremes.size());
            if (((long) Math.max(slots + 1, extremes.size())) << bits > Integer.MAX_VALUE - 16) {
                throw new UnsupportedOperationException(slots + " sums of " + (1 << bits) + " groups");
            }
            this.groupCount = (slots + 1) << bits;
            key = g;
        } else {
            if (total > (1 << 24) || (double) total * vRange > Long.MAX_VALUE / 2.0) {
                throw new UnsupportedOperationException("COUNT(DISTINCT): " + total + " groups of " + vRange + " values");
            }
            this.extremes = List.of();
            this.ints = false;
            this.sumSlots = 0;
            this.slots = 0;
            this.groupCount = (int) total;
            key = "(" + g + " * " + vRange + "L + ((long) " + inputs.read(value) + " - " + v.lo() + "L))";
        }
        this.sumScales = java.util.Arrays.stream(codes).mapToInt(Codegen.Code::scale).toArray();
        java.math.BigInteger m = java.math.BigInteger.ONE;
        for (Codegen.Code c : codes) {
            m = m.max(c.maxAbs());
        }
        this.maxAbs = m;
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

        String roundHead = HashBuildKernel.roundHead(head);
        this.claim = new Generated("DistinctClaim", "claim", types, names, roundHead.replace("int placed = 0;", "int placed = 0;\n            int seen = 0;") + gate.open()
                + "                int s = pos.get(row);\n"
                + "                if (s != -2 && flags.get(2) == 0) {\n"
                + "                    long key = " + key + ";\n"
                + "                    if (s == -1) {\n"
                + "                        seen++;\n"
                + "                        s = " + hash + ";\n"
                + "                    }\n"
                + "                    boolean walk = true;\n"
                + "                    for (int n = 0; n < " + Math.min(mask + 1L, MAX_WALK) + " && walk; n++) {\n"
                + "                        long x = t.get(s);\n"
                + "                        if (x == key) {\n"
                + "                            s = -2;\n"
                + "                            placed++;\n"
                + "                            walk = false;\n"
                + "                        } else if (x == " + EMPTY + "L) {\n"
                + "                            t.set(s, key);\n"
                + "                            walk = false;\n"
                + "                        } else {\n"
                + "                            s = (s + 1) & " + mask + ";\n"
                + "                        }\n"
                + "                    }\n"
                + "                    if (walk) {\n"
                + "                        ctx.atomicAdd(flags, 2, 1);\n"
                + "                    }\n"
                + "                    pos.set(row, s);\n"
                + "                }\n"
                + gate.close() + HashBuildKernel.claimTail()).withPrefilter(inputs, predicate);
        this.verify = new Generated("DistinctVerify", "verify", types, names, roundHead + gate.open()
                + "                int s = pos.get(row);\n"
                + "                if (s >= 0) {\n"
                + "                    long key = " + key + ";\n"
                + "                    if (t.get(s) == key) {\n"
                + "                        pos.set(row, -2);\n"
                + "                        placed++;\n"
                + "                    }\n"
                + "                }\n"
                + gate.close() + HashBuildKernel.verifyTail()).withPrefilter(inputs, predicate);
        this.unplaced = new Generated("DistinctLeft", "left", types, names, head
                + "                if (pos.get(row) >= 0) {\n"
                + "                    ctx.atomicAdd(flags, 1, 1);\n"
                + "                }\n" + tail);
        if (grouping) {
            StringBuilder adds = new StringBuilder("                        ctx.atomicAdd(cnt, s, 1L);\n");
            for (int i = 0; i < codes.length; i++) {
                adds.append("                        ctx.atomicAdd(cnt, s + ").append((1 + i) << bits).append(", ").append(codes[i].asLong()).append(");\n");
            }
            for (int i = 0; i < extremes.size(); i++) {
                Extreme x = extremes.get(i);
                if (ints) {
                    adds.append("                        ").append(x.raiseInt("ext", "s + " + (i << bits))).append("\n");
                } else {
                    adds.append("                        ").append(x.guarded("ctx.atomicMax(cnt, s + " + ((sumSlots + i) << bits) + ", " + x.value + ");")).append("\n");
                }
            }
            // The set is final: every row walks to its group's first slot.
            List<String> at = new ArrayList<>(types);
            List<String> an = new ArrayList<>(names);
            at.set(at.size() - 3, "LongArray");
            an.set(an.size() - 3, "cnt");
            if (ints) {
                at.add(at.size() - 2, "int[]");
                an.add(an.size() - 2, "ext");
            }
            this.accumulate = new Generated("GroupAdd", "accumulate", at, an, head + gate.open()
                    + "                long key = " + key + ";\n"
                    + "                int s = " + hash + ";\n"
                    + "                boolean walk = flags.get(1) == 0;\n"
                    + "                for (int n = 0; n <= " + mask + " && walk; n++) {\n"
                    + "                    if (t.get(s) == key) {\n"
                    + adds
                    + "                        walk = false;\n"
                    + "                    } else {\n"
                    + "                        s = (s + 1) & " + mask + ";\n"
                    + "                    }\n"
                    + "                }\n"
                    + gate.close() + tail).withPrefilter(inputs, predicate);
        } else {
            this.accumulate = null;
        }
        String countHead = "        int tid = ctx.globalIdx;\n"
                + "        int threads = p.get(" + Params.GRID + ");\n"
                + "        if (tid < threads) {\n"
                + "            int n = p.get(" + Params.ROWS + ");\n"
                + "            for (int s = tid; s < n; s += threads) {\n";
        String keys = grouping ? "                long key = t.get(s);\n"
                + "                boolean first = key != " + EMPTY + "L;\n"
                + "                if (first) {\n"
                + "                    for (int q = " + hash + "; q != s && first; q = (q + 1) & " + mask + ") {\n"
                + "                        if (t.get(q) == key) {\n"
                + "                            first = false;\n"
                + "                        }\n"
                + "                    }\n"
                + "                }\n"
                + "                cnt.set(s + " + (slots << bits) + ", first ? key : " + EMPTY + "L);\n" : null;
        this.count = grouping ? new Generated("GroupKeys", "keys", List.of("LongArray", "LongArray", "IntArray"), List.of("t", "cnt", "p"), countHead + keys + tail)
                : new Generated("DistinctCount", "count", List.of("LongArray", "LongArray", "IntArray"), List.of("t", "cnt", "p"), countHead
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
    public long groupValue(long g, int i) {
        long rest = g;
        for (int j = groups.size() - 1; j > i; j--) {
            rest /= cards[j];
        }
        long idx = rest % cards[i];
        return idx + groups.get(i).lo();
    }
}
