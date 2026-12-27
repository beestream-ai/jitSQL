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
package ai.beestream.jitsql.runtime;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.List;
import java.util.Set;

import ai.beestream.jitsql.columnar.Batch;
import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.expr.AggregateKernel;
import ai.beestream.jitsql.expr.BuildKernel;
import ai.beestream.jitsql.expr.Codegen;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.expr.HashBuildKernel;
import ai.beestream.jitsql.expr.Inputs;
import ai.beestream.jitsql.expr.DistinctKernel;
import ai.beestream.jitsql.expr.Extreme;
import ai.beestream.jitsql.expr.KeyedAggregateKernel;
import ai.beestream.jitsql.expr.MinKernel;
import ai.beestream.jitsql.expr.MixedKernel;
import ai.beestream.jitsql.expr.TopNKernel;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.Table;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * A plan with joins, lowered to pipelines: each join's build side becomes a pipeline that stores its rows in
 * key-indexed arrays ({@link BuildKernel}), built inner joins first, and the outermost pipeline probes them and
 * aggregates.
 *
 * <p>The aggregate runs one of two ways. With few groups (string keys and small integer ranges) it is a fused
 * per-thread aggregate ({@link AggregateKernel}), as without joins. Grouped by one wide integer key, plus
 * columns a join on that key brings in (which the key determines), it sums atomically per key
 * ({@link KeyedAggregateKernel}); then it needs {@code ORDER BY ... LIMIT}, which a device top-N pass serves
 * ({@link TopNKernel}).
 *
 * <p>Column names must be unique across the joined tables, as in TPC-H.
 */
final class JoinPlan {
    /** One scan with its filters and the joins it probes. */
    static final class Pipeline {
        Table table;
        /** Columns decoded from the table. */
        List<Column> rowColumns;
        /** Builds this pipeline probes, in probe order. */
        final List<Stage> joins = new ArrayList<>();
        Inputs inputs;
        Expr predicate;
    }

    /**
     * A join's build side: a key-indexed array build ({@link #kernel}), or for a join on several keys a hash
     * table of row ids ({@link #hash}), whose payload the probe reads from the build table's own row arrays.
     */
    static final class Stage {
        /** Claim and verify rounds of a hash build; a table at most half full needs far fewer. */
        static final int HASH_ROUNDS = 24;

        Pipeline pipe;
        BuildKernel kernel;
        /** The build's key column (one key), for checking that the probe's compares with it. */
        Column keyColumn;
        HashBuildKernel hash;
        /** An aggregate's build: per-key count (the presence) and sums, indexed by {@code key - lo}. */
        KeyedAggregateKernel agg;
        /** Aggregate stage: the slot columns, the count first. */
        List<Column> aggColumns;
        /** Aggregate stage: check every run that no count passes its column's bound. */
        boolean countCheck;
        /** A {@code MIXED} aggregate's build: the stored values (the presence), then the flags. */
        MixedKernel mixed;
        /** A {@code MIN} aggregate's build: the minimum per key (the presence and the payload). */
        MinKernel min;
        /** Hash stage: the build table's key columns and the payload, read at the row id. */
        List<Column> hashColumns;
        private IntArray hashFlags;
        /** True once the first run has checked an inner join's build keys for repeats. */
        private boolean uniqueChecked;
        /** What the first run found wrong with an inner join's build keys, or null: every later run fails with it too. */
        private String repeats;
        /** The probe side's key column name. */
        String probeKey;
        /** Marks missing keys: a payload column, or a byte column of its own. */
        Column presence;
        boolean ownPresence;

        int keys() {
            return agg != null ? agg.keys : mixed != null ? mixed.keys : min != null ? min.keys : (int) (kernel.hi - kernel.lo + 1);
        }

        /** The lowest key: index 0 of the key-indexed arrays. */
        long lo() {
            return agg != null ? agg.lo : mixed != null ? mixed.lo : min != null ? min.lo : kernel.lo;
        }

        /** The presence value of a key with no build rows. */
        long absent() {
            return mixed != null ? MixedKernel.ABSENT : min != null ? MinKernel.ABSENT : agg != null ? 0 : kernel.absent();
        }

        /** The columns a probe of this stage can read. */
        List<Column> payloadColumns() {
            return hash != null ? hashColumns : agg != null || mixed != null || min != null ? aggColumns : kernel.payload;
        }

        /** The arrays this build writes (payload, then its own presence array), by column name. */
        List<Column> outputs() {
            if (hash != null) {
                return List.of(presence);
            }
            if (mixed != null || min != null) {
                return aggColumns;
            }
            List<Column> out = new ArrayList<>(agg != null ? aggColumns : kernel.payload);
            if (ownPresence) {
                out.add(presence);
            }
            return out;
        }

        /** Allocates the arrays this build owns, by name: the key-indexed arrays, or the hash table. */
        Map<String, TornadoNativeArray> allocate() {
            Map<String, TornadoNativeArray> m = new LinkedHashMap<>();
            if (hash != null) {
                m.put(presence.name(), new IntArray(1 << hash.bits));
            } else {
                for (Column c : outputs()) {
                    m.put(c.name(), c.wire().allocate(keys()));
                }
            }
            return m;
        }

        /** The build table's row arrays a probe of this stage reads in place (a hash stage's keys and payload). */
        Map<String, TornadoNativeArray> borrowed(Batch buildTable) {
            Map<String, TornadoNativeArray> m = new LinkedHashMap<>();
            if (hash != null) {
                hashColumns.forEach(c -> m.put(c.name(), buildTable.array(c.name())));
            }
            return m;
        }

        /**
         * Adds this build's tasks to {@code g}: reset and build, or for a hash table reset, claim and verify
         * rounds, and a count of unplaced rows. {@code inputs} are the build pipeline's arrays and {@code arrays}
         * this stage's own.
         */
        void addBuild(Tasks t, String task, Object[] inputs, Map<String, TornadoNativeArray> arrays) {
            int rows = (int) pipe.table.rows();
            if (min != null) {
                TornadoNativeArray rep = arrays.get(aggColumns.get(0).name());
                hashFlags = new IntArray(2);
                t.toDevice(hashFlags);
                t.fill(task + "r", rep, WireType.I32, keys(), MinKernel.ABSENT);
                t.fill(task + "f", hashFlags, WireType.I32, 2, 0);
                List<Object> args = new ArrayList<>(Arrays.asList(inputs));
                args.addAll(List.of(rep, hashFlags, t.params(rows)));
                for (int r = 0; r < MinKernel.ROUNDS; r++) {
                    t.kernel(task + "m" + r, min.round, args.toArray());
                }
                t.kernel(task + "c", min.check, args.toArray());
                t.toHost(hashFlags);
                return;
            }
            if (mixed != null) {
                TornadoNativeArray rep = arrays.get(aggColumns.get(0).name());
                TornadoNativeArray flag = arrays.get(aggColumns.get(1).name());
                t.fill(task + "r", rep, WireType.I32, keys(), MixedKernel.ABSENT);
                t.fill(task + "z", flag, WireType.I8, keys(), 0);
                List<Object> args = new ArrayList<>(Arrays.asList(inputs));
                args.addAll(List.of(rep, flag, t.params(rows)));
                t.kernel(task + "c", mixed.claim, args.toArray());
                t.kernel(task + "m", mixed.mark, args.toArray());
                return;
            }
            if (agg != null) {
                List<Object> args = new ArrayList<>(Arrays.asList(inputs));
                for (int s = 0; s < aggColumns.size(); s++) {
                    TornadoNativeArray slot = arrays.get(aggColumns.get(s).name());
                    t.fill(task + "z" + s, slot, WireType.I64, keys(), 0);
                    args.add(slot);
                }
                if (ownPresence) {
                    TornadoNativeArray present = arrays.get(presence.name());
                    t.fill(task + "p", present, presence.wire(), keys(), 0);
                    args.add(present);
                }
                args.add(t.params(rows));
                t.kernel(task, agg.kernel, args.toArray());
                if (countCheck) {
                    hashFlags = new IntArray(2);
                    t.toDevice(hashFlags);
                    t.fill(task + "f", hashFlags, WireType.I32, 2, 0);
                    TornadoNativeArray count = arrays.get(aggColumns.get(0).name());
                    t.kernel(task + "k", countCheckKernel(aggColumns.get(0).hi()), count, hashFlags, t.params(keys()));
                    t.toHost(hashFlags);
                }
                return;
            }
            if (hash == null) {
                t.fill(task + "fill", arrays.get(presence.name()), presence.wire(), keys(), kernel.absent());
                List<Object> args = new ArrayList<>(Arrays.asList(inputs));
                outputs().forEach(c -> args.add(arrays.get(c.name())));
                if (kernel.count != null) {
                    // flags[2] stays set once the first run has checked the keys; only the counts are reset.
                    hashFlags = new IntArray(3);
                    hashFlags.init(0);
                    t.toDevice(hashFlags);
                    t.fill(task + "f", hashFlags, WireType.I32, 2, 0);
                    args.add(hashFlags);
                }
                args.add(t.params(rows));
                t.kernel(task, kernel.kernel, args.toArray());
                if (kernel.count != null) {
                    t.kernel(task + "k", kernel.count, arrays.get(presence.name()), hashFlags, t.params(keys()));
                    t.kernel(task + "s", kernel.seal, hashFlags, t.params(1));
                    t.toHost(hashFlags);
                }
                return;
            }
            IntArray table = (IntArray) arrays.get(presence.name());
            IntArray pos = new IntArray(rows);
            hashFlags = new IntArray(HashBuildKernel.FLAGS);
            t.toDevice(pos, hashFlags);
            t.fill(task + "t", table, WireType.I32, 1 << hash.bits, -1);
            t.fill(task + "p", pos, WireType.I32, rows, -1);
            t.fill(task + "f", hashFlags, WireType.I32, HashBuildKernel.FLAGS, 0);
            IntArray p = t.params(rows);
            List<Object> args = new ArrayList<>(Arrays.asList(inputs));
            args.addAll(List.of(table, pos, hashFlags, p));
            Object[] a = args.toArray();
            t.rounds(task, HASH_ROUNDS, hash.claim, hash.verify, hash.count, hashFlags, a);
            t.toHost(hashFlags);
        }

        private static ai.beestream.jitsql.expr.Generated countCheckKernel(long hi) {
            String body = "        int t = ctx.globalIdx;\n"
                    + "        int threads = p.get(" + ai.beestream.jitsql.kernels.Params.GRID + ");\n"
                    + "        if (t < threads) {\n"
                    + "            int n = p.get(" + ai.beestream.jitsql.kernels.Params.ROWS + ");\n"
                    + "            for (int k = t; k < n; k += threads) {\n"
                    + "                if (c.get(k) > " + hi + "L) {\n"
                    + "                    f.set(0, 1);\n"
                    + "                }\n"
                    + "            }\n"
                    + "        }\n";
            return new ai.beestream.jitsql.expr.Generated("CountCheck", "check", List.of("LongArray", "IntArray", "IntArray"), List.of("c", "f", "p"), body);
        }

        /** Throws if the last build found repeated keys for an inner join, left rows unplaced, or a count too big. */
        void check() {
            if (min != null && hashFlags.get(0) != 0) {
                throw new IllegalStateException(pipe.table.def().name() + ": MIN " + aggColumns.get(0).name() + " needs more than " + MinKernel.ROUNDS + " rounds");
            }
            if (agg != null && countCheck && hashFlags.get(0) != 0) {
                throw new IllegalStateException(pipe.table.def().name() + ": a key has more than " + aggColumns.get(0).hi() + " rows to count; grouping by "
                        + aggColumns.get(0).name() + " takes at most that many");
            }
            if (hash == null) {
                if (kernel != null && kernel.count != null && !uniqueChecked) {
                    uniqueChecked = true;
                    if (hashFlags.get(0) != hashFlags.get(1)) {
                        repeats = pipe.table.def().name() + ": the join key " + kernel.key + " repeats (" + hashFlags.get(0) + " rows for "
                                + hashFlags.get(1) + " keys); an inner join needs it unique";
                    }
                }
                if (repeats != null) {
                    throw new IllegalStateException(repeats);
                }
                return;
            }
            if (hashFlags.get(0) != 0) {
                throw new IllegalStateException(pipe.table.def().name() + ": the join keys " + hash.keys + " repeat; an inner join needs them unique");
            }
            if (hashFlags.get(1) != 0) {
                throw new IllegalStateException(pipe.table.def().name() + ": " + hashFlags.get(1) + " rows found no hash slot in " + HASH_ROUNDS + " rounds");
            }
        }
    }

    enum Sink {
        DENSE, KEYED, DISTINCT
    }

    final Engine engine;
    /** Local memory a work-group may use on the device the plan runs on. */
    final long localMemory;
    /** Builds in execution order: a build's inner joins come before it. */
    final List<Stage> stages = new ArrayList<>();
    final Pipeline probe;
    Sink sink;
    final List<String> groupBy;
    final List<Agg> aggs;
    final List<String> sortBy;
    final int limit;

    // DENSE
    AggregatePlan dense;
    AggregateKernel denseKernel;

    /** The distinct-count sink's kernels. */
    DistinctKernel distinct;
    /** Claim and verify rounds of the distinct-count set. */
    static final int DISTINCT_ROUNDS = 24;

    /** The result of a distinct count: {@code cnt[g]} pairs in group {@code g}. */
    Result finishDistinct(long[] cnt) {
        return finishDistinct(cnt, null);
    }

    /** As above, with the minima and maxima's {@code int[]} ({@link #newExtremes}), if any. */
    Result finishDistinct(long[] cnt, int[] ext) {
        if (distinct.accumulate != null) {
            return finishGrouped(cnt, ext);
        }
        int n = 0;
        for (long c : cnt) {
            if (c != 0) {
                n++;
            }
        }
        long[][] raw = new long[groupBy.size()][n];
        long[] counts = new long[n];
        for (int g = 0, j = 0; g < cnt.length; g++) {
            if (cnt[g] == 0) {
                continue;
            }
            for (int i = 0; i < groupBy.size(); i++) {
                raw[i][j] = distinct.groupValue(g, i);
            }
            counts[j++] = cnt[g];
        }
        List<Result.Values> values = new ArrayList<>();
        for (int i = 0; i < groupBy.size(); i++) {
            values.add(AggregatePlan.column(distinct.groups.get(i), raw[i]));
        }
        values.add(new Result.Longs(counts, null, Result.Kind.INTEGER, 0));
        return AggregatePlan.sortAndLimit(Result.ofColumns(outputColumns(), values, n), sortBy, limit);
    }

    /**
     * Adds a batch's distinct-count tasks to {@code g}: reset the row states and flags, the insert rounds, and a
     * count of rows left out (into {@code flags[1]}, which the graph copies back; {@code flags[2]} marks the set
     * full). {@code params} holds the batch's rows; returns the flags.
     */
    IntArray addDistinctProbe(Tasks t, Object[] in, LongArray set, LongArray cnt, int capRows, IntArray params) {
        return addDistinctProbe(t, in, set, cnt, null, capRows, params);
    }

    /** As above, with the minima and maxima's {@code int[]} ({@link #newExtremes}), zeroed here, if any. */
    IntArray addDistinctProbe(Tasks t, Object[] in, LongArray set, LongArray cnt, int[] ext, int capRows, IntArray params) {
        IntArray pos = new IntArray(capRows);
        IntArray flags = new IntArray(HashBuildKernel.FLAGS);
        t.toDevice(pos, flags);
        t.fill("dpos", pos, WireType.I32, capRows, -1);
        t.fill("dflags", flags, WireType.I32, HashBuildKernel.FLAGS, 0);
        if (ext != null) {
            t.toDevice(ext);
            t.zeroInts("dext", ext, ext.length);
        }
        List<Object> args = new ArrayList<>(Arrays.asList(in));
        args.addAll(List.of(set, pos, flags, params));
        Object[] a = args.toArray();
        t.rounds("d", DISTINCT_ROUNDS, distinct.claim, distinct.verify, distinct.unplaced, flags, a);
        if (distinct.accumulate != null) {
            List<Object> add = new ArrayList<>(Arrays.asList(in));
            add.add(set);
            add.add(cnt);
            if (ext != null) {
                add.add(ext);
            }
            add.add(flags);
            add.add(params);
            t.kernel("dadd", distinct.accumulate, add.toArray());
        }
        t.toHost(flags);
        if (ext != null) {
            t.toHost(ext);
        }
        return flags;
    }

    /** Adds the per-group count of the set's pairs into {@code cnt}, which the graph copies back. */
    void addDistinctCount(Tasks t, LongArray set, LongArray cnt) {
        t.kernel("dcount", distinct.count, set, cnt, t.params(1 << distinct.bits));
        t.toHost(cnt);
    }

    /** Throws if a batch left rows out of the distinct-count set. */
    void checkDistinct(IntArray flags) {
        if (flags.get(2) != 0) {
            String what = distinct.accumulate != null ? "GROUP BY " + groupBy : "COUNT(DISTINCT) by " + groupBy;
            throw new IllegalStateException(what + " over " + probe.table.def().name() + " has more groups than its hash table of " + (1 << distinct.bits)
                    + " slots holds; a hash group-by holds at most " + (1 << 24) + " groups");
        }
        if (flags.get(1) != 0) {
            throw new IllegalStateException(flags.get(1) + " rows found no slot in the " + (distinct.accumulate != null ? "group" : "COUNT(DISTINCT)") + " set in "
                    + DISTINCT_ROUNDS + " rounds");
        }
    }

    /** Group names of the outer aggregate (an aggregate's build bounds a count grouped by). */
    private final Set<String> groupNames = new LinkedHashSet<>();
    /** Values a count may take where it is grouped by. */
    static final int COUNT_GROUPS = 1 << 16;

    /** Candidates each top-N thread keeps when collecting every group. */
    static final int COLLECT = 128;
    /** A condition on the groups ({@code HAVING}): pushed to the top-N pass, or applied on the host for few groups. */
    final Expr having;

    // KEYED
    KeyedAggregateKernel keyed;
    TopNKernel top;
    /** Dependent group columns, and the build stage each comes from. */
    final List<Column> deps = new ArrayList<>();
    final List<Stage> depStages = new ArrayList<>();
    /** Per aggregate: its slot in the keyed aggregate (-1: AVG, which reads {@link #avgSum}). */
    int[] aggSlot;
    int[] avgSum;
    List<TopNKernel.Order> topOrder;

    private JoinPlan(Engine engine, PlanNode plan, long localMemory) {
        this.engine = engine;
        this.localMemory = localMemory;
        PlanNode n = plan;
        int lim = -1;
        if (n instanceof PlanNode.Limit l) {
            lim = l.n();
            n = l.input();
        }
        List<String> sort = List.of();
        if (n instanceof PlanNode.Sort s) {
            sort = s.by();
            n = s.input();
        }
        if (lim < 0 && n instanceof PlanNode.Limit l) {
            lim = l.n();
            n = l.input();
        }
        Expr hav = null;
        if (n instanceof PlanNode.Filter f && f.input() instanceof PlanNode.Aggregate) {
            hav = f.predicate();
            n = f.input();
        }
        if (!(n instanceof PlanNode.Aggregate a)) {
            throw new UnsupportedOperationException("a plan with joins must end in an aggregate, not " + n.getClass().getSimpleName());
        }
        this.having = hav;
        this.limit = lim;
        this.sortBy = sort;
        this.groupBy = a.groupBy();
        this.groupNames.addAll(a.groupBy());
        this.aggs = a.aggs();
        if (aggs.stream().anyMatch(g -> g.func() == Agg.Func.COUNT_DISTINCT)) {
            if (aggs.size() != 1 || !(aggs.get(0).arg() instanceof Expr.Col v)) {
                throw new UnsupportedOperationException("COUNT(DISTINCT column) alone in its aggregate");
            }
            Set<String> needed = new LinkedHashSet<>(groupBy);
            needed.add(v.name());
            this.probe = pipeline(a.input(), needed);
            List<Column> keys = groupBy.stream().map(this::inputColumn).toList();
            for (Column c : keys) {
                if (!Codegen.groupable(c)) {
                    throw new UnsupportedOperationException("COUNT(DISTINCT) grouped by " + c.name() + ", which has too many values");
                }
            }
            if (having != null) {
                throw new UnsupportedOperationException("HAVING with COUNT(DISTINCT)");
            }
            long rows = Math.max(16, probe.table.rows());
            int bits = Math.min(30, 64 - Long.numberOfLeadingZeros(2 * rows - 1));
            sink = Sink.DISTINCT;
            distinct = new DistinctKernel(probe.inputs, probe.predicate, keys, v.name(), bits);
            return;
        }
        AggregatePlan.Sums sums = AggregatePlan.sums(aggs);
        Set<String> needed = new LinkedHashSet<>(groupBy);
        sums.sums().forEach(e -> needed.addAll(Expr.columns(e)));
        sums.extremes().forEach(x -> needed.addAll(Expr.columns(x.arg())));
        this.probe = pipeline(a.input(), needed);

        List<Column> keys = groupBy.stream().map(this::inputColumn).toList();
        long groups = 1;
        boolean small = true;
        for (Column c : keys) {
            if (!Codegen.groupable(c)) {
                small = false;
                break;
            }
            groups *= c.hi() - c.lo() + 1;
        }
        // HAVING with LIMIT must filter before the limit: the hash group-by does that.
        if (small && groups <= (1 << 20) && !(having != null && limit >= 0)) {
            sink = Sink.DENSE;
            denseKernel = AggregateKernel.generate(new AggregateKernel.Spec(probe.inputs, probe.predicate, keys, sums.sums(), sums.extremes()), localMemory);
            dense = new AggregatePlan(probe.table, probe.inputs.columns(), denseKernel, aggs, groupBy, sortBy, sums.slotOf());
            dense.limit = limit;
            return;
        }
        try {
            sink = Sink.KEYED;
            lowerKeyed(keys);
        } catch (UnsupportedOperationException e) {
            // Groups of columns from several joins, or too many to collect: group by hashing.
            deps.clear();
            depStages.clear();
            keyed = null;
            top = null;
            grouped(keys, sums);
        }
    }

    /** Lowers the aggregate to a hash group-by over every group column (see {@link DistinctKernel#grouped}). */
    private void grouped(List<Column> keys, AggregatePlan.Sums sums) {
        double groups = 1;
        for (Column c : keys) {
            groups *= c.hi() - c.lo() + 1;
        }
        long rows = Math.max(16, Math.min(probe.table.rows(), (long) Math.min(groups, 1L << 40)));
        int bits = Math.max(4, Math.min(24, 64 - Long.numberOfLeadingZeros(2 * rows - 1)));
        DistinctKernel k = DistinctKernel.grouped(probe.inputs, probe.predicate, keys, sums.sums(), sums.extremes(), bits);
        if (k.maxAbs.multiply(BigInteger.valueOf(Math.max(1, probe.table.rows()))).compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0) {
            throw new ArithmeticException("a per-group sum over " + probe.table.rows() + " rows may overflow 64 bits");
        }
        sink = Sink.DISTINCT;
        distinct = k;
    }

    /** The result of a hash group-by from its count array (see {@link DistinctKernel#grouped}). */
    private Result finishGrouped(long[] cnt, int[] ext) {
        DistinctKernel k = distinct;
        int cap = 1 << k.bits;
        AggregatePlan.Sums sums = AggregatePlan.sums(aggs);
        int n = 0;
        for (int s = 0; s < cap; s++) {
            if (cnt[(k.slots << k.bits) + s] != DistinctKernel.EMPTY && cnt[s] != 0) {
                n++;
            }
        }
        int[] slots = new int[n];
        for (int s = 0, j = 0; s < cap; s++) {
            if (cnt[(k.slots << k.bits) + s] != DistinctKernel.EMPTY && cnt[s] != 0) {
                slots[j++] = s;
            }
        }
        long[] counts = new long[n];
        long[][] raw = new long[groupBy.size()][n];
        for (int j = 0; j < n; j++) {
            int s = slots[j];
            long key = cnt[(k.slots << k.bits) + s];
            counts[j] = cnt[s];
            for (int i = 0; i < groupBy.size(); i++) {
                raw[i][j] = k.groupValue(key, i);
            }
        }
        List<Result.Values> values = new ArrayList<>();
        for (int i = 0; i < groupBy.size(); i++) {
            values.add(AggregatePlan.column(k.groups.get(i), raw[i]));
        }
        for (int i = 0; i < aggs.size(); i++) {
            Agg agg = aggs.get(i);
            int slot = sums.slotOf()[i];
            long[] sum = null;
            if (k.ints && slot >= k.sumSlots) {
                long[] e = new long[n];
                int base = (slot - k.sumSlots) << k.bits;
                for (int j = 0; j < n; j++) {
                    e[j] = ext[base + slots[j]];
                }
                values.add(AggregatePlan.extremeColumn(k.extremes.get(slot - k.sumSlots), e));
                continue;
            }
            if (agg.func() != Agg.Func.COUNT) {
                sum = new long[n];
                for (int j = 0; j < n; j++) {
                    sum[j] = cnt[(slot << k.bits) + slots[j]];
                }
            }
            if (slot >= k.sumSlots) {
                values.add(AggregatePlan.extremeColumn(k.extremes.get(slot - k.sumSlots), sum));
                continue;
            }
            values.add(AggregatePlan.aggColumn(agg.func(), counts, sum, agg.func() == Agg.Func.COUNT ? 0 : k.sumScales[slot - 1]));
        }
        Result r = Result.ofColumns(outputColumns(), values, n);
        if (having != null) {
            r = ResultOps.filter(r, having);
        }
        return AggregatePlan.sortAndLimit(r, sortBy, limit);
    }

    /** The {@code HAVING} condition the host applies to the result (few groups), or null. */
    Expr hostHaving() {
        // A hash group-by applies its own, before the sort and limit.
        return sink == Sink.DENSE ? having : null;
    }

    static JoinPlan of(PlanNode plan, Engine engine, long localMemory) {
        return new JoinPlan(engine, plan, localMemory);
    }

    static boolean hasJoin(PlanNode n) {
        return switch (n) {
            case PlanNode.Join j -> true;
            case PlanNode.Scan s -> false;
            case PlanNode.Union u -> true;
            case PlanNode.Window w -> true;
            case PlanNode.Filter f -> hasJoin(f.input());
            case PlanNode.Aggregate a -> hasJoin(a.input());
            case PlanNode.Sort s -> hasJoin(s.input());
            case PlanNode.Limit l -> hasJoin(l.input());
            case PlanNode.Select s -> hasJoin(s.input());
            case PlanNode.Project p -> hasJoin(p.input());
            // Derived columns are computed by the decoders the join executors drive.
            case PlanNode.Derive d -> true;
        };
    }

    private Column inputColumn(String name) {
        int i = probe.inputs.indexOf(name);
        if (i < 0) {
            throw new IllegalArgumentException("column " + name + " is not available");
        }
        return probe.inputs.columns().get(i);
    }

    /** Lowers {@code [Filter | Join]... Scan}; {@code needed} are the columns its consumer reads. */
    private Pipeline pipeline(PlanNode node, Set<String> needed) {
        List<Expr> filters = new ArrayList<>();
        List<PlanNode.Join> joins = new ArrayList<>();
        List<PlanNode.Derive> derives = new ArrayList<>();
        PlanNode n = node;
        while (!(n instanceof PlanNode.Scan)) {
            switch (n) {
                case PlanNode.Filter f -> {
                    filters.add(f.predicate());
                    n = f.input();
                }
                case PlanNode.Derive d -> {
                    derives.add(d);
                    n = d.input();
                }
                case PlanNode.Join j -> {
                    joins.add(0, j);
                    n = j.probe();
                }
                default -> throw new UnsupportedOperationException(n.getClass().getSimpleName() + " inside a join pipeline");
            }
        }
        Pipeline p = new Pipeline();
        p.table = engine.table(((PlanNode.Scan) n).table());
        Set<String> derived = new LinkedHashSet<>();
        for (PlanNode.Derive d : derives) {
            derived.add(Derived.column(p.table, d.name(), d.expr()).name());
        }
        // Tests of wide strings (names, comments) become 0/1 columns computed while decoding.
        List<Expr> conj = new ArrayList<>();
        filters.forEach(f -> Derived.flatten(f, conj));
        filters = new ArrayList<>();
        for (Expr e : conj) {
            Expr r = Derived.rewrite(p.table, e);
            if (r != e) {
                derived.addAll(Expr.columns(r));
            }
            filters.add(r);
        }
        Expr pred = null;
        for (Expr f : filters) {
            pred = pred == null ? f : Expr.and(pred, f);
        }
        p.predicate = pred;
        Set<String> all = new LinkedHashSet<>(needed);
        filters.forEach(f -> all.addAll(Expr.columns(f)));
        joins.forEach(j -> all.addAll(j.probeKeys()));

        List<Column> rows = new ArrayList<>();
        for (String c : all) {
            if (p.table.def().has(c) || derived.contains(c)) {
                if (p.table.wideString(c) && p.table.rows() > ParquetTable.CODED_WIDE_ROWS) {
                    throw new UnsupportedOperationException(c + " is a wide string column: filter on it, or join it after the aggregate");
                }
                rows.add(p.table.column(c));
            }
        }
        p.rowColumns = rows;
        Inputs.Builder in = Inputs.builder();
        rows.forEach(in::row);
        Set<String> provided = new LinkedHashSet<>();
        rows.forEach(c -> provided.add(c.name()));
        for (PlanNode.Join j : joins) {
            Set<String> payload = new LinkedHashSet<>();
            if (j.type() == PlanNode.JoinType.INNER || j.type() == PlanNode.JoinType.LEFT) {
                Set<String> avail = available(j.build());
                for (String c : all) {
                    if (avail.contains(c) && !provided.contains(c)) {
                        payload.add(c);
                    }
                }
            }
            if (j.build() instanceof PlanNode.Aggregate a) {
                String bk = j.buildKeys().isEmpty() ? null : j.buildKey();
                Stage s = aggBuild(a, bk, j.type() != PlanNode.JoinType.LEFT);
                s.probeKey = bk == null ? "" : j.probeKey();
                p.joins.add(s);
                List<Column> pay = s.aggColumns.stream().filter(c -> payload.contains(c.name()) && c != s.presence).toList();
                if (j.type() == PlanNode.JoinType.LEFT) {
                    if (s.mixed != null || s.min != null) {
                        throw new UnsupportedOperationException("a left join with a MIXED aggregate");
                    }
                    in.outerProbe(bk == null ? null : j.probeKey(), s.lo(), s.lo() + s.keys() - 1, s.presence, pay);
                } else {
                    in.probe(bk == null ? null : j.probeKey(), s.lo(), s.lo() + s.keys() - 1, s.presence, s.absent(), pay, j.type() == PlanNode.JoinType.ANTI);
                }
                provided.addAll(payload);
                continue;
            }
            if (j.type() == PlanNode.JoinType.LEFT) {
                throw new UnsupportedOperationException("a left join needs an aggregate grouped by its key as the build side");
            }
            if (j.type() == PlanNode.JoinType.FULL) {
                throw new UnsupportedOperationException("a full outer join of two results runs on the host: aggregate both sides first");
            }
            if (j.probeKeys().size() > 1) {
                Stage s = hashBuild(j.build(), j.buildKeys(), payload, j.type());
                s.probeKey = String.join(",", j.probeKeys());
                p.joins.add(s);
                List<Column> pay = s.hashColumns.stream().filter(c -> payload.contains(c.name())).toList();
                List<Column> bk = s.hashColumns.stream().filter(c -> j.buildKeys().contains(c.name())).toList();
                in.hashProbe(j.probeKeys(), s.presence, s.hash.bits, bk, pay, j.type() == PlanNode.JoinType.ANTI);
                provided.addAll(payload);
                continue;
            }
            Stage s = build(j.build(), j.buildKey(), payload, j.type() == PlanNode.JoinType.INNER);
            s.probeKey = j.probeKey();
            p.joins.add(s);
            in.probe(j.probeKey(), s.kernel.lo, s.kernel.hi, s.presence, s.kernel.absent(), s.kernel.payload, j.type() == PlanNode.JoinType.ANTI);
            provided.addAll(payload);
        }
        for (String c : all) {
            if (!provided.contains(c)) {
                throw new IllegalArgumentException("column " + c + " is in no joined table");
            }
        }
        p.inputs = in.build();
        for (PlanNode.Join j : joins) {
            for (int i = 0; i < j.probeKeys().size(); i++) {
                Stage s = p.joins.get(joins.indexOf(j));
                Column bk = s.keyColumn;
                if (j.probeKeys().size() > 1) {
                    String b = j.buildKeys().get(i);
                    bk = s.hashColumns.stream().filter(c -> c.name().equals(b)).findFirst().orElseThrow();
                }
                if (bk != null) {
                    sameCodes(p.inputs.columns().get(p.inputs.indexOf(j.probeKeys().get(i))), bk);
                }
            }
        }
        return p;
    }

    /** Checks that {@code k} can be a join key: an integer or a date, or a string by its dictionary code. */
    private static void keyType(Column k) {
        boolean ok = switch (k.type().kind()) {
            case INTEGER, DATE -> true;
            case STRING -> k.dictionary() != null;
            case DECIMAL -> false;
        };
        if (!ok) {
            throw new UnsupportedOperationException("join key " + k.name() + " is a " + k.type().kind() + (k.type().kind() == SqlType.Kind.STRING ? " without a dictionary" : ""));
        }
    }

    /**
     * Checks that string keys compare as codes: the probe key {@code probe} must use the build key's dictionary
     * (it reads the same column of the same table).
     */
    private static void sameCodes(Column probe, Column build) {
        if (build.type().kind() == SqlType.Kind.STRING || probe.type().kind() == SqlType.Kind.STRING) {
            if (probe.dictionary() == null || probe.dictionary() != build.dictionary()) {
                throw new UnsupportedOperationException("a join of " + probe.name() + " = " + build.name()
                        + ": string keys must be the same column, whose dictionary codes compare");
            }
        }
    }

    private Stage build(PlanNode node, String key, Set<String> payload, boolean unique) {
        Set<String> needed = new LinkedHashSet<>(payload);
        needed.add(key);
        Pipeline inner = pipeline(node, needed);
        List<Column> pay = payload.stream().map(c -> inner.inputs.columns().get(inner.inputs.indexOf(c))).toList();
        Column k = inner.inputs.columns().get(inner.inputs.indexOf(key));
        keyType(k);
        Stage s = new Stage();
        s.keyColumn = k;
        s.pipe = inner;
        s.kernel = new BuildKernel(inner.inputs, inner.predicate, key, k.lo(), k.hi(), pay, unique);
        if (s.kernel.sentinelColumn >= 0) {
            s.presence = pay.get(s.kernel.sentinelColumn);
        } else {
            s.presence = new Column(k.table(), "$present_" + key + "_" + stages.size(), SqlType.INTEGER, WireType.I8, 0, 1, null);
            s.ownPresence = true;
        }
        stages.add(s);
        return s;
    }

    /**
     * A join with an aggregate grouped by its one integer key: the build sums per key, with a count that marks
     * the keys that have rows. Only {@code SUM} and {@code COUNT}; an average is a sum and a count. Where the
     * aggregate's rows are filtered or joined, so that keys may be missing, a {@code selective} join tests a
     * byte per key instead of the count.
     */
    private Stage aggBuild(PlanNode.Aggregate a, String key, boolean selective) {
        if (key == null ? !a.groupBy().isEmpty() : a.groupBy().size() != 1 || !a.groupBy().get(0).equals(key)) {
            throw new UnsupportedOperationException("a join with an aggregate needs it grouped by the join key " + key + " alone");
        }
        if (a.aggs().stream().anyMatch(g -> g.func() == Agg.Func.MIXED)) {
            return mixedBuild(a, key);
        }
        if (a.aggs().stream().anyMatch(g -> g.func() == Agg.Func.MIN)) {
            return minBuild(a, key);
        }
        Set<String> needed = new LinkedHashSet<>();
        if (key != null) {
            needed.add(key);
        }
        List<Expr> sums = new ArrayList<>();
        String countName = "$count_" + (key == null ? "all" : key);
        for (Agg g : a.aggs()) {
            switch (g.func()) {
                case SUM -> {
                    sums.add(g.arg());
                    needed.addAll(Expr.columns(g.arg()));
                }
                case COUNT -> countName = g.name();
                default -> throw new UnsupportedOperationException(g.func() + " in an aggregate joined as a build; use SUM and COUNT");
            }
        }
        Pipeline inner = pipeline(a.input(), needed);
        Column k = key == null ? null : inner.inputs.columns().get(inner.inputs.indexOf(key));
        if (k != null) {
            keyType(k);
        }
        String table = inner.table.def().name();
        boolean marked = selective && key != null && (inner.predicate != null || !inner.joins.isEmpty());
        KeyedAggregateKernel kk = new KeyedAggregateKernel(inner.inputs, inner.predicate, key, sums, true, List.of(), marked);
        long rows = Math.max(1, inner.table.rows());
        BigInteger cap = BigInteger.valueOf(Long.MAX_VALUE / 4);
        if (kk.maxAbs.multiply(BigInteger.valueOf(rows)).compareTo(cap) > 0) {
            throw new ArithmeticException("a per-key sum over " + rows + " rows may overflow 64 bits");
        }
        long bound = kk.maxAbs.multiply(BigInteger.valueOf(rows)).longValueExact();
        Stage s = new Stage();
        s.pipe = inner;
        s.agg = kk;
        s.keyColumn = k;
        List<Column> cols = new ArrayList<>();
        // A count the outer aggregate groups by (Q13's orders per customer) is taken to be below 65,536, so the
        // groups are few; the build checks it on every run.
        long countHi = groupNames.contains(countName) ? Math.min(rows, COUNT_GROUPS - 1) : rows;
        cols.add(new Column(table, countName, SqlType.INTEGER, WireType.I64, 0, countHi, null));
        s.countCheck = countHi < rows;
        int i = 0;
        for (Agg g : a.aggs()) {
            if (g.func() == Agg.Func.SUM) {
                int scale = kk.sumScales[i];
                // This sum's own bound: its largest value per row, times the rows.
                long own = kk.sumMaxAbs[i].multiply(BigInteger.valueOf(rows)).longValueExact();
                long lo = kk.sumLo[i].signum() >= 0 ? 0 : -own;
                cols.add(new Column(table, g.name(), scale == 0 ? SqlType.INTEGER : SqlType.decimal(scale), WireType.I64, lo, own, null));
                i++;
            }
        }
        s.aggColumns = cols;
        s.ownPresence = marked;
        s.presence = marked ? new Column(table, "$present_" + key + "_" + stages.size(), SqlType.INTEGER, WireType.I8, 0, 1, null) : cols.get(0);
        stages.add(s);
        return s;
    }

    /** A join with one {@code MIN} aggregate per key: the smallest value of a 32-bit column. */
    private Stage minBuild(PlanNode.Aggregate a, String key) {
        if (key == null || a.aggs().size() != 1 || !(a.aggs().get(0).arg() instanceof Expr.Col v)) {
            throw new UnsupportedOperationException("MIN: one aggregate of one column, grouped by the join key");
        }
        Agg g = a.aggs().get(0);
        Pipeline inner = pipeline(a.input(), new LinkedHashSet<>(List.of(key, v.name())));
        Stage s = new Stage();
        s.pipe = inner;
        s.min = new MinKernel(inner.inputs, inner.predicate, key, v.name());
        Column src = inner.inputs.columns().get(inner.inputs.indexOf(v.name()));
        Column out = new Column(inner.table.def().name(), g.name(), src.type(), WireType.I32, src.lo(), MinKernel.ABSENT, null);
        s.aggColumns = List.of(out);
        s.presence = out;
        stages.add(s);
        return s;
    }

    /** A join with one {@code MIXED} aggregate per key: are a key's values of a column not all the same? */
    private Stage mixedBuild(PlanNode.Aggregate a, String key) {
        if (key == null || a.aggs().size() != 1 || !(a.aggs().get(0).arg() instanceof Expr.Col v)) {
            throw new UnsupportedOperationException("MIXED: one aggregate of one column, grouped by the join key");
        }
        Agg g = a.aggs().get(0);
        Pipeline inner = pipeline(a.input(), new LinkedHashSet<>(List.of(key, v.name())));
        Stage s = new Stage();
        s.pipe = inner;
        s.mixed = new MixedKernel(inner.inputs, inner.predicate, key, v.name());
        String table = inner.table.def().name();
        Column rep = new Column(table, "$rep_" + g.name(), SqlType.INTEGER, WireType.I32, MixedKernel.ABSENT, Integer.MAX_VALUE, null);
        s.aggColumns = List.of(rep, new Column(table, g.name(), SqlType.INTEGER, WireType.I8, 0, 1, null));
        s.presence = rep;
        stages.add(s);
        return s;
    }

    /** A join on several keys: a hash table of the rows of a scan with filters. */
    private Stage hashBuild(PlanNode node, List<String> keys, Set<String> payload, PlanNode.JoinType type) {
        Set<String> needed = new LinkedHashSet<>(keys);
        needed.addAll(payload);
        Pipeline inner = pipeline(node, needed);
        if (!inner.joins.isEmpty()) {
            throw new UnsupportedOperationException("the build side of a join on several keys must be a scan with filters");
        }
        for (String k : keys) {
            keyType(inner.inputs.columns().get(inner.inputs.indexOf(k)));
        }
        long rows = Math.max(1, inner.table.rows());
        int bits = Math.max(4, 64 - Long.numberOfLeadingZeros(2 * rows - 1));
        Stage s = new Stage();
        s.pipe = inner;
        s.hash = new HashBuildKernel(inner.inputs, inner.predicate, keys, bits, type == PlanNode.JoinType.INNER);
        s.presence = new Column(inner.table.def().name(), "$hash_" + String.join("_", keys), SqlType.INTEGER, WireType.I32, 0, rows - 1, null);
        List<Column> cols = new ArrayList<>();
        for (String c : needed) {
            cols.add(inner.inputs.columns().get(inner.inputs.indexOf(c)));
        }
        s.hashColumns = cols;
        stages.add(s);
        return s;
    }

    /** Column names a subtree can provide. */
    private Set<String> available(PlanNode n) {
        return switch (n) {
            case PlanNode.Scan s -> {
                Set<String> out = new LinkedHashSet<>();
                engine.table(s.table()).def().columns().forEach(c -> out.add(c.name()));
                yield out;
            }
            case PlanNode.Filter f -> available(f.input());
            case PlanNode.Aggregate a -> {
                Set<String> out = new LinkedHashSet<>(a.groupBy());
                a.aggs().forEach(g -> out.add(g.name()));
                yield out;
            }
            case PlanNode.Derive d -> {
                Set<String> out = available(d.input());
                out.add(d.name());
                yield out;
            }
            case PlanNode.Join j -> {
                Set<String> out = available(j.probe());
                if (j.type() == PlanNode.JoinType.INNER || j.type() == PlanNode.JoinType.LEFT) {
                    out.addAll(available(j.build()));
                }
                yield out;
            }
            default -> throw new UnsupportedOperationException(n.getClass().getSimpleName() + " inside a join");
        };
    }

    private void lowerKeyed(List<Column> keys) {
        // Grouping by a join's composite key (and columns of the same build rows): the key is the build row.
        Column key = null;
        for (Stage s : probe.joins) {
            if (s.hash != null && keys.stream().allMatch(c -> s.hashColumns.contains(c)) && keys.stream().map(Column::name).toList().containsAll(s.hash.keys)) {
                key = inputColumn(s.presence.name());
                for (Column c : keys) {
                    deps.add(c);
                    depStages.add(s);
                }
            }
        }
        if (key == null) {
            key = wideKey(keys);
        }
        lowerKeyedOn(key);
    }

    /** One wide integer key; every other group column comes from a join on that key. */
    private Column wideKey(List<Column> keys) {
        Column key = null;
        for (Column c : keys) {
            if (stageProviding(c.name()) == null) {
                if (key != null) {
                    throw new UnsupportedOperationException("grouping by " + key.name() + " and " + c.name()
                            + ": only one wide key, plus columns a join on it brings in, is supported");
                }
                key = c;
            }
        }
        if (key == null) {
            // Every group column comes from a join: the first is the key (an order's customer, say).
            key = keys.get(0);
        }
        if (key.type().kind() != SqlType.Kind.INTEGER) {
            throw new UnsupportedOperationException("too many groups for per-thread sums, and no integer key to sum per key");
        }
        for (Column c : keys) {
            if (c == key) {
                continue;
            }
            Stage s = stageProviding(c.name());
            if (s == null || !s.probeKey.equals(key.name())) {
                throw new UnsupportedOperationException(c.name() + " does not come from a join on the group key " + key.name()
                        + "; join it after the aggregate instead");
            }
            deps.add(c);
            depStages.add(s);
        }
        return key;
    }

    private void lowerKeyedOn(Column key) {
        AggregatePlan.Sums sums = AggregatePlan.sums(aggs);
        if (!sums.extremes().isEmpty()) {
            // The top-N pass sees a minimum or maximum only as its slot's encoding: order and filter them on the host.
            if (having != null || (limit >= 0 && sortBy.stream().map(AggregatePlan::sortColumn)
                    .anyMatch(c -> aggNames().contains(c) && sums.extreme(aggNames().indexOf(c))))) {
                throw new UnsupportedOperationException("HAVING or ORDER BY ... LIMIT over a MIN or MAX on the device");
            }
        }
        boolean count = aggs.stream().anyMatch(g -> g.func() != Agg.Func.SUM);
        KeyedAggregateKernel k = new KeyedAggregateKernel(probe.inputs, probe.predicate, key.name(), sums.sums(), count, sums.extremes());
        if (k.presenceSlot() < 0) {
            k = new KeyedAggregateKernel(probe.inputs, probe.predicate, key.name(), sums.sums(), true, sums.extremes());
        }
        if (k.maxAbs.multiply(BigInteger.valueOf(probe.table.rows())).compareTo(BigInteger.valueOf(Long.MAX_VALUE)) > 0) {
            throw new ArithmeticException("a per-key sum over " + probe.table.rows() + " rows may overflow 64 bits");
        }
        keyed = k;
        int base = k.counted ? 1 : 0;
        aggSlot = new int[aggs.size()];
        avgSum = new int[aggs.size()];
        for (int i = 0; i < aggs.size(); i++) {
            int s = sums.slotOf()[i];
            Agg.Func f = aggs.get(i).func();
            boolean extreme = f == Agg.Func.MIN || f == Agg.Func.MAX;
            aggSlot[i] = f == Agg.Func.COUNT ? 0 : f == Agg.Func.SUM || extreme && !k.ints ? base + s - 1 : -1;
            avgSum[i] = f == Agg.Func.AVG ? base + s - 1 : -1;
        }
        // Values of the top-N kernel: 0 the key, then the dependent columns, then the slots.
        List<TopNKernel.Order> order = new ArrayList<>();
        for (String s : limit < 0 ? List.<String>of() : sortBy) {
            boolean desc = s.startsWith("-");
            // Group keys that may be NULL are sorted on the host (see Nulls): here NULLS FIRST changes nothing.
            String name = AggregatePlan.sortColumn(s);
            int v;
            if (name.equals(key.name())) {
                v = 0;
            } else if (groupBy.contains(name)) {
                Column d = deps.get(deps.indexOf(inputColumn(name)));
                if (d.type().kind() == SqlType.Kind.STRING) {
                    throw new UnsupportedOperationException("sorting by the string column " + name + " on the device");
                }
                v = 1 + deps.indexOf(d);
            } else {
                int a = aggNames().indexOf(name);
                if (a < 0) {
                    throw new IllegalArgumentException("sort column " + name + " is not an output column");
                }
                if (aggSlot[a] < 0) {
                    throw new UnsupportedOperationException("sorting by the average " + name + " on the device");
                }
                v = 1 + deps.size() + aggSlot[a];
            }
            order.add(new TopNKernel.Order(v, desc));
        }
        List<Long> offsets = new ArrayList<>();
        for (Stage s : depStages) {
            // A hash stage's columns are the build table's rows, indexed by the row id, the key.
            offsets.add(s.hash != null ? 0L : key.lo() - s.lo());
        }
        // Without ORDER BY ... LIMIT every key is collected, and the host sorts and limits them.
        boolean collect = limit < 0 || sortBy.isEmpty();
        if (collect) {
            order.clear();
        }
        List<Column> valueColumns = new ArrayList<>();
        valueColumns.add(new Column(key.table(), "$key", SqlType.INTEGER, key.wire(), key.lo(), key.hi(), null));
        for (Column d : deps) {
            valueColumns.add(d);
        }
        BigInteger bound = k.maxAbs.multiply(BigInteger.valueOf(Math.max(1, probe.table.rows())));
        long b = bound.min(BigInteger.valueOf(Long.MAX_VALUE / 4)).longValueExact();
        for (int s = 0; s < k.slots; s++) {
            String name = "$slot" + s;
            SqlType t = SqlType.INTEGER;
            if (s >= k.sumSlots) {
                // A minimum or maximum's encoding, from 0 (no value) up.
                Extreme x = k.extremes.get(s - k.sumSlots);
                valueColumns.add(new Column(key.table(), name, SqlType.INTEGER, WireType.I64, 0, Math.addExact(x.hi - x.lo, 1), null));
                continue;
            }
            if (!(k.counted && s == 0)) {
                t = k.sumScales[s - (k.counted ? 1 : 0)] == 0 ? SqlType.INTEGER : SqlType.decimal(k.sumScales[s - (k.counted ? 1 : 0)]);
            }
            for (int a = 0; a < aggs.size(); a++) {
                if (aggSlot[a] == s) {
                    name = aggs.get(a).name();
                }
            }
            valueColumns.add(new Column(key.table(), name, t, WireType.I64, k.counted && s == 0 ? 0 : -b, b, null));
        }
        // Collecting: each thread scans every TOP_THREADS-th key, so without a condition that many candidates
        // a thread hold them all; with one, COLLECT, and the threads report any overflow.
        int perThread = having != null ? COLLECT : Math.max(COLLECT, (k.keys + ResidentJoin.TOP_THREADS - 1) / ResidentJoin.TOP_THREADS);
        if (collect && perThread > 4096) {
            throw new UnsupportedOperationException(k.keys + " keys to collect; add ORDER BY ... LIMIT or a HAVING condition");
        }
        top = new TopNKernel(key.lo(), k.slots, k.presenceSlot(), deps, offsets, order, collect ? perThread : limit, having, valueColumns, collect);
        topOrder = order;
    }

    private List<String> aggNames() {
        return aggs.stream().map(Agg::name).toList();
    }

    private Stage stageProviding(String name) {
        for (Stage s : probe.joins) {
            List<Column> pay = s.payloadColumns();
            if (pay.stream().anyMatch(c -> c.name().equals(name))) {
                return s;
            }
        }
        return null;
    }

    List<String> outputColumns() {
        List<String> out = new ArrayList<>(groupBy);
        out.addAll(aggNames());
        return out;
    }

    /**
     * The first {@code limit} candidates in sort order, compared on their raw device values (the same order
     * the top-N kernel used), so that only they become result rows.
     */
    private int[] bestCandidates(int[] cand, long[] vals, int total) {
        if (top.collect) {
            for (int t = total; t < cand.length; t++) {
                if (cand[t] != 0) {
                    throw new IllegalStateException("more than " + top.limit + " result groups for one of " + (cand.length - total)
                            + " threads; add ORDER BY ... LIMIT or a HAVING condition");
                }
            }
            return java.util.stream.IntStream.range(0, total).filter(i -> cand[i] >= 0).toArray();
        }
        int[] best = new int[limit];
        int have = 0;
        for (int i = 0; i < total; i++) {
            if (cand[i] < 0 || (have == limit && !before(vals, total, i, best[limit - 1]))) {
                continue;
            }
            int j = have < limit ? have++ : limit - 1;
            while (j > 0 && before(vals, total, i, best[j - 1])) {
                best[j] = best[j - 1];
                j--;
            }
            best[j] = i;
        }
        return java.util.Arrays.copyOf(best, have);
    }

    private boolean before(long[] vals, int total, int a, int b) {
        for (TopNKernel.Order o : topOrder) {
            long x = vals[o.value() * total + a];
            long y = vals[o.value() * total + b];
            if (x != y) {
                return o.descending() ? x > y : x < y;
            }
        }
        return false;
    }

    /** The result from the top-N candidates: {@code cand[i]} key indexes, {@code vals} their values. */
    Result finishKeyed(int[] cand, long[] vals) {
        return finishKeyed(cand, vals, null);
    }

    /**
     * The minima and maxima's {@code int[]} for the group-by's kernel, zeroed by every run, or null if it keeps
     * them in its slots (or has none).
     */
    int[] newExtremes() {
        if (sink == Sink.KEYED && keyed.ints) {
            return new int[keyed.extremes.size() * keyed.keys];
        }
        if (sink == Sink.DISTINCT && distinct.ints) {
            return new int[distinct.extremes.size() << distinct.bits];
        }
        return null;
    }

    /** True if the group-by keeps minima or maxima over many groups (per key or per hash slot). */
    boolean manyGroupExtremes() {
        return sink == Sink.KEYED && !keyed.extremes.isEmpty() || sink == Sink.DISTINCT && !distinct.extremes.isEmpty();
    }

    /** True if those minima and maxima fit 32 bits, which a GPU keeps with its atomic maximum. */
    boolean extremesFitInts() {
        return sink == Sink.KEYED ? keyed.ints : sink == Sink.DISTINCT && distinct.ints;
    }

    Result finishKeyed(int[] cand, long[] vals, int[] ext) {
        int total = vals.length / top.values;
        Column key = keyed.key;
        int slot0 = 1 + deps.size();
        int[] best = bestCandidates(cand, vals, total);
        int n = best.length;
        List<Result.Values> values = new ArrayList<>();
        for (int g = 0; g < groupBy.size(); g++) {
            String name = groupBy.get(g);
            int d = name.equals(key.name()) ? -1 : deps.indexOf(inputColumn(name));
            long[] raw = new long[n];
            for (int j = 0; j < n; j++) {
                raw[j] = vals[(1 + d) * total + best[j]];
            }
            values.add(AggregatePlan.column(d < 0 ? key : deps.get(d), raw));
        }
        long[] count = new long[n];
        for (int j = 0; j < n; j++) {
            count[j] = keyed.counted ? vals[slot0 * total + best[j]] : -1;
        }
        for (int a = 0; a < aggs.size(); a++) {
            Agg agg = aggs.get(a);
            if (agg.func() == Agg.Func.COUNT) {
                values.add(AggregatePlan.aggColumn(Agg.Func.COUNT, count, null, 0));
                continue;
            }
            if (agg.func() == Agg.Func.MIN || agg.func() == Agg.Func.MAX) {
                long[] e = new long[n];
                int x;
                if (keyed.ints) {
                    x = AggregatePlan.sums(aggs).slotOf()[a] - 1 - AggregatePlan.sums(aggs).sums().size();
                    long base = (long) x * keyed.keys;
                    for (int j = 0; j < n; j++) {
                        e[j] = ext[(int) (base + vals[best[j]] - keyed.lo)];
                    }
                } else {
                    int s = aggSlot[a];
                    x = s - keyed.sumSlots;
                    for (int j = 0; j < n; j++) {
                        e[j] = vals[(slot0 + s) * total + best[j]];
                    }
                }
                values.add(AggregatePlan.extremeColumn(keyed.extremes.get(x), e));
                continue;
            }
            int s = agg.func() == Agg.Func.SUM ? aggSlot[a] : avgSum[a];
            int scale = keyed.sumScales[s - (keyed.counted ? 1 : 0)];
            long[] sum = new long[n];
            for (int j = 0; j < n; j++) {
                sum[j] = vals[(slot0 + s) * total + best[j]];
            }
            if (agg.func() == Agg.Func.SUM) {
                // A keyed group always has rows, so its sum is never NULL.
                values.add(new Result.Longs(sum, null, Result.Kind.DECIMAL, scale));
            } else {
                values.add(AggregatePlan.aggColumn(Agg.Func.AVG, count, sum, scale));
            }
        }
        return AggregatePlan.sortAndLimit(Result.ofColumns(outputColumns(), values, n), sortBy, limit);
    }
}
