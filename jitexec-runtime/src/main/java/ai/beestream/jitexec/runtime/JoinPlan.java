package ai.beestream.jitexec.runtime;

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

import ai.beestream.jitexec.columnar.Batch;
import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.columnar.SqlType;
import ai.beestream.jitexec.columnar.WireType;
import ai.beestream.jitexec.expr.AggregateKernel;
import ai.beestream.jitexec.expr.BuildKernel;
import ai.beestream.jitexec.expr.Codegen;
import ai.beestream.jitexec.expr.Expr;
import ai.beestream.jitexec.expr.HashBuildKernel;
import ai.beestream.jitexec.expr.Inputs;
import ai.beestream.jitexec.expr.KeyedAggregateKernel;
import ai.beestream.jitexec.expr.TopNKernel;
import ai.beestream.jitexec.parquet.ParquetTable;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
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
        ParquetTable table;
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
        HashBuildKernel hash;
        /** Hash stage: the build table's key columns and the payload, read at the row id. */
        List<Column> hashColumns;
        private IntArray hashFlags;
        /** The probe side's key column name. */
        String probeKey;
        /** Marks missing keys: a payload column, or a byte column of its own. */
        Column presence;
        boolean ownPresence;

        int keys() {
            return (int) (kernel.hi - kernel.lo + 1);
        }

        /** The arrays this build writes (payload, then its own presence array), by column name. */
        List<Column> outputs() {
            if (hash != null) {
                return List.of(presence);
            }
            List<Column> out = new ArrayList<>(kernel.payload);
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
        void addBuild(TaskGraph g, String task, KernelContext ctx, GridScheduler gs, String graph, Object[] inputs,
                Map<String, TornadoNativeArray> arrays) {
            int rows = (int) pipe.table.rows();
            if (hash == null) {
                ResidentJoin.addFill(g, task + "fill", ctx, arrays.get(presence.name()), presence.wire(), keys(), kernel.absent(), gs, graph);
                List<Object> args = new ArrayList<>(Arrays.asList(inputs));
                outputs().forEach(c -> args.add(arrays.get(c.name())));
                args.add(ResidentJoin.params(g, rows, ResidentJoin.GRID, 0, 0));
                kernel.kernel.addTo(g, task, ctx, args.toArray());
                ResidentJoin.grid(gs, graph + "." + task, ResidentJoin.GRID, ResidentJoin.LOCAL);
                return;
            }
            IntArray table = (IntArray) arrays.get(presence.name());
            IntArray pos = new IntArray(rows);
            hashFlags = new IntArray(2);
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, pos, hashFlags);
            ResidentJoin.addFill(g, task + "t", ctx, table, WireType.I32, 1 << hash.bits, -1, gs, graph);
            ResidentJoin.addFill(g, task + "p", ctx, pos, WireType.I32, rows, -1, gs, graph);
            ResidentJoin.addFill(g, task + "f", ctx, hashFlags, WireType.I32, 2, 0, gs, graph);
            IntArray p = ResidentJoin.params(g, rows, ResidentJoin.GRID, 0, 0);
            List<Object> args = new ArrayList<>(Arrays.asList(inputs));
            args.addAll(List.of(table, pos, hashFlags, p));
            Object[] a = args.toArray();
            for (int r = 0; r < HASH_ROUNDS; r++) {
                hash.claim.addTo(g, task + "c" + r, ctx, a);
                ResidentJoin.grid(gs, graph + "." + task + "c" + r, ResidentJoin.GRID, ResidentJoin.LOCAL);
                hash.verify.addTo(g, task + "v" + r, ctx, a);
                ResidentJoin.grid(gs, graph + "." + task + "v" + r, ResidentJoin.GRID, ResidentJoin.LOCAL);
            }
            hash.count.addTo(g, task + "n", ctx, a);
            ResidentJoin.grid(gs, graph + "." + task + "n", ResidentJoin.GRID, ResidentJoin.LOCAL);
            g.transferToHost(DataTransferMode.EVERY_EXECUTION, hashFlags);
        }

        /** Throws if the last build found repeated keys for an inner join, or left rows unplaced. */
        void check() {
            if (hash == null) {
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
        DENSE, KEYED
    }

    final Engine engine;
    /** Builds in execution order: a build's inner joins come before it. */
    final List<Stage> stages = new ArrayList<>();
    final Pipeline probe;
    final Sink sink;
    final List<String> groupBy;
    final List<Agg> aggs;
    final List<String> sortBy;
    final int limit;

    // DENSE
    AggregatePlan dense;
    AggregateKernel denseKernel;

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

    private JoinPlan(Engine engine, PlanNode plan) {
        this.engine = engine;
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
        this.aggs = a.aggs();
        AggregatePlan.Sums sums = AggregatePlan.sums(aggs);
        Set<String> needed = new LinkedHashSet<>(groupBy);
        sums.sums().forEach(e -> needed.addAll(Expr.columns(e)));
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
        if (small && groups <= (1 << 20)) {
            if (having != null && limit >= 0) {
                throw new UnsupportedOperationException("HAVING with LIMIT over few groups");
            }
            sink = Sink.DENSE;
            denseKernel = AggregateKernel.generate(new AggregateKernel.Spec(probe.inputs, probe.predicate, keys, sums.sums()));
            dense = new AggregatePlan(probe.table, probe.inputs.columns(), denseKernel, aggs, groupBy, sortBy, sums.slotOf());
            dense.limit = limit;
            return;
        }
        sink = Sink.KEYED;
        lowerKeyed(keys);
    }

    /** The {@code HAVING} condition the host applies to the result (few groups), or null. */
    Expr hostHaving() {
        return sink == Sink.DENSE ? having : null;
    }

    static JoinPlan of(PlanNode plan, Engine engine) {
        return new JoinPlan(engine, plan);
    }

    static boolean hasJoin(PlanNode n) {
        return switch (n) {
            case PlanNode.Join j -> true;
            case PlanNode.Scan s -> false;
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
                if (p.table.wideString(c)) {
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
            if (j.type() == PlanNode.JoinType.INNER) {
                Set<String> avail = available(j.build());
                for (String c : all) {
                    if (avail.contains(c) && !provided.contains(c)) {
                        payload.add(c);
                    }
                }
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
            Stage s = build(j.build(), j.buildKey(), payload);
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
        return p;
    }

    private Stage build(PlanNode node, String key, Set<String> payload) {
        Set<String> needed = new LinkedHashSet<>(payload);
        needed.add(key);
        Pipeline inner = pipeline(node, needed);
        List<Column> pay = payload.stream().map(c -> inner.inputs.columns().get(inner.inputs.indexOf(c))).toList();
        Column k = inner.inputs.columns().get(inner.inputs.indexOf(key));
        if (k.type().kind() != SqlType.Kind.INTEGER) {
            throw new UnsupportedOperationException("join key " + key + " is not an integer");
        }
        Stage s = new Stage();
        s.pipe = inner;
        s.kernel = new BuildKernel(inner.inputs, inner.predicate, key, k.lo(), k.hi(), pay);
        if (s.kernel.sentinelColumn >= 0) {
            s.presence = pay.get(s.kernel.sentinelColumn);
        } else {
            s.presence = new Column(k.table(), "$present_" + key, SqlType.INTEGER, WireType.I8, 0, 1, null);
            s.ownPresence = true;
        }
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
            Column c = inner.inputs.columns().get(inner.inputs.indexOf(k));
            if (c.type().kind() != SqlType.Kind.INTEGER) {
                throw new UnsupportedOperationException("join key " + k + " is not an integer");
            }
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
            case PlanNode.Derive d -> {
                Set<String> out = available(d.input());
                out.add(d.name());
                yield out;
            }
            case PlanNode.Join j -> {
                Set<String> out = available(j.probe());
                if (j.type() == PlanNode.JoinType.INNER) {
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
        boolean count = aggs.stream().anyMatch(g -> g.func() != Agg.Func.SUM);
        KeyedAggregateKernel k = new KeyedAggregateKernel(probe.inputs, probe.predicate, key.name(), sums.sums(), count);
        if (k.presenceSlot() < 0) {
            k = new KeyedAggregateKernel(probe.inputs, probe.predicate, key.name(), sums.sums(), true);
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
            aggSlot[i] = f == Agg.Func.COUNT ? 0 : f == Agg.Func.SUM ? base + s - 1 : -1;
            avgSum[i] = f == Agg.Func.AVG ? base + s - 1 : -1;
        }
        // Values of the top-N kernel: 0 the key, then the dependent columns, then the slots.
        List<TopNKernel.Order> order = new ArrayList<>();
        for (String s : limit < 0 ? List.<String>of() : sortBy) {
            boolean desc = s.startsWith("-");
            String name = desc ? s.substring(1) : s;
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
            offsets.add(s.hash != null ? 0L : key.lo() - s.kernel.lo);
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
        top = new TopNKernel(key.lo(), k.slots, k.presenceSlot(), deps, offsets, order, collect ? COLLECT : limit, having, valueColumns, collect);
        topOrder = order;
    }

    private List<String> aggNames() {
        return aggs.stream().map(Agg::name).toList();
    }

    private Stage stageProviding(String name) {
        for (Stage s : probe.joins) {
            List<Column> pay = s.hash != null ? s.hashColumns : s.kernel.payload;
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
                    throw new IllegalStateException("more than " + COLLECT + " result groups for one of " + (cand.length - total)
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
        int total = vals.length / top.values;
        List<Object[]> rows = new ArrayList<>();
        Column key = keyed.key;
        int slot0 = 1 + deps.size();
        for (int i : bestCandidates(cand, vals, total)) {
            Object[] row = new Object[groupBy.size() + aggs.size()];
            for (int g = 0; g < groupBy.size(); g++) {
                String name = groupBy.get(g);
                if (name.equals(key.name())) {
                    row[g] = AggregatePlan.value(key, vals[i]);
                } else {
                    int d = deps.indexOf(inputColumn(name));
                    row[g] = AggregatePlan.value(deps.get(d), vals[(1 + d) * total + i]);
                }
            }
            long count = keyed.counted ? vals[slot0 * total + i] : -1;
            for (int a = 0; a < aggs.size(); a++) {
                Agg agg = aggs.get(a);
                Object v;
                if (agg.func() == Agg.Func.COUNT) {
                    v = count;
                } else {
                    int s = agg.func() == Agg.Func.SUM ? aggSlot[a] : avgSum[a];
                    int scale = keyed.sumScales[s - (keyed.counted ? 1 : 0)];
                    BigDecimal sum = BigDecimal.valueOf(vals[(slot0 + s) * total + i], scale);
                    v = agg.func() == Agg.Func.SUM ? sum : sum.divide(BigDecimal.valueOf(count), MathContext.DECIMAL64).doubleValue();
                }
                row[groupBy.size() + a] = v;
            }
            rows.add(row);
        }
        List<String> cols = outputColumns();
        return new Result(cols, AggregatePlan.sortAndLimit(rows, cols, sortBy, limit));
    }
}
