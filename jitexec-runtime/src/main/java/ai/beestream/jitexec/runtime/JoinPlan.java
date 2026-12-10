package ai.beestream.jitexec.runtime;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.columnar.SqlType;
import ai.beestream.jitexec.columnar.WireType;
import ai.beestream.jitexec.expr.AggregateKernel;
import ai.beestream.jitexec.expr.BuildKernel;
import ai.beestream.jitexec.expr.Codegen;
import ai.beestream.jitexec.expr.Expr;
import ai.beestream.jitexec.expr.Inputs;
import ai.beestream.jitexec.expr.KeyedAggregateKernel;
import ai.beestream.jitexec.expr.TopNKernel;
import ai.beestream.jitexec.parquet.ParquetTable;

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

    /** A join's build side. */
    static final class Stage {
        Pipeline pipe;
        BuildKernel kernel;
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
            List<Column> out = new ArrayList<>(kernel.payload);
            if (ownPresence) {
                out.add(presence);
            }
            return out;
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
        if (!(n instanceof PlanNode.Aggregate a)) {
            throw new UnsupportedOperationException("a plan with joins must end in an aggregate, not " + n.getClass().getSimpleName());
        }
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
            sink = Sink.DENSE;
            denseKernel = AggregateKernel.generate(new AggregateKernel.Spec(probe.inputs, probe.predicate, keys, sums.sums()));
            dense = new AggregatePlan(probe.table, probe.inputs.columns(), denseKernel, aggs, groupBy, sortBy, sums.slotOf());
            dense.limit = limit;
            return;
        }
        sink = Sink.KEYED;
        lowerKeyed(keys);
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
        PlanNode n = node;
        while (!(n instanceof PlanNode.Scan)) {
            switch (n) {
                case PlanNode.Filter f -> {
                    filters.add(f.predicate());
                    n = f.input();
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
        Expr pred = null;
        for (Expr f : filters) {
            pred = pred == null ? f : Expr.and(pred, f);
        }
        p.predicate = pred;
        Set<String> all = new LinkedHashSet<>(needed);
        filters.forEach(f -> all.addAll(Expr.columns(f)));
        joins.forEach(j -> all.add(j.probeKey()));

        List<Column> rows = new ArrayList<>();
        for (String c : all) {
            if (p.table.def().has(c)) {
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

    /** Column names a subtree can provide. */
    private Set<String> available(PlanNode n) {
        return switch (n) {
            case PlanNode.Scan s -> {
                Set<String> out = new LinkedHashSet<>();
                engine.table(s.table()).def().columns().forEach(c -> out.add(c.name()));
                yield out;
            }
            case PlanNode.Filter f -> available(f.input());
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
        // One wide integer key; every other group column comes from a join on that key.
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
        if (limit < 0 || sortBy.isEmpty()) {
            throw new UnsupportedOperationException("grouping by the wide key " + key.name() + " needs ORDER BY ... LIMIT");
        }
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
        for (String s : sortBy) {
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
            offsets.add(key.lo() - s.kernel.lo);
        }
        top = new TopNKernel(key.lo(), k.slots, k.presenceSlot(), deps, offsets, order, limit);
        topOrder = order;
    }

    private List<String> aggNames() {
        return aggs.stream().map(Agg::name).toList();
    }

    private Stage stageProviding(String name) {
        for (Stage s : probe.joins) {
            if (s.kernel.payload.stream().anyMatch(c -> c.name().equals(name))) {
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
    private int[] bestCandidates(int[] cand, long[] vals) {
        int total = cand.length;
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
        int total = cand.length;
        List<Object[]> rows = new ArrayList<>();
        Column key = keyed.key;
        int slot0 = 1 + deps.size();
        for (int i : bestCandidates(cand, vals)) {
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
