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
import java.math.MathContext;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import ai.beestream.jitsql.expr.Expr;

/**
 * SQL NULL in plans: the rewrites that let the kernels, which see a NULL as a stored value and conditions
 * as three-valued, give SQL's answers.
 *
 * <ul>
 * <li>A join's build side drops rows whose keys are NULL: a NULL key matches nothing. (A probe row with a
 * NULL key finds no match in the kernels themselves.)
 * <li>{@code SUM}, {@code AVG} and {@code COUNT(x)} skip NULLs. The kernels sum {@code COALESCE(x, 0)} and
 * count the rows where {@code x} is not NULL; on the host, a group with no such row gets a NULL sum, an
 * average divides by that count, and {@code COUNT(x)} is it. The aggregate's {@code HAVING}, sort and limit
 * then run on the host too.
 * <li>A top-N by a group key that may be NULL sorts on the host, where NULLs go last, as in DuckDB.
 * </ul>
 */
final class Nulls {
    private Nulls() {
    }

    /** Answers whether a column, by name, may hold NULLs. */
    static Predicate<String> columns(Engine engine, PlanNode plan) {
        Map<String, Expr> derived = new HashMap<>();
        collectDerived(plan, derived);
        Set<String> scanned = new HashSet<>();
        collectScans(plan, scanned);
        Map<String, Boolean> memo = new HashMap<>();
        return new Predicate<>() {
            @Override
            public boolean test(String name) {
                Boolean known = memo.get(name);
                if (known != null) {
                    return known;
                }
                memo.put(name, false);
                boolean v;
                Expr d = derived.get(name);
                if (d != null) {
                    v = mayBeNull(d, this);
                } else {
                    v = stored(engine, scanned, name);
                }
                memo.put(name, v);
                return v;
            }
        };
    }

    /**
     * Whether column {@code name} of the plan's tables may hold NULLs. Other tables of the catalog may have a
     * column of that name too, and are not asked; if two of the plan's have one, it may if either's may.
     */
    private static boolean stored(Engine engine, Set<String> scanned, String name) {
        for (String table : scanned) {
            if (engine.catalog().table(table).has(name) && engine.table(table).mayBeNull(name)) {
                return true;
            }
        }
        // Not a column of the files: an aggregate's output, whose NULLs the rewrites below account for.
        return false;
    }

    /** The tables {@code n} reads. */
    private static void collectScans(PlanNode n, Set<String> out) {
        switch (n) {
            case PlanNode.Scan s -> out.add(s.table());
            case PlanNode.Derive d -> collectScans(d.input(), out);
            case PlanNode.Join j -> {
                collectScans(j.probe(), out);
                collectScans(j.build(), out);
            }
            case PlanNode.Filter f -> collectScans(f.input(), out);
            case PlanNode.Aggregate a -> collectScans(a.input(), out);
            case PlanNode.Sort s -> collectScans(s.input(), out);
            case PlanNode.Limit l -> collectScans(l.input(), out);
            case PlanNode.Select s -> collectScans(s.input(), out);
            case PlanNode.Project p -> collectScans(p.input(), out);
            case PlanNode.Union u -> u.inputs().forEach(i -> collectScans(i, out));
            case PlanNode.Window w -> collectScans(w.input(), out);
        }
    }

    private static void collectDerived(PlanNode n, Map<String, Expr> out) {
        switch (n) {
            case PlanNode.Derive d -> {
                out.put(d.name(), d.expr());
                collectDerived(d.input(), out);
            }
            case PlanNode.Join j -> {
                collectDerived(j.probe(), out);
                collectDerived(j.build(), out);
            }
            case PlanNode.Filter f -> collectDerived(f.input(), out);
            case PlanNode.Aggregate a -> collectDerived(a.input(), out);
            case PlanNode.Sort s -> collectDerived(s.input(), out);
            case PlanNode.Limit l -> collectDerived(l.input(), out);
            case PlanNode.Select s -> collectDerived(s.input(), out);
            case PlanNode.Project p -> collectDerived(p.input(), out);
            case PlanNode.Scan s -> {
            }
            case PlanNode.Union u -> u.inputs().forEach(i -> collectDerived(i, out));
            case PlanNode.Window w -> collectDerived(w.input(), out);
        }
    }

    /** True if {@code e} may be NULL when the columns {@code nullable} names may be. */
    static boolean mayBeNull(Expr e, Predicate<String> nullable) {
        return switch (e) {
            case Expr.Col c -> nullable.test(c.name());
            case Expr.Num n -> false;
            case Expr.Str s -> false;
            case Expr.DateLit d -> false;
            case Expr.IsNull n -> false;
            case Expr.Null n -> true;
            case Expr.Coalesce c -> mayBeNull(c.value(), nullable) && mayBeNull(c.otherwise(), nullable);
            case Expr.Case c -> mayBeNull(c.then(), nullable) || mayBeNull(c.otherwise(), nullable);
            default -> Expr.columns(e).stream().anyMatch(nullable);
        };
    }

    /** {@code plan} with each join's build side keeping only the rows whose keys are not NULL. */
    static PlanNode guardJoins(PlanNode plan, Predicate<String> nullable) {
        return switch (plan) {
            case PlanNode.Join j -> new PlanNode.Join(guardJoins(j.probe(), nullable), guardBuild(guardJoins(j.build(), nullable), j.buildKeys(), nullable),
                    j.probeKeys(), j.buildKeys(), j.type());
            case PlanNode.Filter f -> new PlanNode.Filter(guardJoins(f.input(), nullable), f.predicate());
            case PlanNode.Aggregate a -> new PlanNode.Aggregate(guardJoins(a.input(), nullable), a.groupBy(), a.aggs());
            case PlanNode.Sort s -> new PlanNode.Sort(guardJoins(s.input(), nullable), s.by());
            case PlanNode.Limit l -> new PlanNode.Limit(guardJoins(l.input(), nullable), l.n());
            case PlanNode.Derive d -> new PlanNode.Derive(guardJoins(d.input(), nullable), d.name(), d.expr());
            case PlanNode.Select s -> new PlanNode.Select(guardJoins(s.input(), nullable), s.columns());
            case PlanNode.Project p -> new PlanNode.Project(guardJoins(p.input(), nullable), p.outputs());
            case PlanNode.Scan s -> s;
            case PlanNode.Union u -> new PlanNode.Union(u.inputs().stream().map(i -> guardJoins(i, nullable)).toList());
            case PlanNode.Window w -> new PlanNode.Window(guardJoins(w.input(), nullable), w.name(), w.func(), w.arg(), w.partitionBy(), w.orderBy(), w.rows());
        };
    }

    private static PlanNode guardBuild(PlanNode build, List<String> keys, Predicate<String> nullable) {
        List<Expr> tests = new ArrayList<>();
        for (String k : keys) {
            if (nullable.test(k)) {
                tests.add(Expr.isNotNull(Expr.col(k)));
            }
        }
        if (build instanceof PlanNode.Aggregate a) {
            for (Agg g : a.aggs()) {
                if (g.arg() == null || !mayBeNull(g.arg(), nullable)) {
                    continue;
                }
                switch (g.func()) {
                    // The smallest value, and whether the values differ, are over the values that are not NULL.
                    case MIN, MIXED -> tests.add(Expr.isNotNull(g.arg()));
                    default -> throw new UnsupportedOperationException(
                            g.func() + " (" + g.name() + ") in an aggregate joined as a build, over a value that may be NULL");
                }
            }
            return tests.isEmpty() ? a : new PlanNode.Aggregate(new PlanNode.Filter(a.input(), all(tests)), a.groupBy(), a.aggs());
        }
        return tests.isEmpty() ? build : new PlanNode.Filter(build, all(tests));
    }

    private static Expr all(List<Expr> tests) {
        Expr e = tests.get(0);
        for (int i = 1; i < tests.size(); i++) {
            e = Expr.and(e, tests.get(i));
        }
        return e;
    }

    /**
     * The aggregate at the top of {@code plan} (under any {@code HAVING} filters, sort and limit) split into
     * a plan whose aggregates never see a NULL, and the host steps that give SQL's answer from its result; null
     * when the plan needs no split.
     */
    record Split(PlanNode core, java.util.function.UnaryOperator<Result> finish) {
    }

    static Split split(PlanNode plan, Predicate<String> nullable) {
        PlanNode n = plan;
        int limit = -1;
        if (n instanceof PlanNode.Limit l) {
            limit = l.n();
            n = l.input();
        }
        List<String> sortBy = List.of();
        if (n instanceof PlanNode.Sort s) {
            sortBy = s.by();
            n = s.input();
        }
        List<Expr> having = new ArrayList<>();
        while (n instanceof PlanNode.Filter f) {
            having.add(0, f.predicate());
            n = f.input();
        }
        if (!(n instanceof PlanNode.Aggregate a)) {
            return null;
        }
        boolean nullSums = a.aggs().stream().anyMatch(g -> g.arg() != null && mayBeNull(g.arg(), nullable)
                && (g.func() == Agg.Func.SUM || g.func() == Agg.Func.AVG || g.func() == Agg.Func.COUNT));
        boolean nullSortKey = limit >= 0 && sortBy.stream().map(AggregatePlan::sortColumn)
                .anyMatch(s -> a.groupBy().contains(s) && nullable.test(s));
        if (!nullSums && !nullSortKey) {
            return null;
        }
        List<Agg> core = new ArrayList<>();
        List<Agg> aggs = a.aggs();
        for (int i = 0; i < aggs.size(); i++) {
            Agg g = aggs.get(i);
            boolean nul = g.arg() != null && mayBeNull(g.arg(), nullable);
            switch (g.func()) {
                case COUNT -> core.add(nul ? Agg.sum(g.name(), present(g.arg())) : Agg.count(g.name()));
                case SUM -> {
                    core.add(nul ? Agg.sum(g.name(), Expr.coalesce(g.arg(), Expr.lit(0))) : g);
                    if (nul) {
                        core.add(Agg.sum(present(i), present(g.arg())));
                    }
                }
                case AVG -> {
                    if (nul) {
                        core.add(Agg.sum(sum(i), Expr.coalesce(g.arg(), Expr.lit(0))));
                        core.add(Agg.sum(present(i), present(g.arg())));
                    } else {
                        core.add(g);
                    }
                }
                // The kernels skip NULLs, and a group with no value gets NULL.
                case MIN, MAX -> core.add(g);
                default -> {
                    if (nul) {
                        throw new UnsupportedOperationException(g.func() + " (" + g.name() + ") over a value that may be NULL");
                    }
                    core.add(g);
                }
            }
        }
        PlanNode corePlan = new PlanNode.Aggregate(a.input(), a.groupBy(), core);
        List<String> groupBy = a.groupBy();
        List<String> sort = sortBy;
        int lim = limit;
        return new Split(corePlan, r -> {
            List<String> cols = new ArrayList<>(groupBy);
            aggs.forEach(g -> cols.add(g.name()));
            List<Object[]> rows = new ArrayList<>();
            for (Object[] in : r.rows()) {
                Object[] out = new Object[cols.size()];
                for (int k = 0; k < groupBy.size(); k++) {
                    out[k] = in[r.columns().indexOf(groupBy.get(k))];
                }
                for (int i = 0; i < aggs.size(); i++) {
                    Agg g = aggs.get(i);
                    boolean nul = g.arg() != null && mayBeNull(g.arg(), nullable);
                    Object v = in[r.columns().indexOf(g.func() == Agg.Func.AVG && nul ? sum(i) : g.name())];
                    if (nul) {
                        // Over no rows at all, the sums are NULL: no value was present.
                        long present = g.func() == Agg.Func.COUNT ? 0 : count(in[r.columns().indexOf(present(i))]);
                        v = switch (g.func()) {
                            case COUNT -> count(v);
                            case SUM -> present == 0 ? null : v;
                            case AVG -> present == 0 ? null : ((BigDecimal) v).divide(BigDecimal.valueOf(present), MathContext.DECIMAL64).doubleValue();
                            default -> v;
                        };
                    }
                    out[groupBy.size() + i] = v;
                }
                rows.add(out);
            }
            Result res = new Result(cols, rows);
            for (Expr h : having) {
                res = ResultOps.filter(res, h);
            }
            return new Result(cols, AggregatePlan.sortAndLimit(new ArrayList<>(res.rows()), cols, sort, lim));
        });
    }

    private static long count(Object sum) {
        return sum == null ? 0 : ((BigDecimal) sum).longValueExact();
    }

    private static Expr present(Expr arg) {
        return Expr.when(Expr.isNull(arg), Expr.lit(0), Expr.lit(1));
    }

    private static String present(int i) {
        return "$present_" + i;
    }

    private static String sum(int i) {
        return "$sum_" + i;
    }
}
