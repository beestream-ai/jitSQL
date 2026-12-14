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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.parquet.ParquetTable;

/**
 * Operators that run on the host over a query's result rows: {@link PlanNode.Select}, {@link PlanNode.Project},
 * a {@link PlanNode.Join} whose probe side is an aggregate, and filters, aggregates, sorts and limits of such
 * rows. They are few rows, so plain Java serves. A filter right above an aggregate of a plan with joins is its
 * {@code HAVING} condition, which the device plan applies.
 */
final class ResultOps {
    private ResultOps() {
    }

    /** True if {@code n} is an operator over a result rather than over table rows. */
    static boolean isResultOp(PlanNode n) {
        return switch (n) {
            case PlanNode.Select s -> true;
            case PlanNode.Project p -> true;
            case PlanNode.Join j -> producesResult(j.probe());
            case PlanNode.Aggregate a -> producesResult(a.input());
            case PlanNode.Filter f -> producesResult(f.input()) && (Expr.overResult(f.predicate())
                    || !(f.input() instanceof PlanNode.Aggregate a && !producesResult(a.input()) && JoinPlan.hasJoin(a.input())));
            case PlanNode.Sort s -> isResultOp(s.input()) || s.input() instanceof PlanNode.Union;
            case PlanNode.Limit l -> isResultOp(l.input()) || l.input() instanceof PlanNode.Union;
            case PlanNode.Window w -> true;
            default -> false;
        };
    }

    /** True if {@code n}'s rows come out of an aggregate. */
    static boolean producesResult(PlanNode n) {
        return switch (n) {
            case PlanNode.Aggregate a -> true;
            case PlanNode.Sort s -> producesResult(s.input());
            case PlanNode.Limit l -> producesResult(l.input());
            case PlanNode.Select s -> producesResult(s.input());
            case PlanNode.Project p -> producesResult(p.input());
            case PlanNode.Join j -> producesResult(j.probe());
            case PlanNode.Filter f -> producesResult(f.input());
            case PlanNode.Derive d -> producesResult(d.input());
            case PlanNode.Scan s -> false;
            case PlanNode.Union u -> true;
            case PlanNode.Window w -> true;
        };
    }

    /** The input of a result operator. */
    static PlanNode input(PlanNode n) {
        return switch (n) {
            case PlanNode.Select s -> s.input();
            case PlanNode.Project p -> p.input();
            case PlanNode.Join j -> j.probe();
            case PlanNode.Aggregate a -> a.input();
            case PlanNode.Filter f -> f.input();
            case PlanNode.Sort s -> s.input();
            case PlanNode.Limit l -> l.input();
            case PlanNode.Window w -> w.input();
            default -> throw new IllegalArgumentException();
        };
    }

    static Result apply(PlanNode op, Result r, Engine engine) {
        return switch (op) {
            case PlanNode.Select s -> select(r, s.columns());
            case PlanNode.Project p -> project(r, p.outputs());
            case PlanNode.Join j -> join(r, j, engine);
            case PlanNode.Aggregate a -> aggregate(r, a.groupBy(), a.aggs());
            case PlanNode.Filter f -> filter(r, f.predicate());
            case PlanNode.Sort s -> new Result(r.columns(), AggregatePlan.sortAndLimit(new ArrayList<>(r.rows()), r.columns(), s.by(), -1));
            case PlanNode.Limit l -> new Result(r.columns(), AggregatePlan.sortAndLimit(new ArrayList<>(r.rows()), r.columns(), List.of(), l.n()));
            case PlanNode.Window w -> window(r, w);
            default -> throw new IllegalArgumentException();
        };
    }

    /** The rows for which {@code p} holds. */
    static Result filter(Result r, Expr p) {
        p = resolve(p, r);
        List<Object[]> rows = new ArrayList<>();
        for (Object[] row : r.rows()) {
            if (test(p, r, row)) {
                rows.add(row);
            }
        }
        return new Result(r.columns(), rows);
    }

    private static boolean test(Expr e, Result r, Object[] row) {
        return Boolean.TRUE.equals(truth(e, r, row));
    }

    /** SQL's three-valued truth of condition {@code e}: TRUE, FALSE, or null for UNKNOWN. */
    private static Boolean truth(Expr e, Result r, Object[] row) {
        return switch (e) {
            case Expr.And a -> {
                Boolean x = truth(a.left(), r, row);
                Boolean y = truth(a.right(), r, row);
                yield Boolean.FALSE.equals(x) || Boolean.FALSE.equals(y) ? Boolean.FALSE : x == null || y == null ? null : Boolean.TRUE;
            }
            case Expr.Or o -> {
                Boolean x = truth(o.left(), r, row);
                Boolean y = truth(o.right(), r, row);
                yield Boolean.TRUE.equals(x) || Boolean.TRUE.equals(y) ? Boolean.TRUE : x == null || y == null ? null : Boolean.FALSE;
            }
            case Expr.Not n -> {
                Boolean x = truth(n.child(), r, row);
                yield x == null ? null : !x;
            }
            case Expr.IsNull n -> eval(n.value(), r, row) == null;
            case Expr.Like l -> {
                Object v = eval(l.value(), r, row);
                yield v == null ? null : Expr.matches(String.valueOf(v), l.pattern());
            }
            case Expr.In i -> {
                Object v = eval(i.value(), r, row);
                if (v == null) {
                    yield null;
                }
                boolean unknown = false;
                for (Expr x : i.list()) {
                    Object w = eval(x, r, row);
                    if (w == null) {
                        unknown = true;
                    } else if (compare(v, w) == 0) {
                        yield Boolean.TRUE;
                    }
                }
                yield unknown ? null : Boolean.FALSE;
            }
            case Expr.Cmp c -> {
                Object x = eval(c.left(), r, row);
                Object y = eval(c.right(), r, row);
                if (x == null || y == null) {
                    yield null;
                }
                int k = compare(x, y);
                yield switch (c.op()) {
                    case "==" -> k == 0;
                    case "!=" -> k != 0;
                    case "<" -> k < 0;
                    case "<=" -> k <= 0;
                    case ">" -> k > 0;
                    case ">=" -> k >= 0;
                    default -> throw new IllegalArgumentException("comparison " + c.op());
                };
            }
            default -> throw new UnsupportedOperationException("in a filter of the result: " + e);
        };
    }

    private static int compare(Object x, Object y) {
        return x instanceof String || y instanceof String || x instanceof java.time.LocalDate ? asComparable(x).compareTo(y) : num(x).compareTo(num(y));
    }

    @SuppressWarnings("unchecked")
    private static Comparable<Object> asComparable(Object o) {
        return (Comparable<Object>) o;
    }

    /** Groups the rows by {@code groupBy} (in order of first appearance), with sums, counts and averages. */
    static Result aggregate(Result r, List<String> groupBy, List<Agg> aggs) {
        int[] g = groupBy.stream().mapToInt(c -> index(r, c)).toArray();
        List<Expr> args = aggs.stream().map(a -> a.arg() == null ? null : resolve(a.arg(), r)).toList();
        // An argument that is a column is read by its position, not looked up by name on every row.
        int[] at = new int[args.size()];
        for (int i = 0; i < at.length; i++) {
            at[i] = args.get(i) instanceof Expr.Col c ? index(r, c.name()) : -1;
        }
        Map<Object, Group> groups = new java.util.LinkedHashMap<>();
        for (Object[] row : r.rows()) {
            Object key;
            if (g.length == 1) {
                key = keyOf(row[g[0]]);
            } else {
                List<Object> k = new ArrayList<>(g.length);
                for (int c : g) {
                    k.add(keyOf(row[c]));
                }
                key = k;
            }
            Group group = groups.get(key);
            if (group == null) {
                group = new Group(row, g, aggs);
                groups.put(key, group);
            }
            for (int i = 0; i < at.length; i++) {
                Expr a = args.get(i);
                group.acc[i].add(a == null ? Boolean.TRUE : at[i] >= 0 ? row[at[i]] : eval(a, r, row));
            }
        }
        if (groups.isEmpty() && groupBy.isEmpty()) {
            groups.put(List.of(), new Group(new Object[0], g, aggs));
        }
        List<Object[]> rows = new ArrayList<>(groups.size());
        for (Group group : groups.values()) {
            Object[] o = new Object[groupBy.size() + aggs.size()];
            System.arraycopy(group.values, 0, o, 0, groupBy.size());
            for (int i = 0; i < aggs.size(); i++) {
                o[groupBy.size() + i] = group.acc[i].result();
            }
            rows.add(o);
        }
        List<String> cols = new ArrayList<>(groupBy);
        aggs.forEach(a -> cols.add(a.name()));
        return new Result(cols, rows);
    }

    /** One group of a host aggregate: its first row's group values and one accumulator per aggregate. */
    private static final class Group {
        final Object[] values;
        final Acc[] acc;

        Group(Object[] row, int[] g, List<Agg> aggs) {
            values = new Object[g.length];
            for (int i = 0; i < g.length; i++) {
                values[i] = row[g[i]];
            }
            acc = new Acc[aggs.size()];
            for (int i = 0; i < acc.length; i++) {
                acc[i] = new Acc(aggs.get(i).func());
            }
        }
    }

    /**
     * One aggregate of one group, on the host: NULLs are skipped. It does only its own function's work. Sums
     * of {@code Long} values stay in a {@code long} until one would overflow or a value of another type comes.
     */
    private static final class Acc {
        final Agg.Func func;
        long n;
        long longSum;
        BigDecimal sum;
        BigDecimal squares = BigDecimal.ZERO;
        Object min;
        Object max;
        Set<Object> distinct;

        Acc(Agg.Func func) {
            this.func = func;
        }

        void add(Object v) {
            if (v == null) {
                return;
            }
            n++;
            switch (func) {
                case COUNT -> {
                }
                case SUM, AVG, STDDEV_SAMP -> {
                    if (v instanceof Number) {
                        addNumber(v);
                        if (func == Agg.Func.STDDEV_SAMP) {
                            BigDecimal x = num(v);
                            squares = squares.add(x.multiply(x));
                        }
                    }
                }
                case MIN -> {
                    if (!(v instanceof Boolean) && (min == null || compare(v, min) < 0)) {
                        min = v;
                    }
                }
                case MAX -> {
                    if (!(v instanceof Boolean) && (max == null || compare(v, max) > 0)) {
                        max = v;
                    }
                }
                case COUNT_DISTINCT -> {
                    if (!(v instanceof Boolean)) {
                        if (distinct == null) {
                            distinct = new HashSet<>();
                        }
                        distinct.add(keyOf(v));
                    }
                }
                case MIXED, SINGLE -> throw new UnsupportedOperationException(func + " over a result");
            }
        }

        private void addNumber(Object v) {
            if (sum == null && v instanceof Long l) {
                long s = longSum + l;
                if (((longSum ^ s) & (l ^ s)) >= 0) {
                    longSum = s;
                    return;
                }
            }
            if (sum == null) {
                sum = BigDecimal.valueOf(longSum);
            }
            sum = sum.add(num(v));
        }

        /** The sum of the numbers added: exact, at the largest scale among them and never below 0. */
        private BigDecimal total() {
            return sum == null ? BigDecimal.valueOf(longSum) : sum;
        }

        Object result() {
            return switch (func) {
                case COUNT -> n;
                case SUM -> n == 0 ? null : total();
                case AVG -> n == 0 ? null : total().divide(BigDecimal.valueOf(n), MathContext.DECIMAL64).doubleValue();
                case MIN -> min;
                case MAX -> max;
                case COUNT_DISTINCT -> distinct == null ? 0L : (long) distinct.size();
                case STDDEV_SAMP -> n < 2 ? null
                        : Math.sqrt(squares.subtract(total().multiply(total()).divide(BigDecimal.valueOf(n), MathContext.DECIMAL128))
                                .divide(BigDecimal.valueOf(n - 1), MathContext.DECIMAL128).max(BigDecimal.ZERO).doubleValue());
                case MIXED, SINGLE -> throw new UnsupportedOperationException(func + " over a result");
            };
        }
    }

    private static int index(Result r, String c) {
        int i = r.columns().indexOf(c);
        if (i < 0) {
            throw new IllegalArgumentException("column " + c + " is not an output column");
        }
        return i;
    }

    static Result select(Result r, List<String> columns) {
        int[] idx = columns.stream().mapToInt(c -> index(r, c)).toArray();
        List<Object[]> rows = new ArrayList<>();
        for (Object[] row : r.rows()) {
            Object[] o = new Object[idx.length];
            for (int i = 0; i < idx.length; i++) {
                o[i] = row[idx[i]];
            }
            rows.add(o);
        }
        return new Result(columns, rows);
    }

    /** {@code e} with every aggregate over the result's rows replaced by its value, computed once. */
    private static Expr resolve(Expr e, Result r) {
        return switch (e) {
            case Expr.Over o -> new Expr.Num(over(o, r));
            case Expr.And a -> new Expr.And(resolve(a.left(), r), resolve(a.right(), r));
            case Expr.Or o -> new Expr.Or(resolve(o.left(), r), resolve(o.right(), r));
            case Expr.Not n -> new Expr.Not(resolve(n.child(), r));
            case Expr.Cmp c -> new Expr.Cmp(c.op(), resolve(c.left(), r), resolve(c.right(), r));
            case Expr.Arith a -> new Expr.Arith(a.op(), resolve(a.left(), r), resolve(a.right(), r));
            case Expr.Neg n -> new Expr.Neg(resolve(n.child(), r));
            default -> e;
        };
    }

    static Result project(Result r, List<PlanNode.Out> outs) {
        outs = outs.stream().map(o -> new PlanNode.Out(o.name(), resolve(o.expr(), r))).toList();
        List<Object[]> rows = new ArrayList<>();
        for (Object[] row : r.rows()) {
            Object[] o = new Object[outs.size()];
            for (int i = 0; i < outs.size(); i++) {
                o[i] = eval(outs.get(i).expr(), r, row);
            }
            rows.add(o);
        }
        return new Result(outs.stream().map(PlanNode.Out::name).toList(), rows);
    }

    /** {@code e} over one result row: numbers as exact decimals, except that division rounds to 16 digits. */
    private static Object eval(Expr e, Result r, Object[] row) {
        return switch (e) {
            case Expr.Col c -> row[index(r, c.name())];
            case Expr.Num n -> n.value();
            case Expr.Str s -> s.value();
            case Expr.DateLit d -> d.value();
            case Expr.Over o -> over(o, r);
            case Expr.Neg n -> {
                Object v = eval(n.child(), r, row);
                yield v == null ? null : num(v).negate();
            }
            case Expr.Arith a -> {
                Object xv = eval(a.left(), r, row);
                Object yv = eval(a.right(), r, row);
                if (xv == null || yv == null) {
                    yield null;
                }
                BigDecimal x = num(xv);
                BigDecimal y = num(yv);
                yield switch (a.op()) {
                    case '+' -> x.add(y);
                    case '-' -> x.subtract(y);
                    case '*' -> x.multiply(y);
                    // Division by zero gives NULL, as in DuckDB.
                    case '/' -> y.signum() == 0 ? null : x.divide(y, MathContext.DECIMAL64);
                    default -> throw new IllegalArgumentException("operator " + a.op());
                };
            }
            case Expr.Null n -> null;
            case Expr.Substr s -> {
                Object v = eval(s.value(), r, row);
                if (v == null) {
                    yield null;
                }
                String t = String.valueOf(v);
                int from = Math.min(t.length(), Math.max(0, s.from() - 1));
                yield t.substring(from, Math.min(t.length(), from + s.length()));
            }
            case Expr.Round a -> {
                Object v = eval(a.value(), r, row);
                yield v == null ? null : num(v).setScale(a.digits(), java.math.RoundingMode.HALF_UP);
            }
            case Expr.Sqrt a -> {
                Object v = eval(a.value(), r, row);
                yield v == null ? null : num(v).sqrt(java.math.MathContext.DECIMAL128);
            }
            case Expr.Abs a -> {
                Object v = eval(a.value(), r, row);
                yield v == null ? null : num(v).abs();
            }
            case Expr.Upper u -> {
                Object v = eval(u.value(), r, row);
                yield v == null ? null : String.valueOf(v).toUpperCase(java.util.Locale.ROOT);
            }
            case Expr.Lower l -> {
                Object v = eval(l.value(), r, row);
                yield v == null ? null : String.valueOf(v).toLowerCase(java.util.Locale.ROOT);
            }
            case Expr.Concat c -> {
                Object a = eval(c.a(), r, row);
                Object b = eval(c.b(), r, row);
                yield a == null || b == null ? null : String.valueOf(a) + b;
            }
            case Expr.Coalesce c -> {
                Object v = eval(c.value(), r, row);
                yield v != null ? v : eval(c.otherwise(), r, row);
            }
            case Expr.Case k -> Boolean.TRUE.equals(truth(k.cond(), r, row)) ? eval(k.then(), r, row) : eval(k.otherwise(), r, row);
            default -> throw new UnsupportedOperationException("in a projection of the result: " + e);
        };
    }

    /** An aggregate over every row of {@code r}. */
    private static BigDecimal over(Expr.Over o, Result r) {
        BigDecimal acc = null;
        for (Object[] row : r.rows()) {
            Object ov = eval(o.value(), r, row);
            if (ov == null) {
                continue;
            }
            BigDecimal v = num(ov);
            acc = acc == null ? v : switch (o.func()) {
                case "sum" -> acc.add(v);
                case "max" -> acc.max(v);
                default -> throw new IllegalArgumentException("aggregate " + o.func() + " over the result");
            };
        }
        return acc == null ? BigDecimal.ZERO : acc;
    }

    private static BigDecimal num(Object v) {
        return switch (v) {
            case BigDecimal b -> b;
            case Long l -> BigDecimal.valueOf(l);
            case Integer i -> BigDecimal.valueOf(i);
            case Double d -> BigDecimal.valueOf(d);
            default -> throw new IllegalArgumentException("not a number: " + v);
        };
    }

    /** {@code UNION ALL} of results: their rows, with the first's column names. */
    static Result union(List<Result> rs) {
        List<Object[]> rows = new ArrayList<>();
        int width = rs.get(0).columns().size();
        for (Result r : rs) {
            if (r.columns().size() != width) {
                throw new IllegalArgumentException("a union of " + width + " and " + r.columns().size() + " columns");
            }
            rows.addAll(r.rows());
        }
        return new Result(rs.get(0).columns(), rows);
    }

    /** A value as a join or group key: numbers equal by value whatever their Java type. */
    /** A number in one form for every scale: no trailing zeros, and never a negative scale (5270, not 5.27E+3). */
    private static BigDecimal number(BigDecimal b) {
        if (b.scale() == 0) {
            return b;
        }
        BigDecimal n = b.stripTrailingZeros();
        return n.scale() < 0 ? n.setScale(0) : n;
    }

    static Object keyOf(Object v) {
        return switch (v) {
            case null -> null;
            case BigDecimal b -> number(b);
            case Long l -> BigDecimal.valueOf(l);
            case Integer i -> BigDecimal.valueOf(i);
            case Double d -> number(BigDecimal.valueOf(d));
            default -> v;
        };
    }

    /**
     * Joins two results on the host by hashing the build's keys: inner, left (build columns NULL where no row
     * matches), semi or anti; no keys joins every pair (a cross join). A NULL key matches nothing.
     */
    static Result hashJoin(Result probe, Result build, PlanNode.Join j) {
        int[] pk = j.probeKeys().stream().mapToInt(c -> index(probe, c)).toArray();
        int[] bk = j.buildKeys().stream().mapToInt(c -> index(build, c)).toArray();
        Map<List<Object>, List<Object[]>> table = new HashMap<>();
        for (Object[] row : build.rows()) {
            List<Object> key = key(row, bk);
            if (key != null) {
                table.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
            }
        }
        boolean adds = j.type() == PlanNode.JoinType.INNER || j.type() == PlanNode.JoinType.LEFT || j.type() == PlanNode.JoinType.FULL;
        Set<List<Object>> matched = new HashSet<>();
        List<String> cols = new ArrayList<>(probe.columns());
        List<Integer> from = new ArrayList<>();
        if (adds) {
            for (int i = 0; i < build.columns().size(); i++) {
                if (!cols.contains(build.columns().get(i))) {
                    cols.add(build.columns().get(i));
                    from.add(i);
                }
            }
        }
        List<Object[]> rows = new ArrayList<>();
        for (Object[] row : probe.rows()) {
            List<Object> key = key(row, pk);
            List<Object[]> match = key == null ? null : table.get(key);
            switch (j.type()) {
                case SEMI -> {
                    if (match != null) {
                        rows.add(row);
                    }
                }
                case ANTI -> {
                    if (match == null) {
                        rows.add(row);
                    }
                }
                case INNER, LEFT, FULL -> {
                    if (match == null) {
                        if (j.type() != PlanNode.JoinType.INNER) {
                            rows.add(java.util.Arrays.copyOf(row, cols.size()));
                        }
                        continue;
                    }
                    matched.add(key);
                    for (Object[] b : match) {
                        Object[] o = java.util.Arrays.copyOf(row, cols.size());
                        for (int i = 0; i < from.size(); i++) {
                            o[row.length + i] = b[from.get(i)];
                        }
                        rows.add(o);
                    }
                }
            }
        }
        if (j.type() == PlanNode.JoinType.FULL) {
            // The build rows nothing matched, with NULL for the probe's columns.
            for (Object[] b : build.rows()) {
                List<Object> key = key(b, bk);
                if (key != null && matched.contains(key)) {
                    continue;
                }
                Object[] o = new Object[cols.size()];
                for (int i = 0; i < from.size(); i++) {
                    o[probe.columns().size() + i] = b[from.get(i)];
                }
                rows.add(o);
            }
        }
        return new Result(cols, rows);
    }

    /** Window function {@code w} over {@code r}: a column added, the rows in their order. */
    static Result window(Result r, PlanNode.Window w) {
        int[] part = w.partitionBy().stream().mapToInt(c -> index(r, c)).toArray();
        Expr arg = w.arg() == null ? null : resolve(w.arg(), r);
        Map<List<Object>, List<Integer>> parts = new java.util.LinkedHashMap<>();
        for (int i = 0; i < r.rows().size(); i++) {
            Object[] row = r.rows().get(i);
            List<Object> key = new ArrayList<>();
            for (int p : part) {
                key.add(keyOf(row[p]));
            }
            parts.computeIfAbsent(key, k -> new ArrayList<>()).add(i);
        }
        java.util.Comparator<Object[]> order = w.orderBy().isEmpty() ? null : AggregatePlan.comparator(r.columns(), w.orderBy());
        Object[] out = new Object[r.rows().size()];
        for (List<Integer> rowsOf : parts.values()) {
            if (order != null) {
                rowsOf.sort((a, b) -> order.compare(r.rows().get(a), r.rows().get(b)));
            }
            int n = rowsOf.size();
            switch (w.func()) {
                case "rank", "dense_rank", "row_number" -> {
                    int rank = 0;
                    int dense = 0;
                    for (int i = 0; i < n; i++) {
                        boolean peer = i > 0 && order != null && order.compare(r.rows().get(rowsOf.get(i - 1)), r.rows().get(rowsOf.get(i))) == 0;
                        if (!peer) {
                            rank = i + 1;
                            dense++;
                        }
                        out[rowsOf.get(i)] = (long) switch (w.func()) {
                            case "rank" -> rank;
                            case "dense_rank" -> dense;
                            default -> i + 1;
                        };
                    }
                }
                default -> {
                    Agg.Func f = switch (w.func()) {
                        case "sum" -> Agg.Func.SUM;
                        case "avg" -> Agg.Func.AVG;
                        case "min" -> Agg.Func.MIN;
                        case "max" -> Agg.Func.MAX;
                        case "count" -> Agg.Func.COUNT;
                        default -> throw new UnsupportedOperationException("window function " + w.func());
                    };
                    Acc acc = new Acc(f);
                    if (order == null) {
                        for (int i : rowsOf) {
                            acc.add(arg == null ? Boolean.TRUE : eval(arg, r, r.rows().get(i)));
                        }
                        Object v = acc.result();
                        for (int i : rowsOf) {
                            out[i] = v;
                        }
                        continue;
                    }
                    for (int i = 0; i < n; i++) {
                        acc.add(arg == null ? Boolean.TRUE : eval(arg, r, r.rows().get(rowsOf.get(i))));
                        if (w.rows()) {
                            out[rowsOf.get(i)] = acc.result();
                            continue;
                        }
                        // RANGE: the row's peers are in its frame; they all take the value after the last.
                        int last = i;
                        while (last + 1 < n && order.compare(r.rows().get(rowsOf.get(last)), r.rows().get(rowsOf.get(last + 1))) == 0) {
                            last++;
                            acc.add(arg == null ? Boolean.TRUE : eval(arg, r, r.rows().get(rowsOf.get(last))));
                        }
                        Object v = acc.result();
                        for (int k = i; k <= last; k++) {
                            out[rowsOf.get(k)] = v;
                        }
                        i = last;
                    }
                }
            }
        }
        List<String> cols = new ArrayList<>(r.columns());
        cols.add(w.name());
        List<Object[]> rows = new ArrayList<>();
        for (int i = 0; i < out.length; i++) {
            Object[] o = java.util.Arrays.copyOf(r.rows().get(i), cols.size());
            o[cols.size() - 1] = out[i];
            rows.add(o);
        }
        return new Result(cols, rows);
    }

    /** The key of {@code row} at columns {@code at}, or null if any part is NULL. */
    private static List<Object> key(Object[] row, int[] at) {
        List<Object> k = new ArrayList<>(at.length);
        for (int i : at) {
            Object v = keyOf(row[i]);
            if (v == null) {
                return null;
            }
            k.add(v);
        }
        return k;
    }

    /** Joins the result's rows with {@code j.build()} by looking up their keys; rows without a match drop out. */
    static Result join(Result r, PlanNode.Join j, Engine engine) {
        if (j.type() != PlanNode.JoinType.INNER) {
            throw new UnsupportedOperationException("a " + j.type() + " join after an aggregate");
        }
        int k = index(r, j.probeKey());
        Set<Long> keys = new HashSet<>();
        for (Object[] row : r.rows()) {
            // A NULL key matches nothing.
            if (row[k] != null) {
                keys.add(((Number) row[k]).longValue());
            }
        }
        Set<String> have = new HashSet<>(r.columns());
        Map<Long, Map<String, Object>> found = lookup(j.build(), j.buildKey(), keys, engine);
        List<String> added = new ArrayList<>();
        found.values().stream().findFirst().ifPresent(m -> m.keySet().forEach(c -> {
            if (!have.contains(c)) {
                added.add(c);
            }
        }));
        if (found.isEmpty()) {
            added.addAll(columns(j.build(), engine));
            added.removeIf(have::contains);
        }
        List<String> cols = new ArrayList<>(r.columns());
        cols.addAll(added);
        // Each found row's added columns, in order, read once rather than by name for every result row.
        Map<Long, Object[]> values = new HashMap<>(found.size() * 2);
        found.forEach((key, m) -> {
            Object[] v = new Object[added.size()];
            for (int i = 0; i < v.length; i++) {
                v[i] = m.get(added.get(i));
            }
            values.put(key, v);
        });
        List<Object[]> rows = new ArrayList<>(r.rows().size());
        for (Object[] row : r.rows()) {
            Object[] v = row[k] == null ? null : values.get(((Number) row[k]).longValue());
            if (v == null) {
                continue;
            }
            Object[] o = java.util.Arrays.copyOf(row, cols.size());
            System.arraycopy(v, 0, o, row.length, v.length);
            rows.add(o);
        }
        return new Result(cols, rows);
    }

    private static List<String> columns(PlanNode n, Engine engine) {
        return switch (n) {
            case PlanNode.Scan s -> engine.table(s.table()).def().columns().stream().map(c -> c.name()).toList();
            case PlanNode.Join j -> {
                List<String> out = new ArrayList<>(columns(j.probe(), engine));
                out.addAll(columns(j.build(), engine));
                yield out;
            }
            default -> throw new UnsupportedOperationException(n.getClass().getSimpleName() + " in the build side of a join after an aggregate");
        };
    }

    /**
     * Every column of {@code build}'s rows whose {@code key} is in {@code keys}, by key: the scan's rows are found
     * by reading only the row groups whose key statistics can hold one of the keys, and its joins are looked up
     * the same way, recursively.
     */
    private static Map<Long, Map<String, Object>> lookup(PlanNode build, String key, Set<Long> keys, Engine engine) {
        List<PlanNode.Join> joins = new ArrayList<>();
        PlanNode n = build;
        while (n instanceof PlanNode.Join j) {
            joins.add(0, j);
            n = j.probe();
        }
        if (!(n instanceof PlanNode.Scan scan)) {
            throw new UnsupportedOperationException(n.getClass().getSimpleName() + " in the build side of a join after an aggregate");
        }
        ParquetTable t = engine.table(scan.table());
        List<String> cols = t.def().columns().stream().map(c -> c.name()).toList();
        long lo = Long.MAX_VALUE;
        long hi = Long.MIN_VALUE;
        for (long x : keys) {
            lo = Math.min(lo, x);
            hi = Math.max(hi, x);
        }
        Map<Long, Map<String, Object>> out = new HashMap<>();
        for (ParquetTable.RowGroup rg : t.rowGroups()) {
            ParquetTable.Chunk ch = rg.chunks().get(key);
            if (ch.min() <= ch.max() && (ch.max() < lo || ch.min() > hi)) {
                continue;
            }
            Object[] all = t.values(rg, key, java.util.stream.IntStream.range(0, rg.rows()).toArray());
            List<Integer> at = new ArrayList<>();
            for (int i = 0; i < all.length; i++) {
                if (keys.contains(((Number) all[i]).longValue())) {
                    at.add(i);
                }
            }
            if (at.isEmpty()) {
                continue;
            }
            int[] rows = at.stream().mapToInt(Integer::intValue).toArray();
            List<Map<String, Object>> found = new ArrayList<>();
            for (int i = 0; i < rows.length; i++) {
                found.add(new HashMap<>());
            }
            for (String c : cols) {
                Object[] v = t.values(rg, c, rows);
                for (int i = 0; i < rows.length; i++) {
                    found.get(i).put(c, v[i]);
                }
            }
            for (int i = 0; i < rows.length; i++) {
                if (out.put(((Number) all[rows[i]]).longValue(), found.get(i)) != null) {
                    throw new IllegalStateException(scan.table() + "." + key + " is not unique");
                }
            }
        }
        for (PlanNode.Join j : joins) {
            Set<Long> inner = new LinkedHashSet<>();
            out.values().forEach(m -> inner.add(((Number) m.get(j.probeKey())).longValue()));
            Map<Long, Map<String, Object>> sub = lookup(j.build(), j.buildKey(), inner, engine);
            out.values().removeIf(m -> {
                Map<String, Object> s = sub.get(((Number) m.get(j.probeKey())).longValue());
                if (s == null) {
                    return true;
                }
                s.forEach(m::putIfAbsent);
                return false;
            });
        }
        return out;
    }
}
