package ai.beestream.jitexec.runtime;

import java.math.BigDecimal;
import java.math.MathContext;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import ai.beestream.jitexec.expr.Expr;
import ai.beestream.jitexec.parquet.ParquetTable;

/**
 * Operators that run on the host over a query's result rows: {@link PlanNode.Select}, {@link PlanNode.Project}
 * and a {@link PlanNode.Join} whose probe side is an aggregate. They are few rows, so plain Java serves.
 */
final class ResultOps {
    private ResultOps() {
    }

    /** True if {@code n} is an operator over a result rather than over table rows. */
    static boolean isResultOp(PlanNode n) {
        return n instanceof PlanNode.Select || n instanceof PlanNode.Project || (n instanceof PlanNode.Join j && producesResult(j.probe()));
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
            case PlanNode.Scan s -> false;
        };
    }

    /** The input of a result operator. */
    static PlanNode input(PlanNode n) {
        return switch (n) {
            case PlanNode.Select s -> s.input();
            case PlanNode.Project p -> p.input();
            case PlanNode.Join j -> j.probe();
            default -> throw new IllegalArgumentException();
        };
    }

    static Result apply(PlanNode op, Result r, Engine engine) {
        return switch (op) {
            case PlanNode.Select s -> select(r, s.columns());
            case PlanNode.Project p -> project(r, p.outputs());
            case PlanNode.Join j -> join(r, j, engine);
            default -> throw new IllegalArgumentException();
        };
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

    static Result project(Result r, List<PlanNode.Out> outs) {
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
            case Expr.Neg n -> num(eval(n.child(), r, row)).negate();
            case Expr.Arith a -> {
                BigDecimal x = num(eval(a.left(), r, row));
                BigDecimal y = num(eval(a.right(), r, row));
                yield switch (a.op()) {
                    case '+' -> x.add(y);
                    case '-' -> x.subtract(y);
                    case '*' -> x.multiply(y);
                    case '/' -> x.divide(y, MathContext.DECIMAL64);
                    default -> throw new IllegalArgumentException("operator " + a.op());
                };
            }
            default -> throw new UnsupportedOperationException("in a projection of the result: " + e);
        };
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

    /** Joins the result's rows with {@code j.build()} by looking up their keys; rows without a match drop out. */
    static Result join(Result r, PlanNode.Join j, Engine engine) {
        if (j.type() != PlanNode.JoinType.INNER) {
            throw new UnsupportedOperationException("a " + j.type() + " join after an aggregate");
        }
        int k = index(r, j.probeKey());
        Set<Long> keys = new HashSet<>();
        for (Object[] row : r.rows()) {
            keys.add(((Number) row[k]).longValue());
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
        List<Object[]> rows = new ArrayList<>();
        for (Object[] row : r.rows()) {
            Map<String, Object> m = found.get(((Number) row[k]).longValue());
            if (m == null) {
                continue;
            }
            Object[] o = java.util.Arrays.copyOf(row, cols.size());
            for (int i = 0; i < added.size(); i++) {
                o[row.length + i] = m.get(added.get(i));
            }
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
