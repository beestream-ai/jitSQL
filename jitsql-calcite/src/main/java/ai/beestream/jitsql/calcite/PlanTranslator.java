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
package ai.beestream.jitsql.calcite;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinInfo;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.DateString;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.runtime.Agg;
import ai.beestream.jitsql.runtime.PlanNode;

/**
 * Translates a Calcite relational plan into a jitSQL {@link PlanNode}, or throws
 * {@link UnsupportedOperationException} for a shape jitSQL has no operator for.
 *
 * <p>jitSQL names columns, where Calcite numbers fields. Below an aggregate a field is an expression over the
 * scanned tables' columns, so projections fold into the filters, keys and aggregate arguments that use them.
 * From an aggregate up, a field is a column of the result, by name. jitSQL needs names unique across the scans
 * of a plan, so a column whose name another table also has, and every column of a second scan of a table, is
 * read under an alias ({@code column + "_" + k}).
 */
public final class PlanTranslator {
    /** A translated plan and the names of its output columns, in the Calcite plan's field order. */
    public record Plan(PlanNode node, List<String> columns) {
    }

    /** A plan in translation: its fields as expressions, and whether it is a result (an aggregate or above). */
    private record Rel(PlanNode node, List<Expr> fields, boolean result) {
    }

    private final Catalog catalog;
    private final RexBuilder rex;
    /** Columns known to repeat: never an inner join's build key. */
    private final Set<String> repeats;
    private final java.util.Map<String, Integer> scanned = new java.util.HashMap<>();
    /** Scans of a table already scanned: their columns are read under aliases ({@code column + "_" + k}). */
    private final java.util.IdentityHashMap<PlanNode, java.util.Map<String, String>> aliased = new java.util.IdentityHashMap<>();
    private int names;
    /** Column names the plan's scans have used so far. */
    private final Set<String> taken = new HashSet<>();

    private PlanTranslator(Catalog catalog, RexBuilder rex, Set<String> repeats) {
        this.catalog = catalog;
        this.rex = rex;
        this.repeats = repeats;
    }

    /** {@code rel} as a jitSQL plan; throws {@link UnsupportedOperationException} if it has no translation. */
    public static Plan translate(RelNode rel, Catalog catalog) {
        return translate(rel, catalog, Set.of());
    }

    /**
     * As {@link #translate(RelNode, Catalog)}, never building an inner join on a column of {@code repeats}
     * (columns a run found repeating, by their names in the plan).
     */
    public static Plan translate(RelNode rel, Catalog catalog, Set<String> repeats) {
        PlanTranslator t = new PlanTranslator(catalog, rel.getCluster().getRexBuilder(), repeats);
        Rel r = t.rel(rel);
        List<String> cols = new ArrayList<>();
        for (Expr e : r.fields()) {
            if (!(e instanceof Expr.Col c)) {
                throw new UnsupportedOperationException("an output computed from rows, not from a result");
            }
            cols.add(c.name());
        }
        PlanNode node = r.node();
        if (!r.result()) {
            node = node.select(cols.toArray(String[]::new));
        }
        if (!t.aliased.isEmpty()) {
            Set<String> used = new HashSet<>();
            referenced(node, used);
            node = t.withAliases(node, used);
        }
        return new Plan(node, cols);
    }

    private String fresh(String prefix) {
        return "jx_" + prefix + names++;
    }

    private Rel rel(RelNode n) {
        return switch (n) {
            case TableScan s -> scan(s);
            case Filter f -> filter(f);
            case Project p -> project(p);
            case Aggregate a -> aggregate(a);
            case Join j -> join(j);
            case Sort s -> sort(s);
            default -> throw new UnsupportedOperationException(n.getRelTypeName());
        };
    }

    private Rel scan(TableScan s) {
        List<String> path = s.getTable().getQualifiedName();
        String table = path.get(path.size() - 1);
        catalog.table(table);
        int k = scanned.merge(table, 1, Integer::sum);
        List<Expr> fields = new ArrayList<>();
        // A new Scan object per scan: aliases are looked up by identity.
        PlanNode node = new PlanNode.Scan(table);
        java.util.Map<String, String> alias = new java.util.LinkedHashMap<>();
        for (String c : s.getRowType().getFieldNames()) {
            // A second scan of a table, or a column whose name another table also has, reads it under an alias,
            // so that every name in the plan belongs to one scan.
            boolean shared = k > 1 || catalog.tables().stream().filter(t -> t.has(c)).count() > 1;
            String name = c;
            if (shared) {
                int j = Math.max(k, 1);
                do {
                    name = c + "_" + j++;
                } while (taken.contains(name) || hasColumn(name));
                alias.put(name, c);
            }
            taken.add(name);
            fields.add(Expr.col(name));
        }
        if (!alias.isEmpty()) {
            aliased.put(node, alias);
        }
        return new Rel(node, fields, false);
    }

    private boolean hasColumn(String name) {
        return catalog.tables().stream().anyMatch(t -> t.has(name));
    }

    private Rel filter(Filter f) {
        Rel in = rel(f.getInput());
        return new Rel(in.node().filter(expr(f.getCondition(), in.fields())), in.fields(), in.result());
    }

    private Rel project(Project p) {
        Rel in = rel(p.getInput());
        List<Expr> outs = new ArrayList<>();
        for (RexNode e : p.getProjects()) {
            outs.add(expr(e, in.fields()));
        }
        if (!in.result() || outs.stream().allMatch(e -> e instanceof Expr.Col)) {
            return new Rel(in.node(), outs, in.result());
        }
        List<PlanNode.Out> o = new ArrayList<>();
        List<Expr> fields = new ArrayList<>();
        for (Expr e : outs) {
            String name = fresh("p");
            o.add(PlanNode.as(name, e));
            fields.add(Expr.col(name));
        }
        return new Rel(in.node().project(o.toArray(PlanNode.Out[]::new)), fields, true);
    }

    private Rel aggregate(Aggregate a) {
        if (a.getGroupType() != Aggregate.Group.SIMPLE) {
            throw new UnsupportedOperationException("grouping sets");
        }
        Rel in = rel(a.getInput());
        PlanNode node = in.node();
        List<String> keys = new ArrayList<>();
        for (int g : a.getGroupSet()) {
            Expr e = in.fields().get(g);
            if (e instanceof Expr.Col c) {
                keys.add(c.name());
            } else if (!in.result() && Expr.columns(e).size() == 1) {
                String name = fresh("d");
                node = derive(node, Expr.columns(e).iterator().next(), name, e);
                keys.add(name);
            } else {
                throw new UnsupportedOperationException("a group key computed from several columns");
            }
        }
        // A scalar sub-query's value over a result of one row (an aggregate without groups) is that row's value.
        if (keys.isEmpty() && isScalar(node) && !a.getAggCallList().isEmpty() && a.getAggCallList().stream().allMatch(
                c -> c.getAggregation().getKind() == SqlKind.SINGLE_VALUE && c.getArgList().size() == 1 && c.filterArg < 0)) {
            List<Expr> pass = new ArrayList<>();
            a.getAggCallList().forEach(c -> pass.add(in.fields().get(c.getArgList().get(0))));
            return new Rel(node, pass, in.result());
        }
        List<Agg> aggs = new ArrayList<>();
        List<Expr> fields = new ArrayList<>();
        keys.forEach(k -> fields.add(Expr.col(k)));
        for (AggregateCall c : a.getAggCallList()) {
            if (c.filterArg >= 0 || c.getArgList().size() > 1 || !c.collation.getFieldCollations().isEmpty()) {
                throw new UnsupportedOperationException("aggregate " + c);
            }
            String name = fresh("a");
            Expr arg = c.getArgList().isEmpty() ? null : in.fields().get(c.getArgList().get(0));
            SqlKind k = c.getAggregation().getKind();
            Agg agg = switch (k) {
                case COUNT -> c.isDistinct() ? Agg.countDistinct(name, arg) : arg == null ? Agg.count(name) : Agg.count(name, arg);
                case SUM, SUM0 -> Agg.sum(name, arg);
                case AVG -> Agg.avg(name, arg);
                case MIN -> Agg.min(name, arg);
                case MAX -> Agg.max(name, arg);
                case STDDEV_SAMP -> Agg.stddev(name, arg);
                // A scalar sub-query's one value, and a value equal across the group.
                case SINGLE_VALUE, ANY_VALUE -> Agg.max(name, arg);
                default -> throw new UnsupportedOperationException("aggregate " + k);
            };
            if (c.isDistinct() && k != SqlKind.COUNT) {
                throw new UnsupportedOperationException("DISTINCT " + k);
            }
            aggs.add(agg);
            fields.add(Expr.col(name));
        }
        return new Rel(new PlanNode.Aggregate(node, keys, aggs), fields, true);
    }

    /** {@code node} with column {@code name} = {@code e} added at the scan of the table that has {@code column}. */
    private PlanNode derive(PlanNode node, String column, String name, Expr e) {
        for (var a : aliased.entrySet()) {
            if (a.getValue().containsKey(column)) {
                PlanNode scan = a.getKey();
                // Computed at the scan, where the column has its own name: an alias is declared after it.
                PlanNode r = replace(node, scan, scan.derive(name, reading(e, a.getValue().get(column))));
                if (r == node) {
                    throw new UnsupportedOperationException("no scan to compute " + name + " at");
                }
                return r;
            }
        }
        String table = catalog.tableOf(column).name();
        boolean[] done = {false};
        PlanNode r = at(node, table, s -> {
            done[0] = true;
            return s.derive(name, e);
        });
        if (!done[0]) {
            throw new UnsupportedOperationException("no scan of " + table + " to compute " + name + " at");
        }
        return r;
    }

    /** {@code e}, an expression over one column, reading column {@code column} instead. */
    private static Expr reading(Expr e, String column) {
        return switch (e) {
            case Expr.Col c -> Expr.col(column);
            case Expr.Year y -> new Expr.Year(reading(y.date(), column));
            case Expr.Substr x -> new Expr.Substr(reading(x.value(), column), x.from(), x.length());
            default -> throw new UnsupportedOperationException("a key computed from a column read under an alias: " + e);
        };
    }

    /** {@code n} with the node {@code from} (by identity) replaced by {@code to}. */
    private PlanNode replace(PlanNode n, PlanNode from, PlanNode to) {
        if (n == from) {
            if (aliased.containsKey(from)) {
                aliased.put(to, aliased.remove(from));
            }
            return to;
        }
        return switch (n) {
            case PlanNode.Filter x -> rebuild(x, replace(x.input(), from, to), x.input(), y -> new PlanNode.Filter(y, x.predicate()));
            case PlanNode.Derive x -> rebuild(x, replace(x.input(), from, to), x.input(), y -> new PlanNode.Derive(y, x.name(), x.expr()));
            case PlanNode.Join x -> {
                PlanNode p = replace(x.probe(), from, to);
                PlanNode b = replace(x.build(), from, to);
                yield p == x.probe() && b == x.build() ? x : new PlanNode.Join(p, b, x.probeKeys(), x.buildKeys(), x.type());
            }
            default -> n;
        };
    }

    private static PlanNode rebuild(PlanNode x, PlanNode in, PlanNode old, java.util.function.UnaryOperator<PlanNode> f) {
        return in == old ? x : f.apply(in);
    }

    /** {@code n} with each aliased scan deriving the aliases the plan reads. */
    private PlanNode withAliases(PlanNode n, Set<String> used) {
        PlanNode out = n;
        for (var a : List.copyOf(aliased.entrySet())) {
            PlanNode scan = a.getKey();
            PlanNode d = scan;
            for (var e : a.getValue().entrySet()) {
                if (used.contains(e.getKey())) {
                    d = d.derive(e.getKey(), Expr.col(e.getValue()));
                }
            }
            if (d != scan) {
                out = replaceAll(out, scan, d);
            }
        }
        return out;
    }

    /** As {@link #replace}, through every kind of node, for the final plan. */
    private static PlanNode replaceAll(PlanNode n, PlanNode from, PlanNode to) {
        if (n == from) {
            return to;
        }
        return switch (n) {
            case PlanNode.Filter x -> new PlanNode.Filter(replaceAll(x.input(), from, to), x.predicate());
            case PlanNode.Derive x -> new PlanNode.Derive(replaceAll(x.input(), from, to), x.name(), x.expr());
            case PlanNode.Join x -> new PlanNode.Join(replaceAll(x.probe(), from, to), replaceAll(x.build(), from, to), x.probeKeys(), x.buildKeys(), x.type());
            case PlanNode.Aggregate x -> new PlanNode.Aggregate(replaceAll(x.input(), from, to), x.groupBy(), x.aggs());
            case PlanNode.Sort x -> new PlanNode.Sort(replaceAll(x.input(), from, to), x.by());
            case PlanNode.Limit x -> new PlanNode.Limit(replaceAll(x.input(), from, to), x.n());
            case PlanNode.Select x -> new PlanNode.Select(replaceAll(x.input(), from, to), x.columns());
            case PlanNode.Project x -> new PlanNode.Project(replaceAll(x.input(), from, to), x.outputs());
            case PlanNode.Window x -> new PlanNode.Window(replaceAll(x.input(), from, to), x.name(), x.func(), x.arg(), x.partitionBy(), x.orderBy(), x.rows());
            case PlanNode.Union x -> new PlanNode.Union(x.inputs().stream().map(i -> replaceAll(i, from, to)).toList());
            default -> n;
        };
    }

    /** Every column name {@code n} reads. */
    private static void referenced(PlanNode n, Set<String> out) {
        switch (n) {
            case PlanNode.Scan s -> {
            }
            case PlanNode.Filter x -> {
                out.addAll(Expr.columns(x.predicate()));
                referenced(x.input(), out);
            }
            case PlanNode.Derive x -> {
                out.addAll(Expr.columns(x.expr()));
                referenced(x.input(), out);
            }
            case PlanNode.Join x -> {
                out.addAll(x.probeKeys());
                out.addAll(x.buildKeys());
                referenced(x.probe(), out);
                referenced(x.build(), out);
            }
            case PlanNode.Aggregate x -> {
                out.addAll(x.groupBy());
                x.aggs().forEach(g -> {
                    if (g.arg() != null) {
                        out.addAll(Expr.columns(g.arg()));
                    }
                });
                referenced(x.input(), out);
            }
            case PlanNode.Sort x -> {
                x.by().forEach(b -> out.add(b.startsWith("-") ? b.substring(1) : b));
                referenced(x.input(), out);
            }
            case PlanNode.Limit x -> referenced(x.input(), out);
            case PlanNode.Select x -> {
                out.addAll(x.columns());
                referenced(x.input(), out);
            }
            case PlanNode.Project x -> {
                x.outputs().forEach(o -> out.addAll(Expr.columns(o.expr())));
                referenced(x.input(), out);
            }
            case PlanNode.Window x -> {
                if (x.arg() != null) {
                    out.addAll(Expr.columns(x.arg()));
                }
                out.addAll(x.partitionBy());
                x.orderBy().forEach(b -> out.add(b.startsWith("-") ? b.substring(1) : b));
                referenced(x.input(), out);
            }
            case PlanNode.Union x -> x.inputs().forEach(i -> referenced(i, out));
        }
    }

    /** {@code n} with {@code f} applied at the first (not aliased) scan of {@code table}. */
    private PlanNode at(PlanNode n, String table, java.util.function.UnaryOperator<PlanNode> f) {
        if (aliased.containsKey(n)) {
            return n;
        }
        return switch (n) {
            case PlanNode.Scan s -> s.table().equals(table) && !aliased.containsKey(s) ? f.apply(s) : s;
            case PlanNode.Filter x -> new PlanNode.Filter(at(x.input(), table, f), x.predicate());
            case PlanNode.Derive x -> new PlanNode.Derive(at(x.input(), table, f), x.name(), x.expr());
            case PlanNode.Join x -> new PlanNode.Join(at(x.probe(), table, f), at(x.build(), table, f), x.probeKeys(), x.buildKeys(), x.type());
            default -> n;
        };
    }

    private Rel join(Join j) {
        Rel semi = distinctJoin(j);
        if (semi != null) {
            return semi;
        }
        Rel l = rel(j.getLeft());
        Rel r = rel(j.getRight());
        JoinInfo info = j.analyzeCondition();
        List<String> lk = keyNames(info.leftKeys, l);
        List<String> rk = keyNames(info.rightKeys, r);
        List<Expr> both = new ArrayList<>(l.fields());
        both.addAll(r.fields());
        RexNode rest = info.getRemaining(rex);
        boolean extra = !rest.isAlwaysTrue();
        JoinRelType type = j.getJoinType();
        if (extra && type != JoinRelType.INNER) {
            throw new UnsupportedOperationException(type + " join with a non-equi condition");
        }
        PlanNode node;
        List<Expr> fields;
        switch (type) {
            case INNER -> {
                if (lk.isEmpty()) {
                    // A cross join: with a scalar (an aggregate without groups) on either side.
                    if (isScalar(r.node())) {
                        node = new PlanNode.Join(l.node(), r.node(), List.of(), List.of(), PlanNode.JoinType.INNER);
                    } else if (isScalar(l.node())) {
                        node = new PlanNode.Join(r.node(), l.node(), List.of(), List.of(), PlanNode.JoinType.INNER);
                    } else {
                        throw new UnsupportedOperationException("a cross join of two row sets");
                    }
                } else if (rk.stream().anyMatch(repeats::contains) && lk.stream().noneMatch(repeats::contains)
                        || leftBuilds(j) && !(lk.stream().anyMatch(repeats::contains) && rk.stream().noneMatch(repeats::contains))) {
                    node = new PlanNode.Join(r.node(), l.node(), rk, lk, PlanNode.JoinType.INNER);
                } else {
                    node = new PlanNode.Join(l.node(), r.node(), lk, rk, PlanNode.JoinType.INNER);
                }
                fields = both;
            }
            case LEFT -> {
                node = new PlanNode.Join(l.node(), r.node(), lk, rk, PlanNode.JoinType.LEFT);
                fields = both;
            }
            case RIGHT -> {
                node = new PlanNode.Join(r.node(), l.node(), rk, lk, PlanNode.JoinType.LEFT);
                fields = both;
            }
            case FULL -> {
                node = new PlanNode.Join(l.node(), r.node(), lk, rk, PlanNode.JoinType.FULL);
                fields = both;
            }
            case SEMI -> {
                node = new PlanNode.Join(l.node(), r.node(), lk, rk, PlanNode.JoinType.SEMI);
                fields = l.fields();
            }
            case ANTI -> {
                node = new PlanNode.Join(l.node(), r.node(), lk, rk, PlanNode.JoinType.ANTI);
                fields = l.fields();
            }
            default -> throw new UnsupportedOperationException(type + " join");
        }
        if (lk.isEmpty() && type != JoinRelType.INNER) {
            throw new UnsupportedOperationException(type + " join without keys");
        }
        boolean result = l.result() && r.result();
        if (extra) {
            Expr condition = expr(rest, both);
            if (node instanceof PlanNode.Join x && x.type() == PlanNode.JoinType.INNER) {
                PlanNode.Join y = averages(x, condition);
                if (y != null) {
                    node = y.filter(averaged);
                    return new Rel(node, fields, result);
                }
            }
            node = node.filter(condition);
        }
        return new Rel(node, fields, result);
    }

    /** The condition {@link #averages} rewrote. */
    private Expr averaged;

    /**
     * An inner join whose build is an aggregate with {@code AVG}s that the join's condition only compares, rewritten
     * so the build sums and counts instead: {@code a < k * avg} becomes {@code a * count < k * sum}, which holds
     * because the count is positive (and where it is 0 the sum is NULL, as the average was). jitSQL runs no
     * {@code AVG} and no division in a join's build. Sets {@link #averaged} to the new condition; null if
     * {@code j} is not such a join.
     */
    private PlanNode.Join averages(PlanNode.Join j, Expr condition) {
        if (!(j.build() instanceof PlanNode.Aggregate a)) {
            return null;
        }
        java.util.Map<String, Agg> avg = new java.util.LinkedHashMap<>();
        a.aggs().stream().filter(g -> g.func() == Agg.Func.AVG).forEach(g -> avg.put(g.name(), g));
        if (avg.isEmpty()) {
            return null;
        }
        java.util.Map<String, String[]> parts = new java.util.HashMap<>();
        avg.keySet().forEach(n -> parts.put(n, new String[] {fresh("s"), fresh("c")}));
        List<Expr> out = new ArrayList<>();
        for (Expr c : conjuncts(condition)) {
            if (java.util.Collections.disjoint(Expr.columns(c), avg.keySet())) {
                out.add(c);
                continue;
            }
            if (!(c instanceof Expr.Cmp cmp)) {
                return null;
            }
            boolean inLeft = !java.util.Collections.disjoint(Expr.columns(cmp.left()), avg.keySet());
            boolean inRight = !java.util.Collections.disjoint(Expr.columns(cmp.right()), avg.keySet());
            if (inLeft == inRight) {
                return null;
            }
            String[] used = new String[1];
            Expr summed = summed(inLeft ? cmp.left() : cmp.right(), parts, used);
            if (summed == null) {
                return null;
            }
            Expr count = Expr.col(parts.get(used[0])[1]);
            out.add(inLeft ? new Expr.Cmp(cmp.op(), summed, new Expr.Arith('*', cmp.right(), count))
                    : new Expr.Cmp(cmp.op(), new Expr.Arith('*', cmp.left(), count), summed));
        }
        List<Agg> aggs = new ArrayList<>();
        for (Agg g : a.aggs()) {
            if (g.func() == Agg.Func.AVG) {
                aggs.add(Agg.sum(parts.get(g.name())[0], g.arg()));
                aggs.add(Agg.count(parts.get(g.name())[1], g.arg()));
            } else {
                aggs.add(g);
            }
        }
        Expr c = out.get(0);
        for (int i = 1; i < out.size(); i++) {
            c = new Expr.And(c, out.get(i));
        }
        averaged = c;
        return new PlanNode.Join(j.probe(), new PlanNode.Aggregate(a.input(), a.groupBy(), aggs), j.probeKeys(), j.buildKeys(), j.type());
    }

    /** {@code e}, a product with one average as a factor, with the average's sum in its place; null otherwise. */
    private static Expr summed(Expr e, java.util.Map<String, String[]> parts, String[] used) {
        if (e instanceof Expr.Col c && parts.containsKey(c.name())) {
            used[0] = c.name();
            return Expr.col(parts.get(c.name())[0]);
        }
        if (e instanceof Expr.Arith x && x.op() == '*') {
            boolean l = !java.util.Collections.disjoint(Expr.columns(x.left()), parts.keySet());
            boolean r = !java.util.Collections.disjoint(Expr.columns(x.right()), parts.keySet());
            if (l && !r) {
                Expr s = summed(x.left(), parts, used);
                return s == null ? null : new Expr.Arith('*', s, x.right());
            }
            if (r && !l) {
                Expr s = summed(x.right(), parts, used);
                return s == null ? null : new Expr.Arith('*', x.left(), s);
            }
        }
        return null;
    }

    private static List<Expr> conjuncts(Expr e) {
        List<Expr> out = new ArrayList<>();
        if (e instanceof Expr.And a) {
            out.addAll(conjuncts(a.left()));
            out.addAll(conjuncts(a.right()));
        } else {
            out.add(e);
        }
        return out;
    }

    /**
     * An inner join with a set of distinct keys ({@code EXISTS} and {@code IN} after decorrelation: an aggregate
     * that only groups, on the join's keys) as a semi join with the aggregate's input, or null if {@code j} is
     * not one. The distinct side's columns are the keys, equal to the other side's.
     */
    private Rel distinctJoin(Join j) {
        if (j.getJoinType() != JoinRelType.INNER) {
            return null;
        }
        JoinInfo info = j.analyzeCondition();
        if (info.leftKeys.isEmpty() || !info.getRemaining(rex).isAlwaysTrue()) {
            return null;
        }
        boolean right = distinct(j.getRight(), info.rightKeys);
        if (!right && !distinct(j.getLeft(), info.leftKeys)) {
            return null;
        }
        RelNode keep = right ? j.getLeft() : j.getRight();
        Aggregate agg = (Aggregate) (right ? j.getRight() : j.getLeft());
        List<Integer> keepKeys = right ? info.leftKeys : info.rightKeys;
        List<Integer> aggKeys = right ? info.rightKeys : info.leftKeys;
        Rel k = rel(keep);
        Rel in = rel(agg.getInput());
        if (in.result()) {
            return null;
        }
        List<String> probe = keyNames(keepKeys, k);
        List<String> build = new ArrayList<>();
        List<Integer> groups = agg.getGroupSet().asList();
        for (int ak : aggKeys) {
            Expr e = in.fields().get(groups.get(ak));
            if (!(e instanceof Expr.Col c)) {
                throw new UnsupportedOperationException("a semi join key computed from columns");
            }
            build.add(c.name());
        }
        // The distinct side's fields are its keys, equal to the kept side's keys.
        List<Expr> distinctFields = new ArrayList<>();
        for (int g = 0; g < groups.size(); g++) {
            int pos = aggKeys.indexOf(g);
            distinctFields.add(k.fields().get(keepKeys.get(pos)));
        }
        List<Expr> fields = new ArrayList<>();
        if (right) {
            fields.addAll(k.fields());
            fields.addAll(distinctFields);
        } else {
            fields.addAll(distinctFields);
            fields.addAll(k.fields());
        }
        PlanNode node = new PlanNode.Join(k.node(), in.node(), probe, build, PlanNode.JoinType.SEMI);
        return new Rel(node, fields, k.result());
    }

    /** True if {@code n} is an aggregate without aggregate calls grouping by exactly the fields {@code keys}. */
    private static boolean distinct(RelNode n, List<Integer> keys) {
        return n instanceof Aggregate a && a.getAggCallList().isEmpty() && a.getGroupType() == Aggregate.Group.SIMPLE
                && a.getGroupCount() == keys.size() && new HashSet<>(keys).size() == keys.size();
    }

    private static boolean isScalar(PlanNode n) {
        return n instanceof PlanNode.Aggregate a && a.groupBy().isEmpty();
    }

    /** True if the left side should be the build: the smaller side, whose key is likelier unique. */
    private static boolean leftBuilds(Join j) {
        RelMetadataQuery mq = j.getCluster().getMetadataQuery();
        Double l = mq.getRowCount(j.getLeft());
        Double r = mq.getRowCount(j.getRight());
        return l != null && r != null && l < r;
    }

    private static List<String> keyNames(List<Integer> keys, Rel side) {
        List<String> out = new ArrayList<>();
        for (int k : keys) {
            if (!(side.fields().get(k) instanceof Expr.Col c)) {
                throw new UnsupportedOperationException("a join key computed from columns");
            }
            out.add(c.name());
        }
        return out;
    }

    private Rel sort(Sort s) {
        Rel in = rel(s.getInput());
        if (s.offset != null) {
            throw new UnsupportedOperationException("OFFSET");
        }
        PlanNode node = in.node();
        List<RelFieldCollation> by = s.getCollation().getFieldCollations();
        if (!by.isEmpty()) {
            List<String> keys = new ArrayList<>();
            for (RelFieldCollation c : by) {
                if (!(in.fields().get(c.getFieldIndex()) instanceof Expr.Col col)) {
                    throw new UnsupportedOperationException("a sort key computed from columns");
                }
                boolean desc = c.getDirection().isDescending();
                keys.add(desc ? "-" + col.name() : col.name());
            }
            node = node.orderBy(keys.toArray(String[]::new));
        }
        if (s.fetch != null) {
            node = node.limit(RexLiteral.intValue(s.fetch));
        }
        return new Rel(node, in.fields(), in.result());
    }

    private Expr expr(RexNode n, List<Expr> fields) {
        return switch (n) {
            case RexInputRef r -> fields.get(r.getIndex());
            case RexLiteral l -> literal(l);
            case RexCall c -> call(c, fields);
            default -> throw new UnsupportedOperationException("expression " + n);
        };
    }

    private static Expr literal(RexLiteral l) {
        if (l.isNull()) {
            throw new UnsupportedOperationException("NULL literal");
        }
        SqlTypeName t = l.getTypeName();
        switch (t.getFamily() == null ? SqlTypeFamily.ANY : t.getFamily()) {
            case NUMERIC -> {
                BigDecimal v = l.getValueAs(BigDecimal.class);
                if (v.scale() <= 0) {
                    return Expr.lit(v.longValueExact());
                }
                return Expr.dec(v.stripTrailingZeros().scale() <= 0 ? v.toBigInteger().toString() : v.stripTrailingZeros().toPlainString());
            }
            case DATE -> {
                return Expr.date(l.getValueAs(DateString.class).toString());
            }
            case CHARACTER -> {
                return Expr.str(l.getValueAs(String.class));
            }
            case BOOLEAN -> {
                // A marker column, such as the one a decorrelated NOT IN projects: 1 for TRUE, 0 for FALSE.
                return Expr.lit(Boolean.TRUE.equals(l.getValueAs(Boolean.class)) ? 1 : 0);
            }
            default -> throw new UnsupportedOperationException("literal of " + t);
        }
    }

    private Expr call(RexCall c, List<Expr> f) {
        List<RexNode> o = c.getOperands();
        return switch (c.getKind()) {
            case EQUALS -> Expr.eq(expr(o.get(0), f), expr(o.get(1), f));
            case NOT_EQUALS -> Expr.ne(expr(o.get(0), f), expr(o.get(1), f));
            case LESS_THAN -> Expr.lt(expr(o.get(0), f), expr(o.get(1), f));
            case LESS_THAN_OR_EQUAL -> Expr.le(expr(o.get(0), f), expr(o.get(1), f));
            case GREATER_THAN -> Expr.gt(expr(o.get(0), f), expr(o.get(1), f));
            case GREATER_THAN_OR_EQUAL -> Expr.ge(expr(o.get(0), f), expr(o.get(1), f));
            case AND -> Expr.and(expr(o.get(0), f), rest(o, f));
            case OR -> Expr.or(expr(o.get(0), f), rest(o, f));
            case NOT -> Expr.not(expr(o.get(0), f));
            case PLUS -> Expr.add(expr(o.get(0), f), expr(o.get(1), f));
            case MINUS -> Expr.sub(expr(o.get(0), f), expr(o.get(1), f));
            case TIMES -> Expr.mul(expr(o.get(0), f), expr(o.get(1), f));
            case DIVIDE -> Expr.div(expr(o.get(0), f), expr(o.get(1), f));
            case MINUS_PREFIX -> Expr.neg(expr(o.get(0), f));
            case PLUS_PREFIX -> expr(o.get(0), f);
            case IS_NULL -> Expr.isNull(expr(o.get(0), f));
            case IS_NOT_NULL -> Expr.isNotNull(expr(o.get(0), f));
            case SEARCH -> expr(RexUtil.expandSearch(rex, null, c), f);
            case LIKE -> {
                if (o.size() != 2 || !(o.get(1) instanceof RexLiteral p)) {
                    throw new UnsupportedOperationException("LIKE with an escape or a computed pattern");
                }
                yield Expr.like(expr(o.get(0), f), p.getValueAs(String.class));
            }
            case CASE -> caseExpr(o, 0, f);
            case CAST -> cast(c, f);
            case EXTRACT -> {
                if (o.get(0) instanceof RexLiteral u && u.getValue() instanceof TimeUnitRange r && r == TimeUnitRange.YEAR) {
                    yield Expr.year(expr(o.get(1), f));
                }
                throw new UnsupportedOperationException("EXTRACT " + o.get(0));
            }
            case COALESCE -> {
                Expr[] more = new Expr[o.size() - 1];
                for (int i = 1; i < o.size(); i++) {
                    more[i - 1] = expr(o.get(i), f);
                }
                yield Expr.coalesce(expr(o.get(0), f), more);
            }
            default -> switch (c.getOperator().getName().toUpperCase(java.util.Locale.ROOT)) {
                case "SUBSTRING" -> {
                    if (o.size() != 3 || !(o.get(1) instanceof RexLiteral from) || !(o.get(2) instanceof RexLiteral len)) {
                        throw new UnsupportedOperationException("SUBSTRING with computed bounds");
                    }
                    yield Expr.substr(expr(o.get(0), f), from.getValueAs(Integer.class), len.getValueAs(Integer.class));
                }
                case "ABS" -> Expr.abs(expr(o.get(0), f));
                case "UPPER" -> Expr.upper(expr(o.get(0), f));
                case "LOWER" -> Expr.lower(expr(o.get(0), f));
                default -> throw new UnsupportedOperationException("function " + c.getOperator().getName());
            };
        };
    }

    private Expr[] rest(List<RexNode> o, List<Expr> f) {
        Expr[] r = new Expr[o.size() - 1];
        for (int i = 1; i < o.size(); i++) {
            r[i - 1] = expr(o.get(i), f);
        }
        return r;
    }

    /** {@code CASE WHEN c0 THEN v0 WHEN c1 THEN v1 ... ELSE e END} as nested {@code when}s. */
    private Expr caseExpr(List<RexNode> o, int i, List<Expr> f) {
        if (i == o.size() - 1) {
            return expr(o.get(i), f);
        }
        return Expr.when(expr(o.get(i), f), expr(o.get(i + 1), f), caseExpr(o, i + 2, f));
    }

    /** A cast jitSQL needs no operator for: of a literal, or one that keeps a value's family. */
    private Expr cast(RexCall c, List<Expr> f) {
        RexNode in = c.getOperands().get(0);
        SqlTypeFamily from = in.getType().getSqlTypeName().getFamily();
        SqlTypeFamily to = c.getType().getSqlTypeName().getFamily();
        if (in instanceof RexLiteral l && to == SqlTypeFamily.DATE && from == SqlTypeFamily.CHARACTER) {
            return Expr.date(l.getValueAs(String.class).trim());
        }
        if (from == to && (to == SqlTypeFamily.CHARACTER || to == SqlTypeFamily.DATE)) {
            return expr(in, f);
        }
        if (from == SqlTypeFamily.NUMERIC && to == SqlTypeFamily.NUMERIC) {
            SqlTypeName target = c.getType().getSqlTypeName();
            int scaleIn = in.getType().getScale() == org.apache.calcite.rel.type.RelDataType.SCALE_NOT_SPECIFIED ? 0 : in.getType().getScale();
            boolean narrows = (target == SqlTypeName.INTEGER || target == SqlTypeName.BIGINT || target == SqlTypeName.SMALLINT
                    || target == SqlTypeName.TINYINT) && scaleIn > 0
                    || target == SqlTypeName.DECIMAL && c.getType().getScale() < scaleIn;
            if (!narrows) {
                return expr(in, f);
            }
        }
        throw new UnsupportedOperationException("CAST " + in.getType() + " to " + c.getType());
    }
}
