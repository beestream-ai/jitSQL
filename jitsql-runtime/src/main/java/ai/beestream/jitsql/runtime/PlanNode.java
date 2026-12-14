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

import java.util.List;

import ai.beestream.jitsql.expr.Expr;

/**
 * A logical query plan: a tree of relational operators. Build one fluently:
 *
 * <pre>
 * PlanNode q6 = PlanNode.scan("lineitem")
 *         .filter(and(ge(col("l_shipdate"), date("1994-01-01")), ...))
 *         .aggregate(List.of(), Agg.sum("revenue", mul(col("l_extendedprice"), col("l_discount"))));
 * </pre>
 */
public sealed interface PlanNode {
    record Scan(String table) implements PlanNode {
    }

    record Filter(PlanNode input, Expr predicate) implements PlanNode {
    }

    /** Groups by the named columns (none: one group) and computes the aggregates, in this column order: keys, then aggregates. */
    record Aggregate(PlanNode input, List<String> groupBy, List<Agg> aggs) implements PlanNode {
        public Aggregate {
            groupBy = List.copyOf(groupBy);
            aggs = List.copyOf(aggs);
        }
    }

    /** Sorts by output columns, ascending unless named with a leading {@code -}. */
    record Sort(PlanNode input, List<String> by) implements PlanNode {
        public Sort {
            by = List.copyOf(by);
        }
    }

    /**
     * An inner equi-join on one integer key. The build side's key must be unique (a primary key): the build
     * stores its rows in an array indexed by the key.
     *
     * <p>A join on several keys (a composite key, such as {@code (l_partkey, l_suppkey) = (ps_partkey, ps_suppkey)})
     * builds a hash table of the build table's row ids instead; its build side is a scan with filters.
     *
     * <p>A join whose probe side is an aggregate (usually after {@code ORDER BY ... LIMIT}) runs on the host
     * over the result's rows: it looks up only the keys the result has, which is how wide columns such as
     * names and comments join a top-N without travelling through the GPU. Its build side is scans and joins,
     * without filters, and result rows keep their order.
     */
    record Join(PlanNode probe, PlanNode build, List<String> probeKeys, List<String> buildKeys, JoinType type) implements PlanNode {
        public Join {
            probeKeys = List.copyOf(probeKeys);
            buildKeys = List.copyOf(buildKeys);
            // Without keys, a cross join: of a scalar (an aggregate without groups), or on the host of two results.
            if (probeKeys.size() != buildKeys.size()) {
                throw new IllegalArgumentException("join on " + probeKeys + " = " + buildKeys);
            }
        }

        public Join(PlanNode probe, PlanNode build, String probeKey, String buildKey, JoinType type) {
            this(probe, build, List.of(probeKey), List.of(buildKey), type);
        }

        public Join(PlanNode probe, PlanNode build, String probeKey, String buildKey) {
            this(probe, build, probeKey, buildKey, JoinType.INNER);
        }

        /** The probe key of a join on one key. */
        public String probeKey() {
            if (probeKeys.size() != 1) {
                throw new UnsupportedOperationException("a join on " + probeKeys.size() + " keys here");
            }
            return probeKeys.get(0);
        }

        /** The build key of a join on one key. */
        public String buildKey() {
            if (buildKeys.size() != 1) {
                throw new UnsupportedOperationException("a join on " + buildKeys.size() + " keys here");
            }
            return buildKeys.get(0);
        }
    }

    /**
     * How a {@link Join} matches. {@code INNER} brings in the build side's columns and needs a unique build key;
     * {@code SEMI} keeps the probe rows that have a match ({@code EXISTS}), {@code ANTI} those that have none
     * ({@code NOT EXISTS}). Semi and anti joins bring in no columns, and their build keys may repeat.
     */
    enum JoinType {
        INNER, SEMI, ANTI, LEFT,
        /** Both sides' rows, matched where they can be, with NULLs for the other side's columns where not: on the host only. */
        FULL
    }

    /**
     * A window function, run on the host over a result: column {@code name} is {@code func} of {@code arg} over
     * the rows that share the {@code partitionBy} values. {@code func} is {@code rank}, {@code dense_rank},
     * {@code row_number}, or an aggregate ({@code sum}, {@code avg}, {@code min}, {@code max}, {@code count}).
     * With {@code orderBy} (sort keys as {@link Sort}'s) an aggregate runs from the partition's first row to the
     * current row and, unless {@code rows}, its peers (SQL's default frame); without, it covers the partition.
     */
    record Window(PlanNode input, String name, String func, Expr arg, List<String> partitionBy, List<String> orderBy, boolean rows) implements PlanNode {
        public Window {
            partitionBy = List.copyOf(partitionBy);
            orderBy = List.copyOf(orderBy);
        }
    }

    /**
     * A column computed from one column of the scanned table, row by row, such as {@code year(o_orderdate)}: it
     * can be grouped by, filtered on and joined in like a column of the table.
     */
    record Derive(PlanNode input, String name, Expr expr) implements PlanNode {
    }

    /**
     * {@code UNION ALL}: the rows of every input, in turn, run on the host. The inputs' columns match by
     * position; the result takes the first input's names.
     */
    record Union(List<PlanNode> inputs) implements PlanNode {
        public Union {
            inputs = List.copyOf(inputs);
            if (inputs.size() < 2) {
                throw new IllegalArgumentException("a union of " + inputs.size() + " inputs");
            }
        }
    }

    static PlanNode unionAll(PlanNode... inputs) {
        return new Union(List.of(inputs));
    }

    /** The first {@code n} rows of the input. */
    record Limit(PlanNode input, int n) implements PlanNode {
    }

    /** The input's columns in this order (a subset, by name). */
    record Select(PlanNode input, List<String> columns) implements PlanNode {
        public Select {
            columns = List.copyOf(columns);
        }
    }

    /** The named expressions over the input's result columns, computed on the host: {@code SUM(a) / SUM(b)}, say. */
    record Project(PlanNode input, List<Out> outputs) implements PlanNode {
        public Project {
            outputs = List.copyOf(outputs);
        }
    }

    /** One output of a {@link Project}. */
    record Out(String name, Expr expr) {
    }

    static Out as(String name, Expr expr) {
        return new Out(name, expr);
    }

    static PlanNode scan(String table) {
        return new Scan(table);
    }

    default PlanNode filter(Expr predicate) {
        return new Filter(this, predicate);
    }

    default PlanNode aggregate(List<String> groupBy, Agg... aggs) {
        return new Aggregate(this, groupBy, List.of(aggs));
    }

    default PlanNode orderBy(String... by) {
        return new Sort(this, List.of(by));
    }

    /** Joins this (the probe side) with {@code build} where {@code probeKey = buildKey}; {@code buildKey} must be unique. */
    default PlanNode join(PlanNode build, String probeKey, String buildKey) {
        return new Join(this, build, probeKey, buildKey);
    }

    /**
     * Joins every row with the one row of {@code scalar}, an aggregate without groups: a scalar subquery, such as
     * an average its sum and count bring in. It is computed on the device before the rows that use it.
     */
    default PlanNode crossJoin(PlanNode scalar) {
        if (!ResultOps.producesResult(this) && !(scalar instanceof Aggregate a && a.groupBy().isEmpty())) {
            throw new IllegalArgumentException("a cross join of a scan needs an aggregate without groups as its other side");
        }
        return new Join(this, scalar, List.of(), List.of(), JoinType.INNER);
    }

    /** Joins on several keys: {@code probeKeys} equal {@code buildKeys}, pairwise; the build rows' key tuples must be unique. */
    default PlanNode join(PlanNode build, List<String> probeKeys, List<String> buildKeys) {
        return new Join(this, build, probeKeys, buildKeys, JoinType.INNER);
    }

    /**
     * Keeps every row of this side, with {@code build}'s columns where it has a row with the key and 0 where it
     * has none: a left join with an aggregate grouped by its key (a count is 0 where there are no rows).
     */
    default PlanNode leftJoin(PlanNode build, String probeKey, String buildKey) {
        return new Join(this, build, probeKey, buildKey, JoinType.LEFT);
    }

    /** Keeps this side's rows that have a row in {@code build} with {@code buildKey = probeKey} ({@code EXISTS}); {@code buildKey} may repeat. */
    default PlanNode semiJoin(PlanNode build, String probeKey, String buildKey) {
        return new Join(this, build, probeKey, buildKey, JoinType.SEMI);
    }

    /** Keeps this side's rows that have no row in {@code build} with {@code buildKey = probeKey} ({@code NOT EXISTS}). */
    default PlanNode antiJoin(PlanNode build, String probeKey, String buildKey) {
        return new Join(this, build, probeKey, buildKey, JoinType.ANTI);
    }

    /** Adds column {@code name}, computed from one column of this scan by {@code expr} (such as {@code year(...)}). */
    default PlanNode derive(String name, Expr expr) {
        return new Derive(this, name, expr);
    }

    /** Adds window function {@code name} = {@code func(arg) OVER (PARTITION BY partitionBy ORDER BY orderBy)}. */
    default PlanNode window(String name, String func, Expr arg, List<String> partitionBy, List<String> orderBy) {
        return new Window(this, name, func, arg, partitionBy, orderBy, false);
    }

    /** As {@link #window}, with the frame {@code ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW}. */
    default PlanNode windowRows(String name, String func, Expr arg, List<String> partitionBy, List<String> orderBy) {
        return new Window(this, name, func, arg, partitionBy, orderBy, true);
    }

    /** A full outer join on the host of two results, on several keys. */
    default PlanNode fullJoin(PlanNode build, List<String> probeKeys, List<String> buildKeys) {
        return new Join(this, build, probeKeys, buildKeys, JoinType.FULL);
    }

    /** A semi join on several keys. */
    default PlanNode semiJoin(PlanNode build, List<String> probeKeys, List<String> buildKeys) {
        return new Join(this, build, probeKeys, buildKeys, JoinType.SEMI);
    }

    /** An anti join on several keys. */
    default PlanNode antiJoin(PlanNode build, List<String> probeKeys, List<String> buildKeys) {
        return new Join(this, build, probeKeys, buildKeys, JoinType.ANTI);
    }

    /** A left join on the host of two results, on several keys. */
    default PlanNode leftJoin(PlanNode build, List<String> probeKeys, List<String> buildKeys) {
        return new Join(this, build, probeKeys, buildKeys, JoinType.LEFT);
    }

    default PlanNode limit(int n) {
        return new Limit(this, n);
    }

    default PlanNode project(Out... outputs) {
        return new Project(this, List.of(outputs));
    }

    default PlanNode select(String... columns) {
        return new Select(this, List.of(columns));
    }
}
