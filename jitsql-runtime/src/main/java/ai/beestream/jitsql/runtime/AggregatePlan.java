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
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.expr.AggregateKernel;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.Table;

/**
 * A plan of the shape {@code [Sort] Aggregate [Filter...] Scan}, lowered to one fused aggregate kernel over the
 * scanned table's columns, plus what the host does with the kernel's exact slot totals.
 */
final class AggregatePlan {
    final Table table;
    final List<Column> columns;
    final AggregateKernel kernel;
    final List<Agg> aggs;
    final List<String> groupBy;
    final List<String> sortBy;
    /** Per aggregate: the slot within its group holding its sum (0: the count). */
    private final int[] slotOf;

    /** Rows kept after sorting, or -1 for all. */
    int limit = -1;

    AggregatePlan(Table table, List<Column> columns, AggregateKernel kernel, List<Agg> aggs, List<String> groupBy, List<String> sortBy,
            int[] slotOf) {
        this.table = table;
        this.columns = columns;
        this.kernel = kernel;
        this.aggs = aggs;
        this.groupBy = groupBy;
        this.sortBy = sortBy;
        this.slotOf = slotOf;
    }

    /** The distinct sum inputs of {@code aggs}, and per aggregate its slot in a group (0: the count). */
    record Sums(List<Expr> sums, int[] slotOf) {
    }

    static Sums sums(List<Agg> aggs) {
        List<Expr> sums = new ArrayList<>();
        int[] slotOf = new int[aggs.size()];
        for (int i = 0; i < aggs.size(); i++) {
            Agg g = aggs.get(i);
            if (g.func() == Agg.Func.COUNT) {
                slotOf[i] = 0;
                continue;
            }
            if (g.func() != Agg.Func.SUM && g.func() != Agg.Func.AVG) {
                throw new UnsupportedOperationException("MIXED (" + g.name() + ") only in an aggregate joined as a build");
            }
            int k = sums.indexOf(g.arg());
            if (k < 0) {
                sums.add(g.arg());
                k = sums.size() - 1;
            }
            slotOf[i] = 1 + k;
        }
        return new Sums(sums, slotOf);
    }

    static AggregatePlan of(PlanNode plan, Engine engine, long localMemory) {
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
        if (!(n instanceof PlanNode.Aggregate a)) {
            throw new UnsupportedOperationException("supported plans are [Sort] Aggregate [Filter...] Scan for now, not " + n.getClass().getSimpleName());
        }
        n = a.input();
        Expr predicate = null;
        while (n instanceof PlanNode.Filter f) {
            predicate = predicate == null ? f.predicate() : Expr.and(f.predicate(), predicate);
            n = f.input();
        }
        if (!(n instanceof PlanNode.Scan scan)) {
            throw new UnsupportedOperationException("supported plans are [Sort] Aggregate [Filter...] Scan for now; found " + n.getClass().getSimpleName());
        }
        Table table = engine.table(scan.table());

        Sums sm = sums(a.aggs());
        List<Expr> sums = sm.sums();
        int[] slotOf = sm.slotOf();
        Set<String> names = new LinkedHashSet<>(a.groupBy());
        if (predicate != null) {
            names.addAll(Expr.columns(predicate));
        }
        sums.forEach(e -> names.addAll(Expr.columns(e)));
        List<Column> columns = names.stream().map(table::column).toList();
        List<Column> keys = a.groupBy().stream().map(table::column).toList();
        AggregateKernel kernel = AggregateKernel.generate(new AggregateKernel.Spec(columns, predicate, keys, sums), localMemory);
        AggregatePlan ap = new AggregatePlan(table, columns, kernel, a.aggs(), a.groupBy(), sortBy, slotOf);
        ap.limit = limit;
        return ap;
    }

    List<String> outputColumns() {
        List<String> out = new ArrayList<>(groupBy);
        aggs.forEach(g -> out.add(g.name()));
        return out;
    }

    /** The result rows from the exact per-slot totals ({@code kernel.slots} of them). */
    Result finish(BigInteger[] totals) {
        List<Object[]> rows = new ArrayList<>();
        int w = kernel.width;
        for (int g = 0; g < kernel.groups; g++) {
            BigInteger count = totals[g * w];
            if (count.signum() == 0 && !groupBy.isEmpty()) {
                continue;
            }
            Object[] row = new Object[groupBy.size() + aggs.size()];
            long[] keys = kernel.keyValues(g);
            for (int k = 0; k < keys.length; k++) {
                Column c = kernel.spec.keys().get(k);
                row[k] = value(c, keys[k]);
            }
            for (int i = 0; i < aggs.size(); i++) {
                Agg agg = aggs.get(i);
                int slot = slotOf[i];
                Object v;
                if (agg.func() == Agg.Func.COUNT) {
                    v = count.longValueExact();
                } else if (count.signum() == 0) {
                    v = null;
                } else {
                    BigDecimal sum = new BigDecimal(totals[g * w + slot], kernel.sumScales[slot - 1]);
                    v = agg.func() == Agg.Func.SUM ? sum : sum.divide(new BigDecimal(count), MathContext.DECIMAL64).doubleValue();
                }
                row[groupBy.size() + i] = v;
            }
            rows.add(row);
        }
        List<String> cols = outputColumns();
        return new Result(cols, sortAndLimit(rows, cols, sortBy, limit));
    }

    /** The SQL value of a device value of column {@code c}. */
    static Object value(Column c, long v) {
        if (c.isNull(v)) {
            return null;
        }
        return switch (c.type().kind()) {
            case STRING -> c.dictionary().value((int) v);
            case DATE -> java.time.LocalDate.ofEpochDay(v);
            case DECIMAL -> c.type().scale() == 0 ? (Object) v : BigDecimal.valueOf(v, c.type().scale());
            case INTEGER -> v;
        };
    }

    /** The suffix of a sort key that puts NULLs first: {@code "name nulls first"}. */
    static final String NULLS_FIRST = " nulls first";

    /** The column a sort key ({@code name}, {@code -name}, either with {@link #NULLS_FIRST}) orders by. */
    static String sortColumn(String key) {
        String s = key.startsWith("-") ? key.substring(1) : key;
        return s.endsWith(NULLS_FIRST) ? s.substring(0, s.length() - NULLS_FIRST.length()) : s;
    }

    static List<Object[]> sortAndLimit(List<Object[]> rows, List<String> cols, List<String> sortBy, int limit) {
        if (!sortBy.isEmpty()) {
            rows.sort(comparator(cols, sortBy));
        }
        return limit >= 0 && rows.size() > limit ? new ArrayList<>(rows.subList(0, limit)) : rows;
    }

    /** The order of rows with columns {@code cols} by sort keys {@code sortBy}. */
    static Comparator<Object[]> comparator(List<String> cols, List<String> sortBy) {
        {
            Comparator<Object[]> cmp = null;
            for (String s : sortBy) {
                boolean desc = s.startsWith("-");
                boolean nullsFirst = s.endsWith(NULLS_FIRST);
                int idx = cols.indexOf(sortColumn(s));
                if (idx < 0) {
                    throw new IllegalArgumentException("sort column " + s + " is not an output column");
                }
                // NULLs sort last either way unless asked, as DuckDB orders them by default.
                Comparator<Object> natural = desc ? Comparator.<Object, Comparable<Object>>comparing(AggregatePlan::asComparable).reversed()
                        : Comparator.comparing(AggregatePlan::asComparable);
                Comparator<Object> values = nullsFirst ? Comparator.nullsFirst(natural) : Comparator.nullsLast(natural);
                Comparator<Object[]> c = Comparator.comparing(r -> r[idx], values);
                cmp = cmp == null ? c : cmp.thenComparing(c);
            }
            return cmp;
        }
    }

    @SuppressWarnings("unchecked")
    private static Comparable<Object> asComparable(Object o) {
        return (Comparable<Object>) o;
    }

    /** Adds {@code out[slot * chunks + c]} over the chunks into {@code totals}. */
    static void addChunks(BigInteger[] totals, uk.ac.manchester.tornado.api.types.arrays.LongArray out, int chunks) {
        long[] o = out.getSegment().toArray(java.lang.foreign.ValueLayout.JAVA_LONG);
        for (int s = 0; s < totals.length; s++) {
            BigInteger acc = totals[s];
            for (int c = 0; c < chunks; c++) {
                acc = acc.add(BigInteger.valueOf(o[s * chunks + c]));
            }
            totals[s] = acc;
        }
    }
}
