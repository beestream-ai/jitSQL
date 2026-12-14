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
import ai.beestream.jitsql.expr.Codegen;
import ai.beestream.jitsql.expr.Extreme;
import ai.beestream.jitsql.expr.Inputs;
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

    /**
     * The distinct sum inputs of {@code aggs}, their minima and maxima, and per aggregate its slot in a group:
     * 0 the count, then the sums, then the minima and maxima ({@code 1 + sums.size() + i} for extreme {@code i}).
     */
    record Sums(List<Expr> sums, List<Extreme.Want> extremes, int[] slotOf) {
        boolean extreme(int agg) {
            return slotOf[agg] > sums.size();
        }
    }

    static Sums sums(List<Agg> aggs) {
        List<Expr> sums = new ArrayList<>();
        List<Extreme.Want> extremes = new ArrayList<>();
        int[] slotOf = new int[aggs.size()];
        for (int i = 0; i < aggs.size(); i++) {
            Agg g = aggs.get(i);
            if (g.func() == Agg.Func.COUNT || g.func() == Agg.Func.MIN || g.func() == Agg.Func.MAX) {
                continue;
            }
            if (g.func() != Agg.Func.SUM && g.func() != Agg.Func.AVG) {
                throw new UnsupportedOperationException(g.func() + " (" + g.name() + ") only in an aggregate joined as a build");
            }
            int k = sums.indexOf(g.arg());
            if (k < 0) {
                sums.add(g.arg());
                k = sums.size() - 1;
            }
            slotOf[i] = 1 + k;
        }
        for (int i = 0; i < aggs.size(); i++) {
            Agg g = aggs.get(i);
            if (g.func() == Agg.Func.MIN || g.func() == Agg.Func.MAX) {
                Extreme.Want w = new Extreme.Want(g.arg(), g.func() == Agg.Func.MAX);
                int k = extremes.indexOf(w);
                if (k < 0) {
                    extremes.add(w);
                    k = extremes.size() - 1;
                }
                slotOf[i] = 1 + sums.size() + k;
            }
        }
        return new Sums(sums, extremes, slotOf);
    }

    /** True if the aggregate at the top of {@code plan} (under any filters, sort and limit) has a {@code MIN} or {@code MAX}. */
    static boolean hasExtremes(PlanNode plan) {
        PlanNode n = plan;
        while (n instanceof PlanNode.Limit || n instanceof PlanNode.Sort || n instanceof PlanNode.Filter) {
            n = switch (n) {
                case PlanNode.Limit l -> l.input();
                case PlanNode.Sort s -> s.input();
                case PlanNode.Filter f -> f.input();
                default -> n;
            };
        }
        return n instanceof PlanNode.Aggregate a && a.aggs().stream().anyMatch(g -> g.func() == Agg.Func.MIN || g.func() == Agg.Func.MAX);
    }

    /** The column of extreme {@code x}'s values from its slots ({@code 0}: no value, NULL). */
    static Result.Values extremeColumn(Extreme x, long[] slots) {
        int n = slots.length;
        boolean[] nulls = null;
        for (int i = 0; i < n; i++) {
            if (slots[i] == 0) {
                if (nulls == null) {
                    nulls = new boolean[n];
                }
                nulls[i] = true;
            }
        }
        if (x.kind == Codegen.Kind.CODE) {
            int[] codes = new int[n];
            for (int i = 0; i < n; i++) {
                codes[i] = slots[i] == 0 ? -1 : (int) x.decode(slots[i]);
            }
            return new Result.Strings(codes, x.dict.values());
        }
        long[] v = new long[n];
        for (int i = 0; i < n; i++) {
            v[i] = slots[i] == 0 ? 0 : x.decode(slots[i]);
        }
        Result.Kind kind = x.kind == Codegen.Kind.DATE ? Result.Kind.DATE : x.scale == 0 ? Result.Kind.INTEGER : Result.Kind.DECIMAL;
        return new Result.Longs(v, nulls, kind, x.scale);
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
        sm.extremes().forEach(x -> names.addAll(Expr.columns(x.arg())));
        columns = names.stream().map(table::column).toList();
        AggregateKernel kernel = AggregateKernel.generate(new AggregateKernel.Spec(Inputs.rows(columns), predicate, keys, sums, sm.extremes()), localMemory);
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
        int w = kernel.width;
        int[] groups = new int[kernel.groups];
        int n = 0;
        for (int g = 0; g < kernel.groups; g++) {
            if (totals[g * w].signum() != 0 || groupBy.isEmpty()) {
                groups[n++] = g;
            }
        }
        List<Result.Values> values = new ArrayList<>();
        long[][] raw = new long[groupBy.size()][n];
        for (int i = 0; i < n && !groupBy.isEmpty(); i++) {
            long[] keys = kernel.keyValues(groups[i]);
            for (int k = 0; k < keys.length; k++) {
                raw[k][i] = keys[k];
            }
        }
        for (int k = 0; k < groupBy.size(); k++) {
            values.add(column(kernel.spec.keys().get(k), raw[k]));
        }
        for (int a = 0; a < aggs.size(); a++) {
            Agg agg = aggs.get(a);
            int slot = slotOf[a];
            if (slot >= kernel.sumWidth) {
                long[] e = new long[n];
                for (int i = 0; i < n; i++) {
                    e[i] = totals[groups[i] * w + slot].longValueExact();
                }
                values.add(extremeColumn(kernel.extremes.get(slot - kernel.sumWidth), e));
                continue;
            }
            BigInteger[] count = new BigInteger[n];
            BigInteger[] sum = new BigInteger[n];
            for (int i = 0; i < n; i++) {
                count[i] = totals[groups[i] * w];
                sum[i] = totals[groups[i] * w + slot];
            }
            values.add(aggColumn(agg.func(), count, sum, agg.func() == Agg.Func.COUNT ? 0 : kernel.sumScales[slot - 1]));
        }
        return sortAndLimit(Result.ofColumns(outputColumns(), values, n), sortBy, limit);
    }

    /** The result column of device values {@code raw} of column {@code c}, as {@link #value} gives each one. */
    static Result.Values column(Column c, long[] raw) {
        int n = raw.length;
        boolean[] nulls = null;
        for (int i = 0; i < n; i++) {
            if (c.isNull(raw[i])) {
                if (nulls == null) {
                    nulls = new boolean[n];
                }
                nulls[i] = true;
            }
        }
        return switch (c.type().kind()) {
            case STRING -> {
                int[] codes = new int[n];
                for (int i = 0; i < n; i++) {
                    codes[i] = nulls != null && nulls[i] ? -1 : (int) raw[i];
                }
                yield new Result.Strings(codes, c.dictionary().values());
            }
            case DATE -> new Result.Longs(raw, nulls, Result.Kind.DATE, 0);
            case DECIMAL -> c.type().scale() == 0 ? new Result.Longs(raw, nulls, Result.Kind.INTEGER, 0)
                    : new Result.Longs(raw, nulls, Result.Kind.DECIMAL, c.type().scale());
            case INTEGER -> new Result.Longs(raw, nulls, Result.Kind.INTEGER, 0);
        };
    }

    /**
     * An aggregate's result column from each group's row count and exact sum (unscaled at {@code scale}): COUNT
     * as integers, SUM as decimals (NULL for a group with no rows), AVG as doubles rounded as {@link Result} rows
     * have them. Sums beyond 64 bits are kept as {@code BigDecimal}s.
     */
    static Result.Values aggColumn(Agg.Func f, BigInteger[] count, BigInteger[] sum, int scale) {
        int n = count.length;
        boolean[] nulls = null;
        if (f != Agg.Func.COUNT) {
            for (int i = 0; i < n; i++) {
                if (count[i].signum() == 0) {
                    if (nulls == null) {
                        nulls = new boolean[n];
                    }
                    nulls[i] = true;
                }
            }
        }
        switch (f) {
            case COUNT -> {
                long[] v = new long[n];
                for (int i = 0; i < n; i++) {
                    v[i] = count[i].longValueExact();
                }
                return new Result.Longs(v, null, Result.Kind.INTEGER, 0);
            }
            case SUM -> {
                long[] v = new long[n];
                for (int i = 0; i < n; i++) {
                    if (sum[i].bitLength() > 63) {
                        Object[] b = new Object[n];
                        for (int j = 0; j < n; j++) {
                            b[j] = nulls != null && nulls[j] ? null : new BigDecimal(sum[j], scale);
                        }
                        return new Result.Boxed(b);
                    }
                    v[i] = sum[i].longValue();
                }
                return new Result.Longs(v, nulls, Result.Kind.DECIMAL, scale);
            }
            default -> {
                double[] v = new double[n];
                for (int i = 0; i < n; i++) {
                    if (nulls == null || !nulls[i]) {
                        v[i] = new BigDecimal(sum[i], scale).divide(new BigDecimal(count[i]), MathContext.DECIMAL64).doubleValue();
                    }
                }
                return new Result.Doubles(v, nulls);
            }
        }
    }

    /** As {@link #aggColumn(Agg.Func, BigInteger[], BigInteger[], int)}, for counts and sums that fit 64 bits. */
    static Result.Values aggColumn(Agg.Func f, long[] count, long[] sum, int scale) {
        int n = count.length;
        switch (f) {
            case COUNT -> {
                return new Result.Longs(count, null, Result.Kind.INTEGER, 0);
            }
            case SUM -> {
                boolean[] nulls = null;
                for (int i = 0; i < n; i++) {
                    if (count[i] == 0) {
                        if (nulls == null) {
                            nulls = new boolean[n];
                        }
                        nulls[i] = true;
                    }
                }
                return new Result.Longs(sum, nulls, Result.Kind.DECIMAL, scale);
            }
            default -> {
                double[] v = new double[n];
                boolean[] nulls = null;
                for (int i = 0; i < n; i++) {
                    if (count[i] == 0) {
                        if (nulls == null) {
                            nulls = new boolean[n];
                        }
                        nulls[i] = true;
                    } else {
                        v[i] = BigDecimal.valueOf(sum[i], scale).divide(BigDecimal.valueOf(count[i]), MathContext.DECIMAL64).doubleValue();
                    }
                }
                return new Result.Doubles(v, nulls);
            }
        }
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

    /**
     * {@code r} sorted by {@code sortBy} and cut to {@code limit} rows (-1: all), held as {@code r} is: a result held
     * as columns is sorted by an index over its arrays, with no row objects.
     */
    static Result sortAndLimit(Result r, List<String> sortBy, int limit) {
        if (!r.columnar()) {
            return new Result(r.columns(), sortAndLimit(new ArrayList<>(r.rows()), r.columns(), sortBy, limit));
        }
        int n = r.size();
        if (sortBy.isEmpty() && (limit < 0 || n <= limit)) {
            return r;
        }
        int[] order = new int[n];
        for (int i = 0; i < n; i++) {
            order[i] = i;
        }
        if (!sortBy.isEmpty()) {
            IntOrder cmp = null;
            for (String s : sortBy) {
                int idx = r.columns().indexOf(sortColumn(s));
                if (idx < 0) {
                    throw new IllegalArgumentException("sort column " + s + " is not an output column");
                }
                IntOrder c = order(r.values(idx), s.startsWith("-"), s.endsWith(NULLS_FIRST));
                IntOrder prev = cmp;
                cmp = prev == null ? c : (x, y) -> {
                    int d = prev.compare(x, y);
                    return d != 0 ? d : c.compare(x, y);
                };
            }
            sort(order, cmp);
        }
        return r.reorder(order, limit >= 0 ? Math.min(limit, n) : n);
    }

    /** An order of row indexes. */
    @FunctionalInterface
    interface IntOrder {
        int compare(int a, int b);
    }

    /** The order of rows by one column: NULLs last unless {@code nullsFirst}, as {@link #comparator} orders them. */
    private static IntOrder order(Result.Values v, boolean desc, boolean nullsFirst) {
        IntOrder values;
        java.util.function.IntPredicate isNull;
        switch (v) {
            case Result.Longs l -> {
                long[] a = l.values();
                boolean[] nl = l.nulls();
                values = (x, y) -> Long.compare(a[x], a[y]);
                isNull = nl == null ? i -> false : i -> nl[i];
            }
            case Result.Doubles d -> {
                double[] a = d.values();
                boolean[] nl = d.nulls();
                values = (x, y) -> Double.compare(a[x], a[y]);
                isNull = nl == null ? i -> false : i -> nl[i];
            }
            case Result.Strings s -> {
                // Each code's rank in string order, so rows compare as their strings do.
                String[] dict = s.dictionary();
                Integer[] byValue = new Integer[dict.length];
                for (int i = 0; i < dict.length; i++) {
                    byValue[i] = i;
                }
                java.util.Arrays.sort(byValue, Comparator.comparing(i -> dict[i]));
                int[] rank = new int[dict.length];
                for (int i = 0; i < dict.length; i++) {
                    rank[byValue[i]] = i;
                }
                int[] codes = s.codes();
                values = (x, y) -> Integer.compare(rank[codes[x]], rank[codes[y]]);
                isNull = i -> codes[i] < 0;
            }
            case Result.Boxed b -> {
                Object[] a = b.values();
                values = (x, y) -> asComparable(a[x]).compareTo(a[y]);
                isNull = i -> a[i] == null;
            }
        }
        IntOrder natural = desc ? (x, y) -> values.compare(y, x) : values;
        return (x, y) -> {
            boolean nx = isNull.test(x);
            boolean ny = isNull.test(y);
            if (nx || ny) {
                return nx == ny ? 0 : (nx == nullsFirst ? -1 : 1);
            }
            return natural.compare(x, y);
        };
    }

    /** Sorts {@code a} by {@code cmp}, stably (a merge sort). */
    private static void sort(int[] a, IntOrder cmp) {
        int[] tmp = new int[a.length];
        for (int width = 1; width < a.length; width *= 2) {
            for (int lo = 0; lo < a.length - width; lo += 2 * width) {
                int mid = lo + width;
                int hi = Math.min(lo + 2 * width, a.length);
                if (cmp.compare(a[mid - 1], a[mid]) <= 0) {
                    continue;
                }
                int i = lo;
                int j = mid;
                int k = lo;
                while (i < mid && j < hi) {
                    tmp[k++] = cmp.compare(a[j], a[i]) < 0 ? a[j++] : a[i++];
                }
                while (i < mid) {
                    tmp[k++] = a[i++];
                }
                while (j < hi) {
                    tmp[k++] = a[j++];
                }
                System.arraycopy(tmp, lo, a, lo, hi - lo);
            }
        }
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
    /** Adds the reduced chunks to {@code totals}; a minimum or maximum's slots keep their largest value instead. */
    static void addChunks(BigInteger[] totals, uk.ac.manchester.tornado.api.types.arrays.LongArray out, int chunks, AggregateKernel k) {
        long[] o = out.getSegment().toArray(java.lang.foreign.ValueLayout.JAVA_LONG);
        for (int s = 0; s < totals.length; s++) {
            BigInteger acc = totals[s];
            if (s % k.width >= k.sumWidth) {
                for (int c = 0; c < chunks; c++) {
                    acc = acc.max(BigInteger.valueOf(o[s * chunks + c]));
                }
            } else {
                for (int c = 0; c < chunks; c++) {
                    acc = acc.add(BigInteger.valueOf(o[s * chunks + c]));
                }
            }
            totals[s] = acc;
        }
    }
}
