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
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * A query result. Row values are {@code String} (string columns), {@code Long} (integers and counts),
 * {@code java.math.BigDecimal} (exact sums and decimals), {@code java.time.LocalDate} (dates) or {@code Double}
 * (averages).
 *
 * <p>A result is held either as rows or as columns. A group-by with many groups returns columns: one primitive
 * array per output column ({@link #values}), with no object per row. {@link #rows()} builds the rows from the
 * columns the first time it is called.
 */
public final class Result {
    /** One column of a result held as columns. */
    public sealed interface Values permits Longs, Doubles, Strings, Boxed {
        /** The value of row {@code i}, as {@link #rows()} gives it. */
        Object get(int i);
    }

    /** How a {@link Longs} column's values become row values. */
    public enum Kind {
        /** {@code Long}. */
        INTEGER,
        /** {@code LocalDate}: the values are days since 1970-01-01. */
        DATE,
        /** {@code BigDecimal}: the values are unscaled at {@link Longs#scale}. */
        DECIMAL
    }

    /** 64-bit values: integers, dates as days, or decimals unscaled at {@code scale}; NULL where {@code nulls[i]}. */
    public record Longs(long[] values, boolean[] nulls, Kind kind, int scale) implements Values {
        @Override
        public Object get(int i) {
            if (nulls != null && nulls[i]) {
                return null;
            }
            long v = values[i];
            return switch (kind) {
                case INTEGER -> v;
                case DATE -> LocalDate.ofEpochDay(v);
                case DECIMAL -> BigDecimal.valueOf(v, scale);
            };
        }
    }

    /** Doubles; NULL where {@code nulls[i]}. */
    public record Doubles(double[] values, boolean[] nulls) implements Values {
        @Override
        public Object get(int i) {
            return nulls != null && nulls[i] ? null : values[i];
        }
    }

    /** Strings as codes into {@code dictionary}; NULL where the code is -1. */
    public record Strings(int[] codes, String[] dictionary) implements Values {
        @Override
        public Object get(int i) {
            int c = codes[i];
            return c < 0 ? null : dictionary[c];
        }
    }

    /** Any values, as rows hold them. */
    public record Boxed(Object[] values) implements Values {
        @Override
        public Object get(int i) {
            return values[i];
        }
    }

    private final List<String> columns;
    private final List<Values> values;
    private final int size;
    private volatile List<Object[]> rows;

    /** A result held as rows. */
    public Result(List<String> columns, List<Object[]> rows) {
        this.columns = List.copyOf(columns);
        this.rows = List.copyOf(rows);
        this.values = null;
        this.size = rows.size();
    }

    private Result(List<String> columns, List<Values> values, int size) {
        this.columns = List.copyOf(columns);
        this.values = List.copyOf(values);
        this.size = size;
        if (values.size() != columns.size()) {
            throw new IllegalArgumentException(values.size() + " columns of values for " + columns.size() + " names");
        }
    }

    /** A result held as columns: {@code values.get(c)} holds column {@code c}'s {@code size} values. */
    public static Result ofColumns(List<String> columns, List<Values> values, int size) {
        return new Result(columns, values, size);
    }

    public List<String> columns() {
        return columns;
    }

    /** The number of rows. */
    public int size() {
        return size;
    }

    /** Whether the result is held as columns, so {@link #values} costs nothing. */
    public boolean columnar() {
        return values != null;
    }

    /** Column {@code c}: the result's own arrays when it is held as columns, otherwise a copy of the rows' values. */
    public Values values(int c) {
        if (values != null) {
            return values.get(c);
        }
        Object[] v = new Object[size];
        for (int i = 0; i < size; i++) {
            v[i] = rows.get(i)[c];
        }
        return new Boxed(v);
    }

    /** The rows, built from the columns on first use when the result is held as columns. */
    public List<Object[]> rows() {
        List<Object[]> r = rows;
        if (r == null) {
            synchronized (this) {
                r = rows;
                if (r == null) {
                    Object[][] out = new Object[size][columns.size()];
                    for (int c = 0; c < columns.size(); c++) {
                        Values v = values.get(c);
                        for (int i = 0; i < size; i++) {
                            out[i][c] = v.get(i);
                        }
                    }
                    rows = r = Collections.unmodifiableList(Arrays.asList(out));
                }
            }
        }
        return r;
    }

    /** The rows {@code order[0..n)} of this result, in that order, held as this result is. */
    Result reorder(int[] order, int n) {
        if (values == null) {
            List<Object[]> rs = rows();
            List<Object[]> out = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                out.add(rs.get(order[i]));
            }
            return new Result(columns, out);
        }
        List<Values> out = new ArrayList<>(values.size());
        for (Values v : values) {
            out.add(switch (v) {
                case Longs l -> new Longs(pick(l.values(), order, n), pick(l.nulls(), order, n), l.kind(), l.scale());
                case Doubles d -> new Doubles(pick(d.values(), order, n), pick(d.nulls(), order, n));
                case Strings s -> new Strings(pick(s.codes(), order, n), s.dictionary());
                case Boxed o -> {
                    Object[] p = new Object[n];
                    for (int i = 0; i < n; i++) {
                        p[i] = o.values()[order[i]];
                    }
                    yield new Boxed(p);
                }
            });
        }
        return new Result(columns, out, n);
    }

    /** Columns {@code idx}, named {@code names}, held as this result is. */
    Result select(List<String> names, int[] idx) {
        if (values == null) {
            List<Object[]> out = new ArrayList<>(size);
            for (Object[] row : rows()) {
                Object[] o = new Object[idx.length];
                for (int i = 0; i < idx.length; i++) {
                    o[i] = row[idx[i]];
                }
                out.add(o);
            }
            return new Result(names, out);
        }
        List<Values> out = new ArrayList<>(idx.length);
        for (int i : idx) {
            out.add(values.get(i));
        }
        return new Result(names, out, size);
    }

    private static long[] pick(long[] a, int[] order, int n) {
        long[] p = new long[n];
        for (int i = 0; i < n; i++) {
            p[i] = a[order[i]];
        }
        return p;
    }

    private static double[] pick(double[] a, int[] order, int n) {
        double[] p = new double[n];
        for (int i = 0; i < n; i++) {
            p[i] = a[order[i]];
        }
        return p;
    }

    private static int[] pick(int[] a, int[] order, int n) {
        int[] p = new int[n];
        for (int i = 0; i < n; i++) {
            p[i] = a[order[i]];
        }
        return p;
    }

    private static boolean[] pick(boolean[] a, int[] order, int n) {
        if (a == null) {
            return null;
        }
        boolean[] p = new boolean[n];
        for (int i = 0; i < n; i++) {
            p[i] = a[order[i]];
        }
        return p;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Result r && columns.equals(r.columns) && size == r.size && rowsEqual(rows(), r.rows());
    }

    private static boolean rowsEqual(List<Object[]> a, List<Object[]> b) {
        for (int i = 0; i < a.size(); i++) {
            if (!Arrays.equals(a.get(i), b.get(i))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        return Objects.hash(columns, size);
    }

    @Override
    public String toString() {
        return "Result[columns=" + columns + ", rows=" + size + (values != null ? ", as columns" : "") + "]";
    }
}
