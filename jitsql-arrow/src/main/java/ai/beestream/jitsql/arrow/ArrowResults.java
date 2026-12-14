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
package ai.beestream.jitsql.arrow;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import ai.beestream.jitsql.runtime.Result;

/**
 * A jitSQL {@link Result} as Apache Arrow vectors, for a host engine or client that takes columnar batches. Each
 * column's Arrow type follows its values: integers and counts are {@code BIGINT}, exact sums {@code DECIMAL(38, s)}
 * at the largest scale in the column, averages and other doubles {@code FLOAT8}, dates {@code DATE (day)} and
 * strings {@code UTF8}. A column of integers and exact sums is a decimal; one that mixes doubles with other numbers
 * is {@code FLOAT8}. NULLs are Arrow nulls; a column of only NULLs is {@code UTF8}.
 *
 * <p>A result held as columns ({@link Result#columnar()}), as a group-by with many groups returns, is copied from
 * its arrays with no object per value: its integers, counts and dates as above, its exact values as
 * {@code DECIMAL(38, s)} at the column's own scale, and its strings from their dictionary.
 *
 * <pre>
 * try (BufferAllocator a = new RootAllocator(); VectorSchemaRoot root = ArrowResults.toArrow(query.execute(), a)) {
 *     ...
 * }
 * </pre>
 */
public final class ArrowResults {
    private ArrowResults() {
    }

    /** {@code r} as a batch of vectors allocated from {@code allocator}; the caller closes it. */
    public static VectorSchemaRoot toArrow(Result r, BufferAllocator allocator) {
        int n = r.size();
        List<FieldVector> vectors = new ArrayList<>();
        try {
            for (int c = 0; c < r.columns().size(); c++) {
                FieldVector v = r.columnar() ? fromValues(r.columns().get(c), r.values(c), n, allocator) : null;
                vectors.add(v != null ? v : column(r, c, n, allocator));
            }
        } catch (RuntimeException e) {
            vectors.forEach(FieldVector::close);
            throw e;
        }
        VectorSchemaRoot root = new VectorSchemaRoot(vectors);
        root.setRowCount(n);
        return root;
    }

    private enum Kind { INTEGER, DECIMAL, DOUBLE, DATE, STRING }

    /**
     * A column of a result held as columns, copied straight from its arrays, with no value boxed; null for a
     * column of boxed values, which goes through the rows.
     */
    private static FieldVector fromValues(String name, Result.Values values, int n, BufferAllocator allocator) {
        switch (values) {
            case Result.Longs l -> {
                long[] a = l.values();
                boolean[] nulls = l.nulls();
                switch (l.kind()) {
                    case INTEGER -> {
                        BigIntVector v = new BigIntVector(name, allocator);
                        v.allocateNew(n);
                        for (int i = 0; i < n; i++) {
                            if (nulls != null && nulls[i]) {
                                v.setNull(i);
                            } else {
                                v.set(i, a[i]);
                            }
                        }
                        v.setValueCount(n);
                        return v;
                    }
                    case DATE -> {
                        DateDayVector v = new DateDayVector(name, FieldType.nullable(new ArrowType.Date(DateUnit.DAY)), allocator);
                        v.allocateNew(n);
                        for (int i = 0; i < n; i++) {
                            if (nulls != null && nulls[i]) {
                                v.setNull(i);
                            } else {
                                v.set(i, Math.toIntExact(a[i]));
                            }
                        }
                        v.setValueCount(n);
                        return v;
                    }
                    default -> {
                        // The unscaled value at the column's scale, as the vector stores it.
                        DecimalVector v = new DecimalVector(Field.nullable(name, new ArrowType.Decimal(38, l.scale(), 128)), allocator);
                        v.allocateNew(n);
                        for (int i = 0; i < n; i++) {
                            if (nulls != null && nulls[i]) {
                                v.setNull(i);
                            } else {
                                v.set(i, a[i]);
                            }
                        }
                        v.setValueCount(n);
                        return v;
                    }
                }
            }
            case Result.Doubles d -> {
                double[] a = d.values();
                boolean[] nulls = d.nulls();
                Float8Vector v = new Float8Vector(name, allocator);
                v.allocateNew(n);
                for (int i = 0; i < n; i++) {
                    if (nulls != null && nulls[i]) {
                        v.setNull(i);
                    } else {
                        v.set(i, a[i]);
                    }
                }
                v.setValueCount(n);
                return v;
            }
            case Result.Strings s -> {
                String[] dict = s.dictionary();
                byte[][] bytes = new byte[dict.length][];
                int[] codes = s.codes();
                VarCharVector v = new VarCharVector(name, allocator);
                v.allocateNew(n);
                for (int i = 0; i < n; i++) {
                    int c = codes[i];
                    if (c < 0) {
                        v.setNull(i);
                    } else {
                        byte[] b = bytes[c];
                        if (b == null) {
                            b = bytes[c] = dict[c].getBytes(StandardCharsets.UTF_8);
                        }
                        v.setSafe(i, b);
                    }
                }
                v.setValueCount(n);
                return v;
            }
            case Result.Boxed b -> {
                return null;
            }
        }
    }

    private static FieldVector column(Result r, int c, int n, BufferAllocator allocator) {
        String name = r.columns().get(c);
        Kind kind = null;
        int scale = 0;
        for (Object[] row : r.rows()) {
            Object v = row[c];
            if (v == null) {
                continue;
            }
            Kind k = switch (v) {
                case Long l -> Kind.INTEGER;
                case Integer i -> Kind.INTEGER;
                case Short s -> Kind.INTEGER;
                case Byte b -> Kind.INTEGER;
                case BigDecimal d -> {
                    scale = Math.max(scale, Math.max(0, d.scale()));
                    yield Kind.DECIMAL;
                }
                case Double d -> Kind.DOUBLE;
                case Float f -> Kind.DOUBLE;
                case LocalDate d -> Kind.DATE;
                case String s -> Kind.STRING;
                default -> throw new IllegalArgumentException(name + ": a value of " + v.getClass().getName());
            };
            kind = kind == null ? k : merge(name, kind, k);
        }
        if (kind == null) {
            kind = Kind.STRING;
        }
        switch (kind) {
            case INTEGER -> {
                BigIntVector v = new BigIntVector(name, allocator);
                v.allocateNew(n);
                for (int i = 0; i < n; i++) {
                    Object x = r.rows().get(i)[c];
                    if (x == null) {
                        v.setNull(i);
                    } else {
                        v.set(i, ((Number) x).longValue());
                    }
                }
                v.setValueCount(n);
                return v;
            }
            case DECIMAL -> {
                DecimalVector v = new DecimalVector(Field.nullable(name, new ArrowType.Decimal(38, scale, 128)), allocator);
                v.allocateNew(n);
                for (int i = 0; i < n; i++) {
                    Object x = r.rows().get(i)[c];
                    if (x == null) {
                        v.setNull(i);
                    } else {
                        BigDecimal d = x instanceof BigDecimal b ? b : BigDecimal.valueOf(((Number) x).longValue());
                        // Only widens the scale, so no digit is lost.
                        v.set(i, d.setScale(scale, RoundingMode.UNNECESSARY));
                    }
                }
                v.setValueCount(n);
                return v;
            }
            case DOUBLE -> {
                Float8Vector v = new Float8Vector(name, allocator);
                v.allocateNew(n);
                for (int i = 0; i < n; i++) {
                    Object x = r.rows().get(i)[c];
                    if (x == null) {
                        v.setNull(i);
                    } else {
                        v.set(i, ((Number) x).doubleValue());
                    }
                }
                v.setValueCount(n);
                return v;
            }
            case DATE -> {
                DateDayVector v = new DateDayVector(name, FieldType.nullable(new ArrowType.Date(DateUnit.DAY)), allocator);
                v.allocateNew(n);
                for (int i = 0; i < n; i++) {
                    Object x = r.rows().get(i)[c];
                    if (x == null) {
                        v.setNull(i);
                    } else {
                        v.set(i, Math.toIntExact(((LocalDate) x).toEpochDay()));
                    }
                }
                v.setValueCount(n);
                return v;
            }
            default -> {
                VarCharVector v = new VarCharVector(name, allocator);
                v.allocateNew(n);
                for (int i = 0; i < n; i++) {
                    Object x = r.rows().get(i)[c];
                    if (x == null) {
                        v.setNull(i);
                    } else {
                        v.setSafe(i, ((String) x).getBytes(StandardCharsets.UTF_8));
                    }
                }
                v.setValueCount(n);
                return v;
            }
        }
    }

    private static Kind merge(String name, Kind a, Kind b) {
        if (a == b) {
            return a;
        }
        boolean numA = a == Kind.INTEGER || a == Kind.DECIMAL || a == Kind.DOUBLE;
        boolean numB = b == Kind.INTEGER || b == Kind.DECIMAL || b == Kind.DOUBLE;
        if (!numA || !numB) {
            throw new IllegalArgumentException(name + ": values of " + a + " and " + b);
        }
        return a == Kind.DOUBLE || b == Kind.DOUBLE ? Kind.DOUBLE : Kind.DECIMAL;
    }
}
