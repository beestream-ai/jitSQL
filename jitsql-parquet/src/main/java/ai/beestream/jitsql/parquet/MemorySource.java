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
package ai.beestream.jitsql.parquet;

import java.util.HashMap;
import java.util.Map;

import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;

/**
 * A {@link TableSource} over Java arrays, one per column, split into runs of at most {@code splitRows} rows.
 * Integers, dates (days since 1970-01-01) and decimals (unscaled at the declared scale) are {@code long[]},
 * with an optional {@code boolean[]} marking NULLs; strings are {@code String[]}, null for NULL. The arrays are
 * read, not copied: do not change them while the engine uses the table.
 *
 * <pre>{@code
 * TableSource t = new MemorySource(def, 1 << 20)
 *         .longs("o_orderkey", keys, null)
 *         .strings("o_orderstatus", status);
 * engine.register(t);
 * }</pre>
 */
public final class MemorySource implements TableSource {
    private final TableDef def;
    private final int splitRows;
    private final Map<String, long[]> longs = new HashMap<>();
    private final Map<String, boolean[]> nulls = new HashMap<>();
    private final Map<String, String[]> strings = new HashMap<>();
    private final Map<String, long[][]> ranges = new HashMap<>();
    private long rows = -1;

    public MemorySource(TableDef def, int splitRows) {
        if (splitRows <= 0) {
            throw new IllegalArgumentException("splitRows must be positive");
        }
        this.def = def;
        this.splitRows = splitRows;
    }

    /**
     * A copy of every column of {@code t} in memory, read once: for a table read often, or as a reference that
     * leaves the files.
     */
    public static MemorySource copyOf(Table t, int splitRows) {
        TableDef def = t.def();
        int n = Math.toIntExact(t.rows());
        MemorySource m = new MemorySource(def, splitRows);
        for (var c : def.columns()) {
            SqlType type = c.type();
            long[] v = type.kind() == SqlType.Kind.STRING ? null : new long[n];
            String[] s = type.kind() == SqlType.Kind.STRING ? new String[n] : null;
            boolean[] nl = null;
            int off = 0;
            for (Table.RowGroup rg : t.rowGroups()) {
                Object[] x = t.values(rg, c.name(), java.util.stream.IntStream.range(0, rg.rows()).toArray());
                for (int i = 0; i < x.length; i++) {
                    Object o = x[i];
                    if (s != null) {
                        s[off + i] = (String) o;
                    } else if (o == null) {
                        if (nl == null) {
                            nl = new boolean[n];
                        }
                        nl[off + i] = true;
                    } else {
                        v[off + i] = switch (o) {
                            case java.time.LocalDate d -> d.toEpochDay();
                            case java.math.BigDecimal d -> d.setScale(type.scale()).unscaledValue().longValueExact();
                            case Number num -> num.longValue();
                            default -> throw new IllegalStateException(def.name() + "." + c.name() + ": " + o.getClass());
                        };
                    }
                }
                off += rg.rows();
            }
            if (s != null) {
                m.strings(c.name(), s);
            } else {
                m.longs(c.name(), v, nl);
            }
        }
        return m;
    }

    /** Sets integer, date or decimal column {@code name}; {@code isNull} may be null for a column without NULLs. */
    public MemorySource longs(String name, long[] values, boolean[] isNull) {
        SqlType.Kind k = def.column(name).type().kind();
        if (k == SqlType.Kind.STRING) {
            throw new IllegalArgumentException(name + " is a string column");
        }
        if (isNull != null && isNull.length != values.length) {
            throw new IllegalArgumentException(name + ": " + values.length + " values and " + isNull.length + " null marks");
        }
        rows(name, values.length);
        longs.put(name, values);
        if (isNull != null) {
            nulls.put(name, isNull);
        }
        return this;
    }

    /** Sets string column {@code name}. */
    public MemorySource strings(String name, String[] values) {
        if (def.column(name).type().kind() != SqlType.Kind.STRING) {
            throw new IllegalArgumentException(name + " is not a string column");
        }
        rows(name, values.length);
        strings.put(name, values);
        return this;
    }

    private void rows(String name, long n) {
        if (rows >= 0 && rows != n) {
            throw new IllegalArgumentException(name + " has " + n + " rows, other columns " + rows);
        }
        rows = n;
    }

    @Override
    public TableDef def() {
        return def;
    }

    @Override
    public int[] splits() {
        for (var c : def.columns()) {
            if (!longs.containsKey(c.name()) && !strings.containsKey(c.name())) {
                throw new IllegalStateException(def.name() + "." + c.name() + " has no values");
            }
        }
        long n = Math.max(rows, 0);
        int k = Math.toIntExact((n + splitRows - 1) / splitRows);
        int[] out = new int[k];
        for (int i = 0; i < k; i++) {
            out[i] = (int) Math.min(splitRows, n - (long) i * splitRows);
        }
        return out;
    }

    @Override
    public void readLongs(int split, String column, long[] dst, boolean[] isNull) {
        long[] v = longs.get(column);
        int from = split * splitRows;
        int n = Math.min(splitRows, v.length - from);
        System.arraycopy(v, from, dst, 0, n);
        boolean[] nl = nulls.get(column);
        if (nl != null) {
            System.arraycopy(nl, from, isNull, 0, n);
        }
    }

    @Override
    public void readStrings(int split, String column, String[] dst) {
        String[] v = strings.get(column);
        int from = split * splitRows;
        System.arraycopy(v, from, dst, 0, Math.min(splitRows, v.length - from));
    }

    @Override
    public long[] range(int split, String column) {
        long[] v = longs.get(column);
        if (v == null) {
            return null;
        }
        long[][] r = ranges.computeIfAbsent(column, c -> new long[splits().length][]);
        synchronized (r) {
            if (r[split] == null) {
                boolean[] nl = nulls.get(column);
                long lo = Long.MAX_VALUE;
                long hi = Long.MIN_VALUE;
                int from = split * splitRows;
                int to = Math.min(v.length, from + splitRows);
                for (int i = from; i < to; i++) {
                    if (nl == null || !nl[i]) {
                        lo = Math.min(lo, v[i]);
                        hi = Math.max(hi, v[i]);
                    }
                }
                r[split] = lo > hi ? new long[] {0, 0} : new long[] {lo, hi};
            }
            return r[split];
        }
    }
}
