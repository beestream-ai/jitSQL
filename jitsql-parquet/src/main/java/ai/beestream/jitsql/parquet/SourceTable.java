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

import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.Dictionary;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.columnar.WireType;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * A {@link Table} over a {@link TableSource}. A column's range and NULLs come from the source's split ranges
 * where it gives them for every split, else from one pass over the column; a string column's dictionary from
 * one pass over its values.
 */
public final class SourceTable implements Table {
    private final TableSource source;
    private final TableDef def;
    private final List<RowGroup> rowGroups;
    private final long rows;
    private final Map<String, Column> columns = new ConcurrentHashMap<>();
    private final Map<String, Boolean> nulls = new ConcurrentHashMap<>();
    private final Map<String, Derivation> derivations = new ConcurrentHashMap<>();
    private final Map<String, String> aliases = new ConcurrentHashMap<>();

    public SourceTable(TableSource source) {
        this.source = source;
        this.def = source.def();
        int[] splits = source.splits();
        List<RowGroup> rgs = new ArrayList<>(splits.length);
        long n = 0;
        for (int i = 0; i < splits.length; i++) {
            if (splits[i] < 0) {
                throw new IllegalArgumentException(def.name() + ": split " + i + " has " + splits[i] + " rows");
            }
            rgs.add(new RowGroup(null, i, splits[i], Map.of()));
            n += splits[i];
        }
        this.rowGroups = Collections.unmodifiableList(rgs);
        this.rows = n;
    }

    @Override
    public TableDef def() {
        return def;
    }

    @Override
    public long rows() {
        return rows;
    }

    @Override
    public List<RowGroup> rowGroups() {
        return rowGroups;
    }

    @Override
    public Column column(String name) {
        Column c = columns.get(name);
        if (c == null) {
            c = describe(name);
            Column prev = columns.putIfAbsent(name, c);
            if (prev != null) {
                c = prev;
            }
        }
        return c;
    }

    private Column describe(String name) {
        SqlType type = def.column(name).type();
        long lo;
        long hi;
        boolean hasNulls = false;
        Dictionary dict = null;
        if (type.kind() == SqlType.Kind.STRING) {
            dict = new Dictionary();
            for (RowGroup rg : rowGroups) {
                String[] v = new String[rg.rows()];
                source.readStrings(rg.index(), name, v);
                for (String s : v) {
                    if (s == null) {
                        hasNulls = true;
                    } else {
                        dict.add(s);
                    }
                }
            }
            dict.freeze();
            lo = 0;
            hi = hasNulls ? dict.size() : Math.max(0, dict.size() - 1);
        } else {
            long[] r = sourceRange(name);
            if (r != null) {
                lo = r[0];
                hi = r[1];
                hasNulls = scanNulls(name);
            } else {
                lo = Long.MAX_VALUE;
                hi = Long.MIN_VALUE;
                for (RowGroup rg : rowGroups) {
                    long[] v = new long[rg.rows()];
                    boolean[] nl = new boolean[rg.rows()];
                    source.readLongs(rg.index(), name, v, nl);
                    for (int i = 0; i < v.length; i++) {
                        if (nl[i]) {
                            hasNulls = true;
                        } else {
                            lo = Math.min(lo, v[i]);
                            hi = Math.max(hi, v[i]);
                        }
                    }
                }
                if (lo > hi) {
                    lo = 0;
                    hi = 0;
                }
            }
            if (lo == Long.MIN_VALUE) {
                // Long.MIN_VALUE marks an overflow in the checks, so it is never a value.
                throw new UnsupportedOperationException(def.name() + "." + name + " holds the 64-bit minimum");
            }
            if (hasNulls) {
                if (hi == Long.MAX_VALUE) {
                    throw new UnsupportedOperationException(def.name() + "." + name + " has nulls and values up to the 64-bit maximum: no value is left for NULL");
                }
                hi++;
            }
        }
        nulls.put(name, hasNulls);
        return new Column(def.name(), name, type, WireType.narrowest(lo, hi), lo, hi, dict, hasNulls);
    }

    /** The column's range from the source's split ranges, or null if some split has none. */
    private long[] sourceRange(String name) {
        long lo = Long.MAX_VALUE;
        long hi = Long.MIN_VALUE;
        for (RowGroup rg : rowGroups) {
            if (rg.rows() == 0) {
                continue;
            }
            long[] r = source.range(rg.index(), name);
            if (r == null) {
                return null;
            }
            lo = Math.min(lo, r[0]);
            hi = Math.max(hi, r[1]);
        }
        return lo > hi ? new long[] {0, 0} : new long[] {lo, hi};
    }

    private boolean scanNulls(String name) {
        for (RowGroup rg : rowGroups) {
            long[] v = new long[rg.rows()];
            boolean[] nl = new boolean[rg.rows()];
            source.readLongs(rg.index(), name, v, nl);
            for (boolean b : nl) {
                if (b) {
                    return true;
                }
            }
        }
        return false;
    }

    @Override
    public Column derive(String name, Derivation d, long lo, long hi) {
        if (def.has(name)) {
            throw new IllegalArgumentException(name + " is a column of " + def.name());
        }
        boolean hasNulls = mayBeNull(d.source());
        if (hasNulls) {
            if (hi == Long.MAX_VALUE) {
                throw new UnsupportedOperationException(name + " has nulls and values up to the 64-bit maximum: no value is left for NULL");
            }
            hi++;
        }
        Column c = new Column(def.name(), name, SqlType.INTEGER, WireType.narrowest(lo, hi), lo, hi, null, hasNulls);
        Derivation prev = derivations.putIfAbsent(name, d);
        if (prev != null && !prev.spec().equals(d.spec())) {
            throw new IllegalArgumentException("derived column " + name + " is declared twice, differently");
        }
        Column had = columns.putIfAbsent(name, c);
        return had != null ? had : c;
    }

    @Override
    public Column alias(String name, String source) {
        if (def.has(name)) {
            throw new IllegalArgumentException(name + " is a column of " + def.name());
        }
        Column s = column(source);
        String prev = aliases.putIfAbsent(name, source);
        if (prev != null && !prev.equals(source)) {
            throw new IllegalArgumentException(name + " already names " + prev);
        }
        Column c = new Column(def.name(), name, s.type(), s.wire(), s.lo(), s.hi(), s.dictionary(), s.nullable());
        Column had = columns.putIfAbsent(name, c);
        return had != null ? had : c;
    }

    @Override
    public boolean mayBeNull(String name) {
        Derivation d = derivations.get(name);
        String src = d != null ? d.source() : sourceOf(name);
        column(src);
        return nulls.get(src);
    }

    @Override
    public String sourceOf(String name) {
        return aliases.getOrDefault(name, name);
    }

    @Override
    public Derivation derivation(String name) {
        return derivations.get(name);
    }

    private final Map<String, Boolean> wide = new ConcurrentHashMap<>();

    /**
     * True for a string column of a table of more than {@link ParquetTable#WIDE_ROWS} rows with more than that
     * many distinct values (names, comments): it is read through predicates on it, as for Parquet files whose
     * writer dropped the dictionary. Counts distinct values until it passes the limit.
     */
    @Override
    public boolean wideString(String name) {
        if (!def.has(name) || def.column(name).type().kind() != SqlType.Kind.STRING || rows <= ParquetTable.WIDE_ROWS) {
            return false;
        }
        return wide.computeIfAbsent(name, n -> {
            java.util.Set<String> seen = new java.util.HashSet<>();
            for (RowGroup rg : rowGroups) {
                String[] v = new String[rg.rows()];
                source.readStrings(rg.index(), n, v);
                for (String x : v) {
                    if (x != null && seen.add(x) && seen.size() > ParquetTable.WIDE_ROWS) {
                        return true;
                    }
                }
            }
            return false;
        });
    }

    @Override
    public long[] range(RowGroup rg, String name) {
        SqlType.Kind k = def.has(name) ? def.column(name).type().kind() : null;
        if (k != SqlType.Kind.INTEGER && k != SqlType.Kind.DATE) {
            return null;
        }
        long[] r = source.range(rg.index(), name);
        return r == null ? null : r.clone();
    }

    @Override
    public void decode(RowGroup rg, Column c, TornadoNativeArray dst, int off, long[] sel) {
        int n = rg.rows();
        if (n == 0 || (sel != null && !Narrow.any(sel, off, n))) {
            return;
        }
        MemorySegment seg = dst.getSegment();
        Derivation d = derivations.get(c.name());
        String src = d != null ? d.source() : sourceOf(c.name());
        long[] v = new long[n];
        boolean[] nl = new boolean[n];
        if (def.column(src).type().kind() == SqlType.Kind.STRING) {
            String[] s = new String[n];
            source.readStrings(rg.index(), src, s);
            Dictionary dict = d == null ? column(src).dictionary() : null;
            for (int i = 0; i < n; i++) {
                if (s[i] == null) {
                    nl[i] = true;
                } else if (d != null) {
                    v[i] = d.strings().applyAsLong(s[i]);
                } else {
                    v[i] = dict.lookup(s[i]);
                }
            }
        } else {
            source.readLongs(rg.index(), src, v, nl);
            if (d != null) {
                for (int i = 0; i < n; i++) {
                    if (!nl[i]) {
                        v[i] = d.numbers().applyAsLong(v[i]);
                    }
                }
            }
        }
        try {
            Narrow.selectedLongs(c, v, nl, n, 1, seg, off, sel);
        } catch (IllegalStateException e) {
            throw new IllegalStateException(e.getMessage() + " (" + def.name() + " split " + rg.index() + ")", e);
        }
    }

    @Override
    public Object[] values(RowGroup rg, String name, int[] at) {
        String src = sourceOf(name);
        SqlType type = def.column(src).type();
        int n = rg.rows();
        Object[] out = new Object[at.length];
        if (type.kind() == SqlType.Kind.STRING) {
            String[] s = new String[n];
            source.readStrings(rg.index(), src, s);
            for (int i = 0; i < at.length; i++) {
                out[i] = s[at[i]];
            }
            return out;
        }
        long[] v = new long[n];
        boolean[] nl = new boolean[n];
        source.readLongs(rg.index(), src, v, nl);
        for (int i = 0; i < at.length; i++) {
            int r = at[i];
            if (nl[r]) {
                continue;
            }
            out[i] = switch (type.kind()) {
                case DATE -> LocalDate.ofEpochDay(v[r]);
                case DECIMAL -> BigDecimal.valueOf(v[r], type.scale());
                default -> (Object) v[r];
            };
        }
        return out;
    }
}
