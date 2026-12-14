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

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.TableDef;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * A table the engine reads: its rows come in row groups, each decoded one column at a time into device arrays.
 * {@link ParquetTable} reads a directory of Parquet files; {@link SourceTable} reads any {@link TableSource}.
 */
public interface Table {
    /**
     * A run of consecutive rows: the unit the engine decodes, skips and spreads over threads. {@code file} and
     * {@code chunks} locate it in a Parquet file; other tables leave them null and empty.
     */
    record RowGroup(Path file, int index, int rows, Map<String, ParquetTable.Chunk> chunks) {
    }

    /**
     * How a derived column is computed from one source column, row by row: a function of a string (a test of a
     * column too wide for a dictionary, giving 1 or 0, or the number its leading digits spell), or a function of
     * an integer or date (the year of a date). {@code spec} describes it for generators that compute it elsewhere, such as on the device.
     */
    record Derivation(String source, java.util.function.ToLongFunction<String> strings, java.util.function.LongUnaryOperator numbers, Object spec) {
    }

    TableDef def();

    long rows();

    List<RowGroup> rowGroups();

    /**
     * The device form of {@code name}: its value range, the narrowest wire width that holds it and, for a string
     * column, its frozen dictionary. Computed once per column.
     */
    Column column(String name);

    /**
     * Declares the derived integer column {@code name}, with values in {@code [lo, hi]}: decoding it reads
     * {@code d.source()} and applies {@code d}. Declaring the same name again returns the first column.
     */
    Column derive(String name, Derivation d, long lo, long hi);

    /**
     * Declares {@code name} as another name for column {@code source}, with its type, range and dictionary, so
     * that one table can play two parts in a plan (the supplier's nation and the customer's).
     */
    Column alias(String name, String source);

    /** True if column {@code name} (of the table, an alias or a derived column) may hold NULLs. */
    boolean mayBeNull(String name);

    /** The column of the table that {@code name} reads: itself, or the source of an alias. */
    String sourceOf(String name);

    /** How {@code name} is derived, or null for a column of the table. */
    Derivation derivation(String name);

    /**
     * True if string column {@code name} is read only through predicates on it, not as dictionary codes: its
     * values are mostly distinct (names, comments).
     */
    boolean wideString(String name);

    /**
     * The smallest and largest value of integer or date column {@code name} in row group {@code rg}, or null if
     * the table does not know them. A plan skips the row groups whose range misses its filter.
     */
    long[] range(RowGroup rg, String name);

    /**
     * Decodes column {@code c} of row group {@code rg} into {@code dst} at row {@code off}, as device values of
     * the column's wire width, for the rows set in {@code sel} (a bit per row of the table, row {@code off} the
     * row group's first; null for every row). Other rows of {@code dst} keep their values. Every value is
     * checked against the column's range: a value outside it is an error, never a silent rounding.
     */
    void decode(RowGroup rg, Column c, TornadoNativeArray dst, int off, long[] sel);

    /** As {@link #decode(RowGroup, Column, TornadoNativeArray, int, long[])}, for every row. */
    default void decode(RowGroup rg, Column c, TornadoNativeArray dst, int off) {
        decode(rg, c, dst, off, null);
    }

    /**
     * The values of column {@code name} in row group {@code rg} at rows {@code at}, as Java values: {@code Long}
     * for integers, {@code LocalDate} for dates, {@code BigDecimal} (exact at the column's scale) for decimals and
     * {@code String} for strings; null for NULL.
     */
    Object[] values(RowGroup rg, String name, int[] at);

    /** Consecutive row groups, each run at most {@code maxRows} rows (a single larger row group is its own run). */
    default List<List<RowGroup>> batches(int maxRows) {
        List<List<RowGroup>> out = new ArrayList<>();
        List<RowGroup> cur = new ArrayList<>();
        long curRows = 0;
        for (RowGroup rg : rowGroups()) {
            if (curRows + rg.rows() > maxRows && !cur.isEmpty()) {
                out.add(cur);
                cur = new ArrayList<>();
                curRows = 0;
            }
            cur.add(rg);
            curRows += rg.rows();
        }
        if (!cur.isEmpty()) {
            out.add(cur);
        }
        return out;
    }

    /**
     * {@code t} as a Parquet table, for the device mode, which reads files with libcudf; refuses any other table.
     */
    static ParquetTable parquet(Table t) {
        if (t instanceof ParquetTable p) {
            return p;
        }
        throw new UnsupportedOperationException("device mode reads only Parquet tables; " + t.def().name() + " is a " + t.getClass().getSimpleName());
    }
}
