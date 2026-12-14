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

import ai.beestream.jitsql.columnar.TableDef;

/**
 * Rows from anywhere other than a Parquet directory (Arrow batches, Java arrays, another system's storage), for
 * {@link SourceTable}. The source splits its rows into consecutive splits, the unit the engine reads, skips and
 * spreads over threads, and reads one column of one split at a time. Reads may come from many threads at once.
 *
 * <p>Values: integers as {@code long}; dates as days since 1970-01-01; decimals as unscaled {@code long}s at
 * the scale the {@link TableDef} declares (123.45 at scale 2 is 12345); strings as {@code String}s.
 */
public interface TableSource {
    /** The table's name and columns; must match the engine catalog's table of the same name. */
    TableDef def();

    /** The rows of each split, in order. */
    int[] splits();

    /**
     * Reads integer, date or decimal column {@code column} of split {@code split} into {@code dst[0, rows)},
     * setting {@code nulls[i]} for each NULL (its {@code dst[i]} is ignored). {@code nulls} arrives all false.
     */
    void readLongs(int split, String column, long[] dst, boolean[] nulls);

    /** Reads string column {@code column} of split {@code split} into {@code dst[0, rows)}; null is NULL. */
    void readStrings(int split, String column, String[] dst);

    /**
     * The smallest and largest value of integer, date or decimal column {@code column} in split {@code split},
     * or null if the source does not know them without reading. With them the engine skips the splits a filter
     * excludes and sizes columns without a first pass over the data.
     */
    default long[] range(int split, String column) {
        return null;
    }
}
