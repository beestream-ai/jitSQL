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
package ai.beestream.jitsql.columnar;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * Device columns of one batch of rows: one TornadoVM array per column, of the column's wire width, with room
 * for {@link #capacity} rows. {@link #rows} says how many are filled.
 */
public final class Batch {
    private final Map<String, TornadoNativeArray> arrays = new LinkedHashMap<>();
    private final List<Column> columns;
    private final int capacity;
    private int rows;

    public Batch(List<Column> columns, int capacity) {
        this.columns = List.copyOf(columns);
        this.capacity = capacity;
        for (Column c : columns) {
            arrays.put(c.name(), c.wire().allocate(capacity));
        }
    }

    private Batch(List<Column> columns, List<TornadoNativeArray> arrays, int capacity) {
        this.columns = List.copyOf(columns);
        this.capacity = capacity;
        for (int i = 0; i < columns.size(); i++) {
            this.arrays.put(columns.get(i).name(), arrays.get(i));
        }
        this.rows = capacity;
    }

    /** A full batch over arrays that already hold the columns' rows (another batch's, say). */
    public static Batch of(List<Column> columns, List<TornadoNativeArray> arrays, int rows) {
        if (columns.size() != arrays.size()) {
            throw new IllegalArgumentException(columns.size() + " columns and " + arrays.size() + " arrays");
        }
        return new Batch(columns, arrays, rows);
    }

    public TornadoNativeArray array(String column) {
        TornadoNativeArray a = arrays.get(column);
        if (a == null) {
            throw new IllegalArgumentException("no column " + column + " in batch");
        }
        return a;
    }

    public List<Column> columns() {
        return columns;
    }

    public Object[] arrays() {
        return arrays.values().toArray();
    }

    public int capacity() {
        return capacity;
    }

    public int rows() {
        return rows;
    }

    public void rows(int n) {
        if (n < 0 || n > capacity) {
            throw new IllegalArgumentException(n + " rows in a batch of " + capacity);
        }
        rows = n;
    }

    /** Device bytes of all columns. */
    public long bytes() {
        long b = 0;
        for (TornadoNativeArray a : arrays.values()) {
            b += a.getNumBytesOfSegment();
        }
        return b;
    }
}
