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
package vxspike;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.schema.MessageType;

import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;
import uk.ac.manchester.tornado.cudf.Cudf;
import uk.ac.manchester.tornado.cudf.enums.CudfType;

/**
 * Decodes Parquet on the GPU ({@code --decode cudf}): adds to a task graph a libcudf read of a batch of files into
 * staging arrays, then JIT-compiled kernels that narrow the staging columns into the arrays the query kernels
 * take, in the same wire types as the CPU decoder ({@link Resident.Kind}). Strings become the same int8 codes.
 *
 * <p>The narrowing kernels check what the CPU decoder checks (keys within the key range, dates in int16, exact
 * cents within the type's range) and set {@code bad[0]} when a value fails; {@link #check()} turns that into an
 * error on the host after every execution. Rows land at {@code dst[offset + row]}, so a whole table can be
 * loaded batch by batch into one device array.
 */
final class DeviceReader {
    static final int LOCAL = 256;
    /** Threads of every narrowing kernel; each loops over the batch's rows with this stride. */
    static final int GRID = 1 << 20;
    /** Longest string any coded column holds ("4-NOT SPECIFIED"). */
    static final int MAX_CHARS = 16;

    // rp: per-execution parameters.
    static final int ROWS = 0, OFFSET = 1, STRIDE = 3, CHARS_STRIDE = 4, THREADS = 5, RP_SIZE = 8;
    // Code8 kinds: which literal set a string column is coded against.
    static final int MKTSEGMENT = 1, ORDERPRIORITY = 2, SHIPMODE = 3;

    final String table;
    final int stride;
    final StringBuilder paths = new StringBuilder(1 << 16);
    final long[] rowsHolder = new long[1];
    final IntArray rp = new IntArray(RP_SIZE);
    final IntArray bad = new IntArray(1);

    DeviceReader(String table, int stride) {
        this.table = table;
        this.stride = stride;
    }

    /**
     * Appends the read and the narrowing of {@code cols} (all of {@link #table}) to {@code g}, writing into
     * {@code targets} (column name to the narrow array). The targets are not transferred: the caller declares them.
     */
    void addTo(TaskGraph g, String graphName, GridScheduler gs, String prefix, List<Resident.Col> cols, Map<String, Object> targets, Path schemaFile)
            throws IOException {
        addTo(g, graphName, gs, prefix, cols, targets, schemaFile, Map.of());
    }

    /** As above; {@code maxKeys} gives each KEY column's largest allowed value (the size of the array it indexes, less one). */
    void addTo(TaskGraph g, String graphName, GridScheduler gs, String prefix, List<Resident.Col> cols, Map<String, Object> targets, Path schemaFile,
            Map<String, Integer> maxKeys) throws IOException {
        MessageType schema = schema(schemaFile);
        // Staging slots: the k-th requested column of each type sits at k * stride of that type's array.
        List<Integer> numCols = new ArrayList<>();
        List<CudfType> numTypes = new ArrayList<>();
        List<Integer> strCols = new ArrayList<>();
        Map<String, Integer> slot = new LinkedHashMap<>();
        int nInt = 0, nLong = 0, nDbl = 0;
        for (Resident.Col c : cols) {
            switch (c.kind()) {
                case KEY -> {
                    slot.put(c.name(), nLong++);
                    numCols.add(schema.getFieldIndex(c.name()));
                    numTypes.add(CudfType.INT64);
                }
                case DATE16, INT8 -> {
                    slot.put(c.name(), nInt++);
                    numCols.add(schema.getFieldIndex(c.name()));
                    numTypes.add(CudfType.INT32);
                }
                case UNITS8, CENTS8, CENTS32 -> {
                    slot.put(c.name(), nDbl++);
                    numCols.add(schema.getFieldIndex(c.name()));
                    numTypes.add(CudfType.FLOAT64);
                }
                case CODE8 -> {
                    slot.put(c.name(), strCols.size());
                    strCols.add(schema.getFieldIndex(c.name()));
                }
                case Q1_GROUP -> {
                    slot.put("l_returnflag", strCols.size());
                    strCols.add(schema.getFieldIndex("l_returnflag"));
                    slot.put("l_linestatus", strCols.size());
                    strCols.add(schema.getFieldIndex("l_linestatus"));
                }
            }
        }
        IntArray ints = new IntArray(Math.max(1, nInt) * stride);
        LongArray longs = new LongArray(Math.max(1L, nLong) * stride);
        DoubleArray doubles = new DoubleArray(Math.max(1L, nDbl) * stride);
        ByteArray valid = new ByteArray(Math.max(1L, strCols.size()) * stride);
        IntArray offsets = new IntArray(Math.max(1, strCols.size() * (stride + 1)));
        long charsStride = (long) MAX_CHARS * stride;
        ByteArray chars = new ByteArray(Math.max(1L, strCols.size() * charsStride));
        if (chars.getSize() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(table + ": string staging of " + chars.getSize() + " bytes; use smaller batches");
        }
        rp.set(STRIDE, stride);
        rp.set(CHARS_STRIDE, (int) charsStride);
        rp.set(THREADS, GRID);
        g.transferToDevice(DataTransferMode.EVERY_EXECUTION, rp, bad);
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, ints, longs, doubles, valid, offsets, chars);
        if (!numCols.isEmpty()) {
            g.libraryTask(prefix + "read", Cudf::readParquetColumns, paths, 0, 0, numCols.stream().mapToInt(Integer::intValue).toArray(),
                    numTypes.toArray(CudfType[]::new), rowsHolder, stride, ints, longs, doubles, valid, false);
        }
        if (!strCols.isEmpty()) {
            g.libraryTask(prefix + "strings", Cudf::readParquetStringColumns, paths, strCols.stream().mapToInt(Integer::intValue).toArray(), rowsHolder, stride,
                    offsets, chars, charsStride, valid, 0);
        }
        KernelContext ctx = new KernelContext();
        for (Resident.Col c : cols) {
            String t = prefix + "n_" + c.name();
            Object dst = targets.get(c.name());
            int base = c.kind() == Resident.Kind.Q1_GROUP ? 0 : slot.get(c.name()) * stride;
            switch (c.kind()) {
                case KEY -> g.task(t, DeviceReader::key, ctx, longs, (IntArray) dst, base, maxKeys.getOrDefault(c.name(), Integer.MAX_VALUE), rp, bad);
                case DATE16 -> g.task(t, DeviceReader::date, ctx, ints, (ShortArray) dst, base, rp, bad);
                case INT8 -> g.task(t, DeviceReader::int8, ctx, ints, (ByteArray) dst, base, rp, bad);
                case UNITS8 -> g.task(t, DeviceReader::scaledByte, ctx, doubles, (ByteArray) dst, base, 1, rp, bad);
                case CENTS8 -> g.task(t, DeviceReader::scaledByte, ctx, doubles, (ByteArray) dst, base, 100, rp, bad);
                case CENTS32 -> g.task(t, DeviceReader::cents32, ctx, doubles, (IntArray) dst, base, rp, bad);
                case CODE8 -> g.task(t, DeviceReader::code8, ctx, offsets, chars, (ByteArray) dst, slot.get(c.name()), codeKind(c.name()), rp, bad);
                case Q1_GROUP -> g.task(t, DeviceReader::q1Group, ctx, offsets, chars, (ByteArray) dst, slot.get("l_returnflag"), slot.get("l_linestatus"), rp, bad);
            }
            WorkerGrid1D w = new WorkerGrid1D(GRID);
            w.setLocalWork(LOCAL, 1, 1);
            gs.addWorkerGrid(graphName + "." + t, w);
        }
        g.transferToHost(DataTransferMode.EVERY_EXECUTION, bad);
    }

    /** Points the next execution at {@code files} ({@code rows} rows in all), written from target row {@code offset}. */
    void set(List<Path> files, long rows, int offset) {
        if (rows > stride) {
            throw new IllegalArgumentException(table + ": " + rows + " rows in a batch sized for " + stride);
        }
        paths.setLength(0);
        for (Path f : files) {
            if (paths.length() > 0) {
                paths.append('\n');
            }
            paths.append(f);
        }
        rowsHolder[0] = rows;
        rp.set(ROWS, (int) rows);
        rp.set(OFFSET, offset);
        bad.set(0, 0);
    }

    /** Throws if the last execution found a value the narrow wire cannot hold. */
    void check() {
        if (bad.get(0) != 0) {
            throw new IllegalStateException(table + ": a value in " + paths.toString().replace('\n', ' ') + " is not representable on the narrow wire (code "
                    + bad.get(0) + ")");
        }
    }

    static int codeKind(String col) {
        return switch (col) {
            case "c_mktsegment" -> MKTSEGMENT;
            case "o_orderpriority" -> ORDERPRIORITY;
            case "l_shipmode" -> SHIPMODE;
            default -> throw new IllegalArgumentException("no device code for " + col);
        };
    }

    static MessageType schema(Path file) throws IOException {
        try (ParquetFileReader r = ParquetFileReader.open(new LocalInputFile(file), ParquetReadOptions.builder().build())) {
            return r.getFileMetaData().getSchema();
        }
    }

    /** The largest value of an integer column over {@code files}, from the footers' statistics. */
    static long maxOf(List<Path> files, String column) throws IOException {
        long max = Long.MIN_VALUE;
        for (Path f : files) {
            try (ParquetFileReader r = ParquetFileReader.open(new LocalInputFile(f), ParquetReadOptions.builder().build())) {
                for (BlockMetaData b : r.getRowGroups()) {
                    for (ColumnChunkMetaData cc : b.getColumns()) {
                        if (cc.getPath().toDotString().equals(column)) {
                            Statistics<?> s = cc.getStatistics();
                            if (s == null || !s.hasNonNullValue()) {
                                throw new IllegalStateException(f + ": no statistics for " + column);
                            }
                            max = Math.max(max, ((Number) s.genericGetMax()).longValue());
                        }
                    }
                }
            }
        }
        return max;
    }

    /** Groups {@code files} into batches of at most {@code batchFiles} files. */
    static List<List<Path>> batches(List<Path> files, int batchFiles) {
        List<List<Path>> out = new ArrayList<>();
        for (int i = 0; i < files.size(); i += batchFiles) {
            out.add(files.subList(i, Math.min(files.size(), i + batchFiles)));
        }
        return out;
    }

    // ---- Narrowing kernels: one thread per GRID-strided slice of the batch's rows. ----

    public static void key(KernelContext ctx, LongArray src, IntArray dst, int base, int maxKey, IntArray rp, IntArray bad) {
        int id = ctx.globalIdx;
        int threads = rp.get(THREADS);
        if (id < threads) {
            int rows = rp.get(ROWS);
            int off = rp.get(OFFSET);
            for (int row = id; row < rows; row += threads) {
                long v = src.get(base + row);
                if (v < 0 || v > maxKey) {
                    bad.set(0, 1);
                }
                dst.set(off + row, (int) v);
            }
        }
    }

    public static void date(KernelContext ctx, IntArray src, ShortArray dst, int base, IntArray rp, IntArray bad) {
        int id = ctx.globalIdx;
        int threads = rp.get(THREADS);
        if (id < threads) {
            int rows = rp.get(ROWS);
            int off = rp.get(OFFSET);
            for (int row = id; row < rows; row += threads) {
                int v = src.get(base + row);
                if (v <= 0 || v > 32767) {
                    bad.set(0, 2);
                }
                dst.set(off + row, (short) v);
            }
        }
    }

    public static void int8(KernelContext ctx, IntArray src, ByteArray dst, int base, IntArray rp, IntArray bad) {
        int id = ctx.globalIdx;
        int threads = rp.get(THREADS);
        if (id < threads) {
            int rows = rp.get(ROWS);
            int off = rp.get(OFFSET);
            for (int row = id; row < rows; row += threads) {
                int v = src.get(base + row);
                if (v < 0 || v > 127) {
                    bad.set(0, 3);
                }
                dst.set(off + row, (byte) v);
            }
        }
    }

    /** A DOUBLE as an exact int8 of {@code scale} (1 = units, 100 = cents). */
    public static void scaledByte(KernelContext ctx, DoubleArray src, ByteArray dst, int base, int scale, IntArray rp, IntArray bad) {
        int id = ctx.globalIdx;
        int threads = rp.get(THREADS);
        if (id < threads) {
            int rows = rp.get(ROWS);
            int off = rp.get(OFFSET);
            for (int row = id; row < rows; row += threads) {
                double v = src.get(base + row);
                long c = (long) (v * scale + 0.5);
                double diff = (double) c - v * scale;
                if (v < 0.0 || c > 127 || diff > 1e-6 || diff < -1e-6) {
                    bad.set(0, 4);
                }
                dst.set(off + row, (byte) c);
            }
        }
    }

    /** A DOUBLE as exact int32 cents. */
    public static void cents32(KernelContext ctx, DoubleArray src, IntArray dst, int base, IntArray rp, IntArray bad) {
        int id = ctx.globalIdx;
        int threads = rp.get(THREADS);
        if (id < threads) {
            int rows = rp.get(ROWS);
            int off = rp.get(OFFSET);
            for (int row = id; row < rows; row += threads) {
                double v = src.get(base + row);
                long c = (long) (v * 100.0 + 0.5);
                double diff = (double) c - v * 100.0;
                if (v < 0.0 || c > 2147483647L || diff > 1e-6 || diff < -1e-6) {
                    bad.set(0, 5);
                }
                dst.set(off + row, (int) c);
            }
        }
    }

    /**
     * A string column as the CPU decoder's int8 code: c_mktsegment 1 for BUILDING, else 0; o_orderpriority 1 for
     * 1-URGENT or 2-HIGH, else 0; l_shipmode 0 for MAIL, 1 for SHIP, else 2.
     */
    public static void code8(KernelContext ctx, IntArray offsets, ByteArray chars, ByteArray dst, int col, int kind, IntArray rp, IntArray bad) {
        int id = ctx.globalIdx;
        int threads = rp.get(THREADS);
        if (id < threads) {
            int rows = rp.get(ROWS);
            int off = rp.get(OFFSET);
            int ob = col * (rp.get(STRIDE) + 1);
            int cb = col * rp.get(CHARS_STRIDE);
            for (int row = id; row < rows; row += threads) {
                int s = offsets.get(ob + row);
                int len = offsets.get(ob + row + 1) - s;
                int p = cb + s;
                int code = 0;
                if (kind == MKTSEGMENT) {
                    // BUILDING
                    if (len == 8 && chars.get(p) == 66 && chars.get(p + 1) == 85 && chars.get(p + 2) == 73 && chars.get(p + 3) == 76 && chars.get(p + 4) == 68
                            && chars.get(p + 5) == 73 && chars.get(p + 6) == 78 && chars.get(p + 7) == 71) {
                        code = 1;
                    }
                } else if (kind == ORDERPRIORITY) {
                    // 1-URGENT or 2-HIGH
                    if (len == 8 && chars.get(p) == 49 && chars.get(p + 1) == 45 && chars.get(p + 2) == 85 && chars.get(p + 3) == 82 && chars.get(p + 4) == 71
                            && chars.get(p + 5) == 69 && chars.get(p + 6) == 78 && chars.get(p + 7) == 84) {
                        code = 1;
                    }
                    if (len == 6 && chars.get(p) == 50 && chars.get(p + 1) == 45 && chars.get(p + 2) == 72 && chars.get(p + 3) == 73 && chars.get(p + 4) == 71
                            && chars.get(p + 5) == 72) {
                        code = 1;
                    }
                } else {
                    // MAIL -> 0, SHIP -> 1, else 2
                    code = 2;
                    if (len == 4 && chars.get(p) == 77 && chars.get(p + 1) == 65 && chars.get(p + 2) == 73 && chars.get(p + 3) == 76) {
                        code = 0;
                    }
                    if (len == 4 && chars.get(p) == 83 && chars.get(p + 1) == 72 && chars.get(p + 2) == 73 && chars.get(p + 3) == 80) {
                        code = 1;
                    }
                }
                dst.set(off + row, (byte) code);
            }
        }
    }

    /** Q1's group id, as the CPU decoder builds it: flag (A 0, N 1, R 2) * 2 + (linestatus == 'O'). */
    public static void q1Group(KernelContext ctx, IntArray offsets, ByteArray chars, ByteArray dst, int flagCol, int statusCol, IntArray rp, IntArray bad) {
        int id = ctx.globalIdx;
        int threads = rp.get(THREADS);
        if (id < threads) {
            int rows = rp.get(ROWS);
            int off = rp.get(OFFSET);
            int stride1 = rp.get(STRIDE) + 1;
            int cs = rp.get(CHARS_STRIDE);
            for (int row = id; row < rows; row += threads) {
                int f = chars.get(flagCol * cs + offsets.get(flagCol * stride1 + row));
                int s = chars.get(statusCol * cs + offsets.get(statusCol * stride1 + row));
                int flag = f == 65 ? 0 : f == 78 ? 1 : 2;
                if (f != 65 && f != 78 && f != 82) {
                    bad.set(0, 6);
                }
                dst.set(off + row, (byte) (flag * 2 + (s == 79 ? 1 : 0)));
            }
        }
    }
}
