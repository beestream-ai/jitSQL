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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.Dictionary;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.columnar.WireType;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * The Parquet files of one table directory ({@code *.parquet}, in name order). Opening reads only the
 * footers: row groups, where each column chunk lives, and each column's statistics. Columns are then decoded
 * one (row group, column) at a time, so decoding spreads over many threads, straight into device arrays.
 *
 * <p>Supported: flat columns, required or optional (NULL is stored as one value above the column's largest);
 * Snappy, ZSTD, GZIP, LZ4_RAW or no compression; PLAIN and dictionary encodings. INT64 integers must fit 32
 * bits. A DECIMAL column may be stored as DOUBLE, or as a Parquet DECIMAL on INT32, INT64,
 * FIXED_LEN_BYTE_ARRAY or BINARY whose unscaled values fit 64 bits; a file scale finer than the column's needs
 * every value exact at the column's.
 */
public final class ParquetTable {
    /**
     * Where one column chunk lives: its first byte, its size, and whether it starts with a dictionary page; for
     * integer columns with statistics, its smallest and largest value (else {@code min > max}).
     */
    public record Chunk(long start, long size, long firstDataPage, boolean dictionary, long min, long max, long rawSize, boolean optional, PageDecoder.Codec codec) {
    }

    /** One row group of one file. */
    public record RowGroup(Path file, int index, int rows, Map<String, Chunk> chunks) {
    }

    private static final Map<Path, FileChannel> CHANNELS = new ConcurrentHashMap<>();
    private static final ThreadLocal<PageDecoder> DECODER = ThreadLocal.withInitial(PageDecoder::new);
    private static final ThreadLocal<int[]> INTS = ThreadLocal.withInitial(() -> new int[0]);
    private static final ThreadLocal<double[]> DOUBLES = ThreadLocal.withInitial(() -> new double[0]);
    private static final ThreadLocal<long[]> LONGS = ThreadLocal.withInitial(() -> new long[0]);
    private static final ThreadLocal<boolean[]> NULLS = ThreadLocal.withInitial(() -> new boolean[0]);

    private final TableDef def;
    private final List<RowGroup> rowGroups = new ArrayList<>();
    private final Map<String, PrimitiveTypeName> physical = new HashMap<>();
    /** The scale of each column the files annotate as DECIMAL. */
    private final Map<String, Integer> fileScale = new HashMap<>();
    /** The byte length of each FIXED_LEN_BYTE_ARRAY column. */
    private final Map<String, Integer> fixedLen = new HashMap<>();
    private final Map<String, Statistics<?>> stats = new HashMap<>();
    private final Map<String, Column> columns = new ConcurrentHashMap<>();
    private final java.util.Set<String> nullable = new java.util.HashSet<>();
    /** Optional columns whose statistics count nulls, or do not say: their device form is nullable. */
    private final java.util.Set<String> withNulls = new java.util.HashSet<>();
    /** Columns some row group has no statistics for: their range is the physical type's. */
    private final java.util.Set<String> noStats = new java.util.HashSet<>();
    private final long rows;
    /** Top-level column names in file schema order: a column's position is its index in libcudf reads. */
    private final List<String> fieldOrder = new ArrayList<>();

    private ParquetTable(TableDef def, Path dir) throws IOException {
        this.def = def;
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> ds = Files.newDirectoryStream(dir, "*.parquet")) {
            ds.forEach(files::add);
        }
        if (files.isEmpty()) {
            throw new IOException("no Parquet files in " + dir);
        }
        files.sort(null);
        long n = 0;
        for (Path f : files) {
            try (ParquetFileReader r = ParquetFileReader.open(new LocalInputFile(f), ParquetReadOptions.builder().build())) {
                if (fieldOrder.isEmpty()) {
                    r.getFileMetaData().getSchema().getFields().forEach(t -> fieldOrder.add(t.getName()));
                } else {
                    List<String> order = new ArrayList<>();
                    r.getFileMetaData().getSchema().getFields().forEach(t -> order.add(t.getName()));
                    if (!order.equals(fieldOrder)) {
                        throw new IllegalStateException(f + " orders its columns differently from the table's other files");
                    }
                }
                r.getFileMetaData().getSchema().getColumns().forEach(c -> {
                    String name = String.join(".", c.getPath());
                    PrimitiveTypeName t = c.getPrimitiveType().getPrimitiveTypeName();
                    PrimitiveTypeName seen = physical.putIfAbsent(name, t);
                    if (seen != null && seen != t) {
                        throw new IllegalStateException(name + " is " + seen + " in one file and " + t + " in " + f);
                    }
                    if (c.getPrimitiveType().getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation da) {
                        Integer had = fileScale.putIfAbsent(name, da.getScale());
                        if (had != null && had != da.getScale()) {
                            throw new IllegalStateException(name + " has scale " + had + " in one file and " + da.getScale() + " in " + f);
                        }
                    } else if (fileScale.containsKey(name)) {
                        throw new IllegalStateException(name + " is a DECIMAL in one file and not in " + f);
                    }
                    if (t == PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY) {
                        fixedLen.put(name, c.getPrimitiveType().getTypeLength());
                    }
                    if (c.getMaxRepetitionLevel() != 0 || c.getMaxDefinitionLevel() != 0) {
                        // Optional columns are read as required: a null fails the row count check while decoding.
                        nullable.add(name);
                    }
                });
                List<BlockMetaData> blocks = r.getRowGroups();
                for (int i = 0; i < blocks.size(); i++) {
                    Map<String, Chunk> chunks = new HashMap<>();
                    for (ColumnChunkMetaData cc : blocks.get(i).getColumns()) {
                        String name = cc.getPath().toDotString();
                        Statistics<?> cs = cc.getStatistics();
                        long min = 1;
                        long max = 0;
                        if (cs != null && !cs.isEmpty() && cs.hasNonNullValue() && !fileScale.containsKey(name) && cs.genericGetMin() instanceof Number lo
                                && cs.genericGetMax() instanceof Number hi && !(lo instanceof Double)) {
                            min = lo.longValue();
                            max = hi.longValue();
                        }
                        chunks.put(name, new Chunk(cc.getStartingPos(), cc.getTotalSize(), cc.getFirstDataPageOffset(), cc.hasDictionaryPage(), min, max,
                                cc.getTotalUncompressedSize(), nullable.contains(name), codec(cc.getCodec(), f)));
                        Statistics<?> s = cc.getStatistics();
                        if (nullable.contains(name) && (s == null || !s.isNumNullsSet() || s.getNumNulls() != 0)) {
                            withNulls.add(name);
                        }
                        if (s == null || s.isEmpty() || !s.hasNonNullValue()) {
                            noStats.add(name);
                        } else {
                            stats.merge(name, s.copy(), ParquetTable::union);
                        }
                    }
                    int rgRows = Math.toIntExact(blocks.get(i).getRowCount());
                    rowGroups.add(new RowGroup(f, i, rgRows, chunks));
                    n += rgRows;
                }
            }
        }
        rows = n;
    }

    public static ParquetTable open(TableDef def, Path dir) {
        try {
            return new ParquetTable(def, dir);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Statistics<?> union(Statistics<?> a, Statistics<?> b) {
        a.mergeStatistics(b);
        return a;
    }

    public TableDef def() {
        return def;
    }

    public long rows() {
        return rows;
    }

    public List<RowGroup> rowGroups() {
        return rowGroups;
    }

    /**
     * How a derived column is computed from one source column, row by row: a function of a string (a test of a
     * column too wide for a dictionary, giving 1 or 0, or the number its leading digits spell), or a function of
     * an integer or date (the year of a date). {@code spec} describes it for generators that compute it elsewhere, such as on the device.
     */
    public record Derivation(String source, java.util.function.ToLongFunction<String> strings, java.util.function.LongUnaryOperator numbers, Object spec) {
    }

    private final Map<String, Derivation> derivations = new ConcurrentHashMap<>();

    /**
     * Declares the derived integer column {@code name}, with values in {@code [lo, hi]}: decoding it reads
     * {@code d.source()} and applies {@code d}. Declaring the same name again returns the first column.
     */
    public Column derive(String name, Derivation d, long lo, long hi) {
        if (def.has(name)) {
            throw new IllegalArgumentException(name + " is a column of " + def.name());
        }
        physical(d.source());
        boolean nulls = withNulls.contains(d.source());
        if (nulls) {
            hi = nullAbove(name, hi);
        }
        Column c = new Column(def.name(), name, SqlType.INTEGER, WireType.narrowest(lo, hi), lo, hi, null, nulls);
        Derivation prev = derivations.putIfAbsent(name, d);
        Column had = columns.putIfAbsent(name, c);
        if (prev != null && !prev.spec().equals(d.spec())) {
            throw new IllegalArgumentException("derived column " + name + " is declared twice, differently");
        }
        return had != null ? had : c;
    }

    private final Map<String, String> aliases = new ConcurrentHashMap<>();

    /**
     * Declares {@code name} as another name for column {@code source}, with its type, range and dictionary, so
     * that one table can play two parts in a plan (the supplier's nation and the customer's).
     */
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

    /**
     * True if column {@code name} (of the files, an alias or a derived column) may hold NULLs: its files mark
     * it optional, and their statistics count nulls in it or do not say. Reads no data.
     */
    public boolean mayBeNull(String name) {
        Derivation d = derivations.get(name);
        return withNulls.contains(d != null ? d.source() : sourceOf(name));
    }

    private static PageDecoder.Codec codec(CompressionCodecName c, Path f) {
        try {
            return PageDecoder.Codec.of(c);
        } catch (UnsupportedOperationException e) {
            throw new UnsupportedOperationException("codec " + c + " in " + f);
        }
    }

    /** The column of the files that {@code name} reads: itself, or the source of an alias. */
    public String sourceOf(String name) {
        return aliases.getOrDefault(name, name);
    }

    /** How {@code name} is derived, or null for a column of the files. */
    public Derivation derivation(String name) {
        return derivations.get(name);
    }

    /** Tables with at most this many rows keep every string column as dictionary codes. */
    public static final long WIDE_ROWS = 1 << 16;
    /**
     * Tables with at most this many rows may carry or group by a wide string column, as dictionary codes read
     * from every value at prepare (TPC-DS's item at SF10 and SF100); tests of it still run on 0/1 columns.
     */
    public static final long CODED_WIDE_ROWS = 1 << 18;

    /**
     * True if string column {@code name} of a table of more than {@link #WIDE_ROWS} rows is stored without a
     * dictionary in some row group: its values are mostly distinct (names, comments), so it is read through
     * predicates on it, not as dictionary codes.
     */
    public boolean wideString(String name) {
        if (!def.has(name) || def.column(name).type().kind() != SqlType.Kind.STRING || rows() <= WIDE_ROWS) {
            return false;
        }
        for (RowGroup rg : rowGroups) {
            if (!rg.chunks().get(name).dictionary()) {
                return true;
            }
        }
        return false;
    }

    /** Uncompressed bytes of column {@code name} in row group {@code rg}. */
    public long rawBytes(RowGroup rg, String name) {
        return rg.chunks().get(name).rawSize();
    }

    /** A file of the table and its rows. */
    public record FileRows(Path file, long rows) {
    }

    /** The table's files in order, with their rows. */
    public List<FileRows> files() {
        java.util.LinkedHashMap<Path, Long> m = new java.util.LinkedHashMap<>();
        rowGroups.forEach(rg -> m.merge(rg.file(), (long) rg.rows(), Long::sum));
        List<FileRows> out = new ArrayList<>();
        m.forEach((f, n) -> out.add(new FileRows(f, n)));
        return out;
    }

    /** The position of top-level column {@code name} in the files' schema. */
    public int fieldIndex(String name) {
        int i = fieldOrder.indexOf(sourceOf(name));
        if (i < 0) {
            throw new IllegalArgumentException("no column " + name + " in the files of " + def.name());
        }
        return i;
    }

    /** The Parquet physical type of {@code name}. */
    public PrimitiveTypeName physical(String name) {
        PrimitiveTypeName p = physical.get(sourceOf(name));
        if (p == null) {
            throw new IllegalArgumentException("no column " + name + " in the files of " + def.name());
        }
        return p;
    }

    /** Consecutive row groups, each run at most {@code maxRows} rows (a single larger row group is its own run). */
    public List<List<RowGroup>> batches(int maxRows) {
        List<List<RowGroup>> out = new ArrayList<>();
        List<RowGroup> cur = new ArrayList<>();
        long curRows = 0;
        for (RowGroup rg : rowGroups) {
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
     * The device form of {@code name}: its value range from the statistics (scaled for decimals) and the
     * narrowest wire width that holds it. A string column's dictionary is filled from every row group's
     * dictionary page (or values) and frozen. Computed once per column.
     */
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
        PrimitiveTypeName p = physical.get(name);
        if (p == null) {
            throw new IllegalArgumentException("no column " + name + " in the files of " + def.name());
        }
        Statistics<?> s = noStats.contains(name) ? null : stats.get(name);
        long lo;
        long hi;
        Dictionary dict = null;
        switch (type.kind()) {
            case INTEGER, DATE -> {
                if (p != PrimitiveTypeName.INT32 && p != PrimitiveTypeName.INT64) {
                    throw new UnsupportedOperationException(name + ": " + type + " stored as " + p);
                }
                if (s != null) {
                    lo = ((Number) s.genericGetMin()).longValue();
                    hi = ((Number) s.genericGetMax()).longValue();
                } else {
                    lo = Integer.MIN_VALUE;
                    hi = Integer.MAX_VALUE;
                }
            }
            case DECIMAL -> {
                if (p == PrimitiveTypeName.DOUBLE) {
                    if (s != null) {
                        lo = scaled((Double) s.genericGetMin(), type.scale(), RoundingMode.FLOOR);
                        hi = scaled((Double) s.genericGetMax(), type.scale(), RoundingMode.CEILING);
                    } else {
                        lo = Long.MIN_VALUE;
                        hi = Long.MAX_VALUE;
                    }
                } else {
                    long mul = decimalMul(name);
                    if (s != null) {
                        lo = rescaled(name, unscaled(s.genericGetMin()), mul, true);
                        hi = rescaled(name, unscaled(s.genericGetMax()), mul, false);
                    } else if (p == PrimitiveTypeName.INT32) {
                        lo = rescaled(name, java.math.BigInteger.valueOf(Integer.MIN_VALUE), mul, true);
                        hi = rescaled(name, java.math.BigInteger.valueOf(Integer.MAX_VALUE), mul, false);
                    } else {
                        // Long.MIN_VALUE marks an overflow while decoding, so it is never a value.
                        lo = Long.MIN_VALUE + 1;
                        hi = Long.MAX_VALUE;
                    }
                }
            }
            case STRING -> {
                if (p != PrimitiveTypeName.BINARY) {
                    throw new UnsupportedOperationException(name + ": string stored as " + p);
                }
                dict = new Dictionary();
                fillDictionary(name, dict);
                dict.freeze();
                lo = 0;
                hi = Math.max(0, dict.size() - 1);
                if (withNulls.contains(name)) {
                    // NULL is the code after the last string.
                    hi = dict.size() - 1;
                }
            }
            default -> throw new IllegalStateException();
        }
        boolean nulls = withNulls.contains(name);
        if (nulls) {
            hi = nullAbove(name, hi);
            if (type.kind() != SqlType.Kind.DECIMAL && hi > Integer.MAX_VALUE
                    && !(hi == Narrow.HIGH_NULL && lo > Integer.MIN_VALUE && type.kind() != SqlType.Kind.STRING)) {
                // Integers decode through 32 bits. A NULL of 2^31 passes through them as Integer.MIN_VALUE
                // (Narrow.HIGH_NULL), which works only where that is not a value of the column.
                throw new UnsupportedOperationException(name + " has nulls and values from the 32-bit minimum to the 32-bit maximum (or no statistics): no value is left for NULL");
            }
        }
        return new Column(def.name(), name, type, WireType.narrowest(lo, hi), lo, hi, dict, nulls);
    }

    /** The stored NULL of a nullable column whose largest value is {@code hi}: one above it. */
    private static long nullAbove(String name, long hi) {
        if (hi == Long.MAX_VALUE) {
            throw new UnsupportedOperationException(name + " has nulls and values up to the 64-bit maximum: no value is left for NULL");
        }
        return hi + 1;
    }

    /**
     * How column {@code name}'s unscaled file values reach its declared scale: a power of ten to multiply by, or
     * its negative to divide by exactly (see {@link Narrow#rescale}). Refuses a decimal column the files do not
     * store as a Parquet DECIMAL.
     */
    long decimalMul(String name) {
        PrimitiveTypeName p = physical.get(name);
        Integer fs = fileScale.get(name);
        int ts = def.column(name).type().scale();
        if (fs == null) {
            throw new UnsupportedOperationException(def.name() + "." + name + ": DECIMAL stored as " + p + " without a DECIMAL annotation");
        }
        if (p != PrimitiveTypeName.INT32 && p != PrimitiveTypeName.INT64 && p != PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY && p != PrimitiveTypeName.BINARY) {
            throw new UnsupportedOperationException(def.name() + "." + name + ": DECIMAL stored as " + p);
        }
        if (Math.abs(ts - fs) > 18) {
            throw new UnsupportedOperationException(def.name() + "." + name + " is stored at scale " + fs + ", too far from its declared scale " + ts);
        }
        long m = 1;
        for (int i = Math.min(fs, ts); i < Math.max(fs, ts); i++) {
            m *= 10;
        }
        // A finer file scale: each value must divide exactly, or the decode fails.
        return fs > ts ? -m : m;
    }

    /** The unscaled value of a DECIMAL statistic: an Integer, a Long, or big-endian two's complement bytes. */
    private static java.math.BigInteger unscaled(Object v) {
        if (v instanceof Binary b) {
            byte[] bytes = b.getBytes();
            return bytes.length == 0 ? java.math.BigInteger.ZERO : new java.math.BigInteger(bytes);
        }
        return java.math.BigInteger.valueOf(((Number) v).longValue());
    }

    /** A statistic brought to the declared scale, rounded outwards ({@code floor} for a minimum) where it divides. */
    private long rescaled(String name, java.math.BigInteger v, long factor, boolean floor) {
        java.math.BigInteger f = java.math.BigInteger.valueOf(Math.abs(factor));
        java.math.BigInteger x;
        if (factor > 0) {
            x = v.multiply(f);
        } else {
            java.math.BigInteger[] qr = v.divideAndRemainder(f);
            x = qr[0];
            if (qr[1].signum() != 0 && (floor ? qr[1].signum() < 0 : qr[1].signum() > 0)) {
                x = x.add(java.math.BigInteger.valueOf(floor ? -1 : 1));
            }
        }
        if (x.bitLength() > 63 || x.longValue() == Long.MIN_VALUE) {
            throw new UnsupportedOperationException(def.name() + "." + name + ": statistics value " + v + " does not fit 64 bits at the declared scale");
        }
        return x.longValue();
    }

    /** The decoder type of decimal column {@code name}, which the files store as a Parquet DECIMAL. */
    private PageDecoder.Type decimalType(String name) {
        return switch (physical.get(name)) {
            case INT32 -> PageDecoder.Type.DEC32;
            case INT64 -> PageDecoder.Type.DEC64;
            default -> PageDecoder.Type.DECBYTES;
        };
    }

    private static long[] longs(int n) {
        long[] a = LONGS.get();
        if (a.length < n) {
            a = new long[n];
            LONGS.set(a);
        }
        return a;
    }

    private static long scaled(double v, int scale, RoundingMode mode) {
        return new BigDecimal(v).movePointRight(scale).setScale(0, mode).longValueExact();
    }

    private void fillDictionary(String name, Dictionary dict) {
        PageDecoder dec = DECODER.get();
        try {
            for (RowGroup rg : rowGroups) {
                Chunk c = rg.chunks().get(name);
                int size = Math.toIntExact(c.dictionary() ? c.firstDataPage() - c.start() : c.size());
                dec.optional = c.optional();
                dec.strings(channel(rg.file()), c.start(), size, c.codec(), rg.rows(), dict::add);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static FileChannel channel(Path f) {
        return CHANNELS.computeIfAbsent(f, p -> {
            try {
                return FileChannel.open(p, StandardOpenOption.READ);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    private static int[] ints(int n) {
        int[] a = INTS.get();
        if (a.length < n) {
            a = new int[n];
            INTS.set(a);
        }
        return a;
    }

    /** Marks for the null rows of a decode of nullable {@code c}, or null if {@code c} has none. */
    private static boolean[] nulls(Column c, int n) {
        if (!c.nullable()) {
            return null;
        }
        boolean[] a = NULLS.get();
        if (a.length < n) {
            a = new boolean[n];
            NULLS.set(a);
        }
        return a;
    }

    private static double[] doubles(int n) {
        double[] a = DOUBLES.get();
        if (a.length < n) {
            a = new double[n];
            DOUBLES.set(a);
        }
        return a;
    }

    /**
     * Decodes column {@code c} of row group {@code rg} into {@code dst} at row {@code off}, as device values of
     * the column's wire width. Every value is checked: within the column's range, and for decimals exact at the
     * column's scale. A value that fails is an error, never a silent rounding.
     */
    public void decode(RowGroup rg, Column c, TornadoNativeArray dst, int off) {
        decode(rg, c, dst, off, null);
    }

    /**
     * As {@link #decode(RowGroup, Column, TornadoNativeArray, int)}, for the rows set in {@code sel} (a bit per
     * row of the table, row {@code off} the row group's first; null for every row). Other rows of {@code dst}
     * keep their values; a row group with no row set is not read at all.
     */
    public void decode(RowGroup rg, Column c, TornadoNativeArray dst, int off, long[] sel) {
        if (sel != null && !Narrow.any(sel, off, rg.rows())) {
            return;
        }
        try {
            decodeChecked(rg, c, dst, off, sel);
        } catch (IllegalStateException e) {
            // Where the value is, to tell a bad file from a bad decode.
            throw new IllegalStateException(e.getMessage() + " (" + rg.file().getFileName() + ", row group " + rg.index() + ")", e);
        }
    }

    private void decodeChecked(RowGroup rg, Column c, TornadoNativeArray dst, int off, long[] sel) {
        Derivation d = derivations.get(c.name());
        if (d != null) {
            decodeDerived(rg, c, d, dst, off, sel);
            return;
        }
        String src = aliases.get(c.name());
        if (src != null) {
            decodeChecked(rg, column(src), dst, off, sel);
            return;
        }
        Chunk ch = rg.chunks().get(c.name());
        PageDecoder dec = DECODER.get();
        int n = rg.rows();
        MemorySegment seg = dst.getSegment();
        WireType w = c.wire();
        dec.sel = sel;
        dec.selFrom = off;
        try {
            switch (c.type().kind()) {
                case INTEGER, DATE -> {
                    int[] v = ints(n);
                    PageDecoder.Type t = physical.get(c.name()) == PrimitiveTypeName.INT64 ? PageDecoder.Type.INT64 : PageDecoder.Type.INT32;
                    boolean[] nl = nulls(c, n);
                    dec.optional = ch.optional();
                    dec.nulls = nl;
                    if (sel == null && nl == null) {
                        dec.direct = c;
                        dec.directSeg = seg;
                        dec.directOff = off;
                    }
                    dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), t, n, v, null);
                    if (dec.direct != null) {
                        break;
                    }
                    if (nl != null) {
                        for (int i = 0; i < n; i++) {
                            if (nl[i]) {
                                v[i] = (int) c.nullValue();
                            }
                        }
                    }
                    if (sel != null) {
                        Narrow.selected(c, v, null, true, n, seg, off, sel);
                    } else {
                        Narrow.ints(c, v, n, seg, off);
                    }
                }
                case DECIMAL -> {
                    if (physical.get(c.name()) != PrimitiveTypeName.DOUBLE) {
                        long[] v = longs(n);
                        long mul = decimalMul(c.name());
                        boolean[] nl = nulls(c, n);
                        dec.optional = ch.optional();
                        dec.nulls = nl;
                        dec.longs = v;
                        dec.fixedLen = fixedLen.getOrDefault(c.name(), 0);
                        dec.decMul = mul;
                        if (sel == null && nl == null) {
                            dec.direct = c;
                            dec.directSeg = seg;
                            dec.directOff = off;
                        }
                        dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), decimalType(c.name()), n, null, null);
                        if (dec.direct == null) {
                            Narrow.selectedLongs(c, v, nl, n, mul, seg, off, sel);
                        }
                        break;
                    }
                    double[] v = doubles(n);
                    boolean[] nl = nulls(c, n);
                    dec.optional = ch.optional();
                    dec.nulls = nl;
                    if (sel == null && nl == null) {
                        dec.direct = c;
                        dec.directSeg = seg;
                        dec.directOff = off;
                    }
                    dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), PageDecoder.Type.DOUBLE, n, null, v);
                    if (dec.direct != null) {
                        break;
                    }
                    if (nl != null) {
                        // NULL's stored value, written so that scaling gives it back exactly.
                        double nv = c.nullValue() / Math.pow(10, c.type().scale());
                        for (int i = 0; i < n; i++) {
                            if (nl[i]) {
                                v[i] = nv;
                            }
                        }
                    }
                    if (sel != null) {
                        Narrow.selected(c, null, v, true, n, seg, off, sel);
                    } else {
                        Narrow.decimals(c, v, n, seg, off);
                    }
                }
                case STRING -> {
                    int[] v = ints(n);
                    dec.code = c.dictionary()::lookup;
                    boolean[] nl = nulls(c, n);
                    dec.optional = ch.optional();
                    dec.nulls = nl;
                    if (sel == null && nl == null) {
                        dec.direct = c;
                        dec.directSeg = seg;
                        dec.directOff = off;
                    }
                    dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), PageDecoder.Type.STRING, n, v, null);
                    if (dec.direct != null) {
                        break;
                    }
                    if (nl != null) {
                        for (int i = 0; i < n; i++) {
                            if (nl[i]) {
                                v[i] = (int) c.nullValue();
                            }
                        }
                    }
                    if (sel != null) {
                        Narrow.selected(c, v, null, false, n, seg, off, sel);
                    } else {
                        Narrow.store(w, v, n, seg, off);
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            dec.sel = null;
            dec.direct = null;
            dec.directSeg = null;
            dec.longs = null;
            dec.decMul = 1;
        }
    }

    /**
     * The values of column {@code name} in row group {@code rg} at rows {@code at}, as Java values: {@code Long}
     * for integers, {@code LocalDate} for dates, {@code BigDecimal} (exact at the column's scale) for decimals and
     * {@code String} for strings. Reads without a dictionary, for the few rows a result looks up.
     */
    public Object[] values(RowGroup rg, String name, int[] at) {
        Chunk ch = rg.chunks().get(name);
        PageDecoder dec = DECODER.get();
        SqlType type = def.column(name).type();
        int n = rg.rows();
        Object[] out = new Object[at.length];
        boolean[] nl = withNulls.contains(name) ? new boolean[n] : null;
        dec.nulls = nl;
        long[] want = new long[(n + 63) >>> 6];
        for (int r : at) {
            want[r >>> 6] |= 1L << (r & 63);
        }
        dec.sel = want;
        dec.selFrom = 0;
        try {
            switch (type.kind()) {
                case INTEGER, DATE -> {
                    int[] v = new int[n];
                    PageDecoder.Type t = physical(name) == PrimitiveTypeName.INT64 ? PageDecoder.Type.INT64 : PageDecoder.Type.INT32;
                    dec.optional = ch.optional();
                    dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), t, n, v, null);
                    for (int i = 0; i < at.length; i++) {
                        if (nl != null && nl[at[i]]) {
                            continue;
                        }
                        long x = v[at[i]];
                        out[i] = type.kind() == SqlType.Kind.DATE ? (Object) java.time.LocalDate.ofEpochDay(x) : (Object) x;
                    }
                }
                case DECIMAL -> {
                    if (physical(name) != PrimitiveTypeName.DOUBLE) {
                        long[] v = new long[n];
                        decimalMul(name);
                        int fs = fileScale.get(name);
                        dec.optional = ch.optional();
                        dec.longs = v;
                        dec.fixedLen = fixedLen.getOrDefault(name, 0);
                        dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), decimalType(name), n, null, null);
                        for (int i = 0; i < at.length; i++) {
                            if (nl != null && nl[at[i]]) {
                                continue;
                            }
                            BigDecimal x = BigDecimal.valueOf(v[at[i]], fs);
                            try {
                                out[i] = x.setScale(type.scale());
                            } catch (ArithmeticException e) {
                                throw new IllegalStateException(def.name() + "." + name + " value " + x + " is not exact at scale " + type.scale());
                            }
                        }
                        break;
                    }
                    double[] v = new double[n];
                    dec.optional = ch.optional();
                    dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), PageDecoder.Type.DOUBLE, n, null, v);
                    double pow = Math.pow(10, type.scale());
                    for (int i = 0; i < at.length; i++) {
                        if (nl != null && nl[at[i]]) {
                            continue;
                        }
                        double d = v[at[i]];
                        long x = Math.round(d * pow);
                        if (x / pow != d) {
                            throw new IllegalStateException(def.name() + "." + name + " value " + d + " is not exact at scale " + type.scale());
                        }
                        out[i] = BigDecimal.valueOf(x, type.scale());
                    }
                }
                case STRING -> {
                    int[] v = new int[n];
                    List<String> seen = new ArrayList<>();
                    dec.code = s -> {
                        seen.add(s);
                        return seen.size() - 1;
                    };
                    dec.optional = ch.optional();
                    dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), PageDecoder.Type.STRING, n, v, null);
                    for (int i = 0; i < at.length; i++) {
                        out[i] = nl != null && nl[at[i]] ? null : seen.get(v[at[i]]);
                    }
                }
                default -> throw new IllegalStateException();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            dec.sel = null;
            dec.longs = null;
        }
        return out;
    }

    private void decodeDerived(RowGroup rg, Column c, Derivation d, TornadoNativeArray dst, int off, long[] sel) {
        Chunk ch = rg.chunks().get(d.source());
        PageDecoder dec = DECODER.get();
        int n = rg.rows();
        MemorySegment seg = dst.getSegment();
        WireType w = c.wire();
        int[] v = ints(n);
        boolean[] nl = withNulls.contains(d.source()) ? nulls(c, n) : null;
        dec.nulls = nl;
        try {
            if (d.strings() != null) {
                // Each distinct string (a dictionary entry, or each value of a plain chunk) is tested once.
                dec.code = s -> Math.toIntExact(d.strings().applyAsLong(s));
                dec.optional = ch.optional();
                dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), PageDecoder.Type.STRING, n, v, null);
            } else {
                PageDecoder.Type t = physical(d.source()) == PrimitiveTypeName.INT64 ? PageDecoder.Type.INT64 : PageDecoder.Type.INT32;
                dec.optional = ch.optional();
                dec.decode(channel(rg.file()), ch.start(), Math.toIntExact(ch.size()), ch.codec(), t, n, v, null);
            }
            for (int i = 0; i < n; i++) {
                long r = (long) off + i;
                if (sel != null && (sel[(int) (r >>> 6)] >>> (r & 63) & 1) == 0) {
                    continue;
                }
                long x = nl != null && nl[i] ? c.nullValue() : d.strings() != null ? v[i] : d.numbers().applyAsLong(v[i]);
                if (x < c.lo() || x > c.hi()) {
                    throw outOfRange(c, x);
                }
                w.set(seg, (long) off + i, x);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static IllegalStateException outOfRange(Column c, long x) {
        return new IllegalStateException(c.table() + "." + c.name() + " value " + x + " is outside its statistics' range [" + c.lo() + ", " + c.hi() + "]");
    }
}
