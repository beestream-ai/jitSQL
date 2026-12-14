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
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;

import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.DataPageHeaderV2;
import org.apache.parquet.format.Encoding;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.Util;
import org.xerial.snappy.Snappy;

import java.nio.charset.StandardCharsets;
import java.util.function.ToIntFunction;

/**
 * Decodes one column chunk of a flat column straight from its pages, required or optional (definition levels
 * mark the null rows in {@link #nulls}): page headers,
 * Snappy, ZSTD, GZIP, LZ4_RAW or no compression ({@link Codec}), PLAIN dictionary pages, and PLAIN or dictionary (RLE/bit-packed hybrid) data
 * pages, v1 or v2. Values land in a plain {@code int[]} or {@code double[]} of the row group's length,
 * which the caller bulk-copies into the device staging arrays. Not thread-safe: one per thread.
 */
public final class PageDecoder {
    public enum Type {
        /** INT32 into ints. */
        INT32,
        /** INT64 into ints; every value must fit 32 bits. */
        INT64,
        DOUBLE,
        /** A DECIMAL stored as INT32, unscaled, into {@link #longs}. */
        DEC32,
        /** A DECIMAL stored as INT64, unscaled, into {@link #longs}. */
        DEC64,
        /**
         * A DECIMAL stored as big-endian two's complement bytes, unscaled, into {@link #longs}:
         * {@link #fixedLen} bytes each (FIXED_LEN_BYTE_ARRAY), or length-prefixed when it is 0 (BINARY). Every
         * value must fit 64 bits.
         */
        DECBYTES,
        /** First byte of each string into ints. */
        FIRST_BYTE,
        /** Each string mapped through {@link #code} into ints. */
        STRING
    }

    /** Where {@link Type#DEC32}, {@link Type#DEC64} and {@link Type#DECBYTES} decodes put their values; set before each. */
    public long[] longs;
    /** The byte length of a {@link Type#DECBYTES} value, or 0 for length-prefixed values; set before each decode. */
    public int fixedLen;
    /**
     * How a decimal's unscaled file value reaches its column's scale, for decodes through {@link #direct}: a
     * power of ten to multiply by, or its negative to divide by exactly (1 when the scales agree). Set before
     * each decode.
     */
    public long decMul = 1;

    /** Maps string values to ints for {@link Type#STRING}; set before each decode. */
    public ToIntFunction<String> code;

    /**
     * The column is optional in the file: its data pages carry definition levels, and hold values only for the
     * rows that are not null. Set before each decode.
     */
    public boolean optional;
    /**
     * Where a decode marks its null rows ({@code nulls[row]} true, the value left 0), or null if the column must
     * have none: a null is then an error. Set before each decode.
     */
    public boolean[] nulls;
    /**
     * Rows wanted, a bit per row of the table with the chunk's first row at {@link #selFrom}, or null for every
     * row. A data page with no wanted row is skipped without uncompressing it, its values left as they are. Set
     * before each decode.
     */
    public long[] sel;
    /** The table row of the chunk's first row, for {@link #sel}. */
    public long selFrom;
    /**
     * When set, a decode writes the values itself, checked and narrowed to this column's width, into
     * {@link #directSeg} from row {@link #directOff}, and leaves {@code ints} and {@code doubles} as scratch.
     * A dictionary's entries are then converted once, not every row's value. Only for a column with no nulls
     * and every row wanted. Set before each decode.
     */
    public ai.beestream.jitsql.columnar.Column direct;
    public java.lang.foreign.MemorySegment directSeg;
    public long directOff;
    /** {@link #direct}'s dictionary entries, converted; {@link #BAD} where an entry does not fit the column. */
    private long[] dictNarrow = new long[1 << 10];
    /** True if some entry of {@link #dictNarrow} is {@link #BAD}. */
    private boolean dictBad;
    private byte[] out8 = new byte[1 << 12];
    private short[] out16 = new short[1 << 12];
    private int[] out32 = new int[1 << 12];
    private long[] out64 = new long[1 << 12];
    /** Rows of the data page being decoded, nulls included. */
    private int pageRows;
    private static final long BAD = Long.MIN_VALUE;
    private int[] defs = new int[1 << 16];
    private byte[] chunk = new byte[1 << 20];
    private byte[] page = new byte[1 << 20];
    private int[] ids = new int[1 << 16];
    private int[] dictInt = new int[1 << 10];
    private double[] dictDouble = new double[1 << 10];
    private long[] dictLong = new long[1 << 10];
    private int dictSize;

    /** Column chunk bytes {@code [start, start + size)} of {@code ch}, decoded into {@code ints} or {@code doubles}. */
    public void decode(FileChannel ch, long start, int size, Codec codec, Type type, int rows, int[] ints, double[] doubles)
            throws IOException {
        if (chunk.length < size) {
            chunk = new byte[size + (size >> 2)];
        }
        ByteBuffer bb = ByteBuffer.wrap(chunk, 0, size);
        long pos = start;
        while (bb.hasRemaining()) {
            int n = ch.read(bb, pos);
            if (n < 0) {
                throw new IOException("short read at " + pos);
            }
            pos += n;
        }
        Cursor in = new Cursor(chunk, 0, size);
        dictSize = -1;
        int row = 0;
        if (nulls != null) {
            java.util.Arrays.fill(nulls, 0, rows, false);
        }
        while (in.pos < size && row < rows) {
            PageHeader h = Util.readPageHeader(in);
            int csize = h.getCompressed_page_size();
            int usize = h.getUncompressed_page_size();
            int body = in.pos;
            in.pos += csize;
            switch (h.getType()) {
                case DICTIONARY_PAGE -> {
                    byte[] d = uncompress(body, csize, usize, codec, 0);
                    readDictionary(d, usize, h.getDictionary_page_header().getNum_values(), type);
                    if (direct != null) {
                        narrowDictionary(dictSize, type);
                    }
                }
                case DATA_PAGE -> {
                    DataPageHeader dh = h.getData_page_header();
                    pageRows = dh.getNum_values();
                    if (sel != null && !Narrow.any(sel, selFrom + row, dh.getNum_values())) {
                        row += dh.getNum_values();
                        continue;
                    }
                    byte[] d = uncompress(body, csize, usize, codec, 0);
                    // A flat column: no repetition levels; definition levels, length first, only if it is optional.
                    int n = dh.getNum_values();
                    if (optional) {
                        int levels = (d[0] & 0xFF) | (d[1] & 0xFF) << 8 | (d[2] & 0xFF) << 16 | (d[3] & 0xFF) << 24;
                        int present = levels(d, 4, 4 + levels, n);
                        int off = 4 + levels;
                        if (direct != null) {
                            noNulls(present, n);
                            direct(d, off, usize - off, dh.getEncoding(), n, type, row, ints, doubles);
                        } else {
                            values(d, off, usize - off, dh.getEncoding(), present, type, row, ints, doubles);
                            spread(row, n, present, ints, doubles);
                        }
                    } else if (direct != null) {
                        direct(d, 0, usize, dh.getEncoding(), n, type, row, ints, doubles);
                    } else {
                        values(d, 0, usize, dh.getEncoding(), n, type, row, ints, doubles);
                    }
                    row += n;
                }
                case DATA_PAGE_V2 -> {
                    DataPageHeaderV2 dh = h.getData_page_header_v2();
                    int n = dh.getNum_values();
                    pageRows = n;
                    if (sel != null && !Narrow.any(sel, selFrom + row, n)) {
                        row += n;
                        continue;
                    }
                    int present = n;
                    if (dh.getDefinition_levels_byte_length() > 0) {
                        int at = body + dh.getRepetition_levels_byte_length();
                        present = levels(chunk, at, at + dh.getDefinition_levels_byte_length(), n);
                    } else if (dh.getNum_nulls() != 0) {
                        throw new IllegalStateException(dh.getNum_nulls() + " nulls in a page without definition levels");
                    }
                    int levels = dh.getRepetition_levels_byte_length() + dh.getDefinition_levels_byte_length();
                    byte[] d;
                    int off;
                    int len = usize - levels;
                    if (dh.isIs_compressed() && codec != Codec.UNCOMPRESSED) {
                        ensurePage(len);
                        codec.uncompress(chunk, body + levels, csize - levels, page, 0, len);
                        d = page;
                        off = 0;
                    } else {
                        d = chunk;
                        off = body + levels;
                    }
                    if (direct != null) {
                        noNulls(present, n);
                        direct(d, off, len, dh.getEncoding(), n, type, row, ints, doubles);
                    } else {
                        values(d, off, len, dh.getEncoding(), present, type, row, ints, doubles);
                        if (present < n) {
                            spread(row, n, present, ints, doubles);
                        }
                    }
                    row += n;
                }
                default -> {
                    // index pages and others carry no values
                }
            }
        }
        if (row != rows) {
            throw new IllegalStateException("decoded " + row + " of " + rows + " rows");
        }
    }

    /**
     * Passes every distinct string of a column chunk to {@code sink}: the entries of its dictionary page when the
     * chunk has one (then only {@code [start, start + size)} up to the first data page needs to be read), else
     * every value of its data pages.
     */
    public void strings(FileChannel ch, long start, int size, Codec codec, int rows, java.util.function.Consumer<String> sink) throws IOException {
        if (chunk.length < size) {
            chunk = new byte[size + (size >> 2)];
        }
        ByteBuffer bb = ByteBuffer.wrap(chunk, 0, size);
        long pos = start;
        while (bb.hasRemaining()) {
            int n = ch.read(bb, pos);
            if (n < 0) {
                throw new IOException("short read at " + pos);
            }
            pos += n;
        }
        Cursor in = new Cursor(chunk, 0, size);
        PageHeader h = Util.readPageHeader(in);
        if (h.getType() == org.apache.parquet.format.PageType.DICTIONARY_PAGE) {
            int csize = h.getCompressed_page_size();
            int usize = h.getUncompressed_page_size();
            byte[] d = uncompress(in.pos, csize, usize, codec, 0);
            int n = h.getDictionary_page_header().getNum_values();
            int p = 0;
            for (int i = 0; i < n; i++) {
                int l = (d[p] & 0xFF) | (d[p + 1] & 0xFF) << 8 | (d[p + 2] & 0xFF) << 16 | (d[p + 3] & 0xFF) << 24;
                sink.accept(new String(d, p + 4, l, StandardCharsets.UTF_8));
                p += 4 + l;
            }
            return;
        }
        // No dictionary: every value, through the full decoder.
        ToIntFunction<String> saved = code;
        boolean[] savedNulls = nulls;
        code = s -> {
            sink.accept(s);
            return 0;
        };
        nulls = new boolean[rows];
        try {
            decode(ch, start, size, codec, Type.STRING, rows, new int[rows], null);
        } finally {
            code = saved;
            nulls = savedNulls;
        }
    }

    /**
     * Reads the definition levels of {@code n} rows from {@code d[p, end)} (bit width 1, RLE/bit-packed hybrid)
     * into {@link #defs}: 1 for a value, 0 for a null. Returns the number of values.
     */
    private int levels(byte[] d, int p, int end, int n) {
        // Most optional columns hold no nulls: their levels are one RLE run of 1s, which needs no expanding.
        if (p < end) {
            int h = 0;
            int shift = 0;
            int q = p;
            int b;
            do {
                b = d[q++] & 0xFF;
                h |= (b & 0x7F) << shift;
                shift += 7;
            } while ((b & 0x80) != 0 && shift < 35);
            if ((h & 1) == 0 && (h >>> 1) >= n && q < end && d[q] == 1) {
                return n;
            }
        }
        if (defs.length < n) {
            defs = new int[n];
        }
        hybrid(d, p, end, 1, n, defs);
        int present = 0;
        for (int i = 0; i < n; i++) {
            present += defs[i];
        }
        return present;
    }

    /**
     * Moves the {@code present} values decoded at {@code [row, row + present)} to their rows in
     * {@code [row, row + n)}, by the levels in {@link #defs}, and marks the others null.
     */
    private void spread(int row, int n, int present, int[] ints, double[] doubles) {
        if (present == n) {
            return;
        }
        if (nulls == null) {
            throw new IllegalStateException("a null in a column whose statistics say it has none");
        }
        int j = row + present - 1;
        for (int i = n - 1; i >= 0; i--) {
            int at = row + i;
            if (defs[i] != 0) {
                if (ints != null) {
                    ints[at] = ints[j];
                } else if (doubles != null) {
                    doubles[at] = doubles[j];
                } else {
                    longs[at] = longs[j];
                }
                j--;
                nulls[at] = false;
            } else {
                if (ints != null) {
                    ints[at] = 0;
                } else if (doubles != null) {
                    doubles[at] = 0;
                } else {
                    longs[at] = 0;
                }
                nulls[at] = true;
            }
        }
    }

    private void ensurePage(int n) {
        if (page.length < n) {
            page = new byte[n + (n >> 2)];
        }
    }

    /** Returns the page body uncompressed, in {@code page} (copied there when not compressed, to keep offsets simple). */
    private byte[] uncompress(int off, int csize, int usize, Codec codec, int dst) throws IOException {
        ensurePage(dst + usize);
        if (codec == Codec.UNCOMPRESSED) {
            System.arraycopy(chunk, off, page, dst, usize);
        } else {
            codec.uncompress(chunk, off, csize, page, dst, usize);
        }
        return page;
    }

    /** The page compressions the decoder reads. */
    public enum Codec {
        UNCOMPRESSED, SNAPPY, ZSTD, GZIP, LZ4_RAW;

        // One decompressor per thread: building one sets up tables that cost more than a small page.
        private static final ThreadLocal<io.airlift.compress.zstd.ZstdDecompressor> ZSTD_DECOMPRESSOR =
                ThreadLocal.withInitial(io.airlift.compress.zstd.ZstdDecompressor::new);
        private static final ThreadLocal<io.airlift.compress.lz4.Lz4Decompressor> LZ4_DECOMPRESSOR =
                ThreadLocal.withInitial(io.airlift.compress.lz4.Lz4Decompressor::new);

        /** The codec of a column chunk, or an exception for one the decoder does not read. */
        public static Codec of(org.apache.parquet.hadoop.metadata.CompressionCodecName c) {
            return switch (c) {
                case UNCOMPRESSED -> UNCOMPRESSED;
                case SNAPPY -> SNAPPY;
                case ZSTD -> ZSTD;
                case GZIP -> GZIP;
                case LZ4_RAW -> LZ4_RAW;
                default -> throw new UnsupportedOperationException("codec " + c);
            };
        }

        /** Uncompresses {@code len} bytes at {@code in[off..off+n)} into {@code out[dst..]}; fails if the size differs. */
        void uncompress(byte[] in, int off, int n, byte[] out, int dst, int len) throws IOException {
            int got = switch (this) {
                case UNCOMPRESSED -> {
                    System.arraycopy(in, off, out, dst, n);
                    yield n;
                }
                case SNAPPY -> Snappy.uncompress(in, off, n, out, dst);
                case ZSTD -> ZSTD_DECOMPRESSOR.get().decompress(in, off, n, out, dst, len);
                case LZ4_RAW -> LZ4_DECOMPRESSOR.get().decompress(in, off, n, out, dst, len);
                case GZIP -> gunzip(in, off, n, out, dst, len);
            };
            if (got != len) {
                throw new IOException(this + " page uncompressed to " + got + " bytes, not " + len);
            }
        }

        private static int gunzip(byte[] in, int off, int n, byte[] out, int dst, int len) throws IOException {
            try (var z = new java.util.zip.GZIPInputStream(new java.io.ByteArrayInputStream(in, off, n), 1 << 16)) {
                int got = 0;
                while (got < len) {
                    int r = z.read(out, dst + got, len - got);
                    if (r < 0) {
                        break;
                    }
                    got += r;
                }
                return got;
            }
        }
    }

    private static void noNulls(int present, int n) {
        if (present < n) {
            throw new IllegalStateException("a null in a column whose statistics say it has none");
        }
    }

    /** As {@link #values}, writing {@code n} checked, narrowed values straight to {@link #direct}'s rows. */
    private void direct(byte[] d, int off, int len, Encoding enc, int n, Type type, int row, int[] ints, double[] doubles) {
        ai.beestream.jitsql.columnar.Column c = direct;
        long at = directOff + row;
        java.lang.foreign.MemorySegment seg = directSeg;
        if (enc == Encoding.PLAIN) {
            values(d, off, len, enc, n, type, 0, ints, doubles);
            if (type == Type.DOUBLE) {
                Narrow.decimals(c, doubles, n, seg, at);
            } else if (decimal(type)) {
                Narrow.longs(c, longs, n, decMul, seg, at);
            } else if (type == Type.STRING) {
                Narrow.store(c.wire(), ints, n, seg, at);
            } else {
                Narrow.ints(c, ints, n, seg, at);
            }
            return;
        }
        if (enc != Encoding.PLAIN_DICTIONARY && enc != Encoding.RLE_DICTIONARY) {
            throw new UnsupportedOperationException("encoding " + enc);
        }
        if (dictSize < 0) {
            throw new IllegalStateException("dictionary page missing");
        }
        if (ids.length < n) {
            ids = new int[n];
        }
        hybrid(d, off + 1, off + len, d[off], n, ids);
        long[] dict = dictNarrow;
        int[] id = ids;
        if (dictBad) {
            for (int i = 0; i < n; i++) {
                if (dict[id[i]] == BAD) {
                    // The scalar path reports the value.
                    values(d, off, len, enc, n, type, 0, ints, doubles);
                    if (type == Type.DOUBLE) {
                        Narrow.decimals(c, doubles, n, seg, at);
                    } else if (decimal(type)) {
                        Narrow.longs(c, longs, n, decMul, seg, at);
                    } else {
                        Narrow.ints(c, ints, n, seg, at);
                    }
                    throw new IllegalStateException(c.table() + "." + c.name() + " dictionary value does not fit the column");
                }
            }
        }
        // Gather into a typed array, then one bulk copy: no per-value bounds checks on the segment.
        switch (c.wire()) {
            case I8 -> {
                if (out8.length < n) {
                    out8 = new byte[n];
                }
                byte[] o = out8;
                for (int i = 0; i < n; i++) {
                    o[i] = (byte) dict[id[i]];
                }
                java.lang.foreign.MemorySegment.copy(o, 0, seg, java.lang.foreign.ValueLayout.JAVA_BYTE, at, n);
            }
            case I16 -> {
                if (out16.length < n) {
                    out16 = new short[n];
                }
                short[] o = out16;
                for (int i = 0; i < n; i++) {
                    o[i] = (short) dict[id[i]];
                }
                java.lang.foreign.MemorySegment.copy(o, 0, seg, java.lang.foreign.ValueLayout.JAVA_SHORT_UNALIGNED, at * 2, n);
            }
            case I32 -> {
                if (out32.length < n) {
                    out32 = new int[n];
                }
                int[] o = out32;
                for (int i = 0; i < n; i++) {
                    o[i] = (int) dict[id[i]];
                }
                java.lang.foreign.MemorySegment.copy(o, 0, seg, java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED, at * 4, n);
            }
            case I64 -> {
                if (out64.length < n) {
                    out64 = new long[n];
                }
                long[] o = out64;
                for (int i = 0; i < n; i++) {
                    o[i] = dict[id[i]];
                }
                java.lang.foreign.MemorySegment.copy(o, 0, seg, java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED, at * 8, n);
            }
        }
    }

    /** Converts the dictionary just read for {@link #direct}: each entry checked and scaled once. */
    private void narrowDictionary(int n, Type type) {
        if (dictNarrow.length < n) {
            dictNarrow = new long[n];
        }
        ai.beestream.jitsql.columnar.Column c = direct;
        dictBad = false;
        long lo = c.lo();
        long hi = c.hi();
        if (type == Type.DOUBLE) {
            double pow = Math.pow(10, c.type().scale());
            for (int i = 0; i < n; i++) {
                double v = dictDouble[i];
                long x = Math.round(v * pow);
                dictNarrow[i] = x / pow != v || x < lo || x > hi ? BAD : x;
                dictBad |= dictNarrow[i] == BAD;
            }
        } else if (decimal(type)) {
            for (int i = 0; i < n; i++) {
                long x = Narrow.rescale(dictLong[i], decMul);
                dictNarrow[i] = x == BAD || x < lo || x > hi ? BAD : x;
                dictBad |= dictNarrow[i] == BAD;
            }
        } else {
            boolean check = type != Type.STRING;
            for (int i = 0; i < n; i++) {
                long x = dictInt[i];
                dictNarrow[i] = check && (x < lo || x > hi) ? BAD : x;
                dictBad |= dictNarrow[i] == BAD;
            }
        }
    }

    private void readDictionary(byte[] d, int len, int n, Type type) {
        dictSize = n;
        switch (type) {
            case DOUBLE -> {
                if (dictDouble.length < n) {
                    dictDouble = new double[n];
                }
                ByteBuffer.wrap(d, 0, len).order(ByteOrder.LITTLE_ENDIAN).asDoubleBuffer().get(dictDouble, 0, n);
            }
            case INT32 -> {
                if (dictInt.length < n) {
                    dictInt = new int[n];
                }
                ByteBuffer.wrap(d, 0, len).order(ByteOrder.LITTLE_ENDIAN).asIntBuffer().get(dictInt, 0, n);
            }
            case INT64 -> {
                if (dictInt.length < n) {
                    dictInt = new int[n];
                }
                ByteBuffer b = ByteBuffer.wrap(d, 0, len).order(ByteOrder.LITTLE_ENDIAN);
                for (int i = 0; i < n; i++) {
                    dictInt[i] = toInt(b.getLong(i * 8));
                }
            }
            case DEC32, DEC64, DECBYTES -> {
                if (dictLong.length < n) {
                    dictLong = new long[n];
                }
                decimals(d, 0, n, type, dictLong, 0);
            }
            case FIRST_BYTE, STRING -> {
                if (dictInt.length < n) {
                    dictInt = new int[n];
                }
                int p = 0;
                for (int i = 0; i < n; i++) {
                    int l = (d[p] & 0xFF) | (d[p + 1] & 0xFF) << 8 | (d[p + 2] & 0xFF) << 16 | (d[p + 3] & 0xFF) << 24;
                    dictInt[i] = stringValue(d, p + 4, l, type);
                    p += 4 + l;
                }
            }
        }
    }

    private int stringValue(byte[] d, int p, int l, Type type) {
        if (type == Type.FIRST_BYTE) {
            return l == 0 ? 0 : d[p];
        }
        return code.applyAsInt(new String(d, p, l, StandardCharsets.UTF_8));
    }

    static boolean decimal(Type t) {
        return t == Type.DEC32 || t == Type.DEC64 || t == Type.DECBYTES;
    }

    /** Reads {@code n} PLAIN unscaled decimals of {@code type} from {@code d} at {@code p} into {@code out} at {@code at}. */
    private void decimals(byte[] d, int p, int n, Type type, long[] out, int at) {
        switch (type) {
            case DEC32 -> {
                for (int i = 0; i < n; i++) {
                    out[at + i] = (int) INT_LE.get(d, p + i * 4);
                }
            }
            case DEC64 -> {
                for (int i = 0; i < n; i++) {
                    out[at + i] = (long) LONG_LE.get(d, p + i * 8);
                }
            }
            case DECBYTES -> {
                for (int i = 0; i < n; i++) {
                    int l = fixedLen;
                    if (l == 0) {
                        l = (d[p] & 0xFF) | (d[p + 1] & 0xFF) << 8 | (d[p + 2] & 0xFF) << 16 | (d[p + 3] & 0xFF) << 24;
                        p += 4;
                    }
                    out[at + i] = bigEndian(d, p, l);
                    p += l;
                }
            }
            default -> throw new IllegalStateException();
        }
    }

    /** The big-endian two's complement integer of {@code d[p, p + l)}, which must fit 64 bits. */
    static long bigEndian(byte[] d, int p, int l) {
        if (l == 0) {
            return 0;
        }
        int skip = Math.max(0, l - 8);
        // Bytes above the low eight must only repeat the sign of the rest.
        byte sign = d[p + skip] < 0 ? (byte) -1 : 0;
        for (int k = 0; k < skip; k++) {
            if (d[p + k] != sign) {
                throw new IllegalStateException("DECIMAL value of " + l + " bytes does not fit 64 bits");
            }
        }
        long v = d[p + skip];
        for (int k = skip + 1; k < l; k++) {
            v = v << 8 | (d[p + k] & 0xFF);
        }
        return v;
    }

    static int toInt(long v) {
        if (v < Integer.MIN_VALUE || v > Integer.MAX_VALUE) {
            throw new IllegalStateException("INT64 value " + v + " does not fit 32 bits");
        }
        return (int) v;
    }

    /** Decodes {@code n} values of one data page into the outputs at {@code row}; returns {@code n}. */
    private int values(byte[] d, int off, int len, Encoding enc, int n, Type type, int row, int[] ints, double[] doubles) {
        switch (enc) {
            case PLAIN -> {
                ByteBuffer b = ByteBuffer.wrap(d, off, len).order(ByteOrder.LITTLE_ENDIAN);
                switch (type) {
                    case DOUBLE -> b.slice().order(ByteOrder.LITTLE_ENDIAN).asDoubleBuffer().get(doubles, row, n);
                    case INT32 -> b.slice().order(ByteOrder.LITTLE_ENDIAN).asIntBuffer().get(ints, row, n);
                    case INT64 -> {
                        for (int i = 0; i < n; i++) {
                            ints[row + i] = toInt(b.getLong(off + i * 8));
                        }
                    }
                    case DEC32, DEC64, DECBYTES -> decimals(d, off, n, type, longs, row);
                    case FIRST_BYTE, STRING -> {
                        int p = off;
                        // With every row present, value i is row i: unwanted rows need no string.
                        long[] want = sel != null && n == pageRows ? sel : null;
                        for (int i = 0; i < n; i++) {
                            int l = (d[p] & 0xFF) | (d[p + 1] & 0xFF) << 8 | (d[p + 2] & 0xFF) << 16 | (d[p + 3] & 0xFF) << 24;
                            long r = selFrom + row + i;
                            ints[row + i] = want != null && (want[(int) (r >>> 6)] >>> (r & 63) & 1) == 0 ? 0 : stringValue(d, p + 4, l, type);
                            p += 4 + l;
                        }
                    }
                }
            }
            case PLAIN_DICTIONARY, RLE_DICTIONARY -> {
                if (dictSize < 0) {
                    throw new IllegalStateException("dictionary page missing");
                }
                if (ids.length < n) {
                    ids = new int[n];
                }
                int bw = d[off];
                hybrid(d, off + 1, off + len, bw, n, ids);
                if (type == Type.DOUBLE) {
                    double[] dict = dictDouble;
                    for (int i = 0; i < n; i++) {
                        doubles[row + i] = dict[ids[i]];
                    }
                } else if (decimal(type)) {
                    long[] dict = dictLong;
                    for (int i = 0; i < n; i++) {
                        longs[row + i] = dict[ids[i]];
                    }
                } else {
                    int[] dict = dictInt;
                    for (int i = 0; i < n; i++) {
                        ints[row + i] = dict[ids[i]];
                    }
                }
            }
            default -> throw new UnsupportedOperationException("encoding " + enc);
        }
        return n;
    }

    /** RLE / bit-packed hybrid decoding of {@code n} values of width {@code bw} from {@code d[p, end)}. */
    private static final java.lang.invoke.VarHandle INT_LE = java.lang.invoke.MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final java.lang.invoke.VarHandle LONG_LE = java.lang.invoke.MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    static void hybrid(byte[] d, int p, int end, int bw, int n, int[] out) {
        int i = 0;
        long mask = bw == 32 ? 0xFFFFFFFFL : (1L << bw) - 1;
        int vbytes = (bw + 7) >>> 3;
        while (i < n && p < end) {
            int h = 0;
            int shift = 0;
            int b;
            do {
                b = d[p++] & 0xFF;
                h |= (b & 0x7F) << shift;
                shift += 7;
            } while ((b & 0x80) != 0);
            if ((h & 1) == 0) {
                int count = h >>> 1;
                int v = 0;
                for (int k = 0; k < vbytes; k++) {
                    v |= (d[p++] & 0xFF) << (8 * k);
                }
                int stop = Math.min(n, i + count);
                while (i < stop) {
                    out[i++] = v;
                }
            } else {
                int count = (h >>> 1) * 8;
                int bytes = (h >>> 1) * bw;
                int q = p;
                long buf = 0;
                int bits = 0;
                int stop = Math.min(n, i + count);
                if (bw <= 24 && q + bytes + 4 <= d.length) {
                    // Each value from one unaligned 32-bit load at its first byte: no carried bit buffer.
                    int imask = (int) mask;
                    for (int k = 0; i < stop; i++, k++) {
                        int bit = k * bw;
                        out[i] = ((int) INT_LE.get(d, q + (bit >>> 3)) >>> (bit & 7)) & imask;
                    }
                }
                while (i < stop) {
                    while (bits < bw) {
                        buf |= (long) (d[q++] & 0xFF) << bits;
                        bits += 8;
                    }
                    out[i++] = (int) (buf & mask);
                    buf >>>= bw;
                    bits -= bw;
                }
                p += bytes;
            }
        }
        if (i < n) {
            throw new IllegalStateException("hybrid: " + i + " of " + n + " values");
        }
    }

    /** InputStream over a byte range that exposes its position (page headers are Thrift-encoded). */
    static final class Cursor extends InputStream {
        final byte[] b;
        int pos;
        final int end;

        Cursor(byte[] b, int pos, int end) {
            this.b = b;
            this.pos = pos;
            this.end = end;
        }

        @Override
        public int read() {
            return pos < end ? b[pos++] & 0xFF : -1;
        }

        @Override
        public int read(byte[] dst, int off, int len) {
            if (pos >= end) {
                return -1;
            }
            int n = Math.min(len, end - pos);
            System.arraycopy(b, pos, dst, off, n);
            pos += n;
            return n;
        }
    }
}
