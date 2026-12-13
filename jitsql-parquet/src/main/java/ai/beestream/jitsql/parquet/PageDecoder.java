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
 * Snappy or no compression, PLAIN dictionary pages, and PLAIN or dictionary (RLE/bit-packed hybrid) data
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
        /** First byte of each string into ints. */
        FIRST_BYTE,
        /** Each string mapped through {@link #code} into ints. */
        STRING
    }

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
    private int[] defs = new int[1 << 16];
    private byte[] chunk = new byte[1 << 20];
    private byte[] page = new byte[1 << 20];
    private int[] ids = new int[1 << 16];
    private int[] dictInt = new int[1 << 10];
    private double[] dictDouble = new double[1 << 10];
    private int dictSize;

    /** Column chunk bytes {@code [start, start + size)} of {@code ch}, decoded into {@code ints} or {@code doubles}. */
    public void decode(FileChannel ch, long start, int size, boolean snappy, Type type, int rows, int[] ints, double[] doubles)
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
                    byte[] d = uncompress(body, csize, usize, snappy, 0);
                    readDictionary(d, usize, h.getDictionary_page_header().getNum_values(), type);
                }
                case DATA_PAGE -> {
                    DataPageHeader dh = h.getData_page_header();
                    if (sel != null && !Narrow.any(sel, selFrom + row, dh.getNum_values())) {
                        row += dh.getNum_values();
                        continue;
                    }
                    byte[] d = uncompress(body, csize, usize, snappy, 0);
                    // A flat column: no repetition levels; definition levels, length first, only if it is optional.
                    int n = dh.getNum_values();
                    if (optional) {
                        int levels = (d[0] & 0xFF) | (d[1] & 0xFF) << 8 | (d[2] & 0xFF) << 16 | (d[3] & 0xFF) << 24;
                        int present = levels(d, 4, 4 + levels, n);
                        int off = 4 + levels;
                        values(d, off, usize - off, dh.getEncoding(), present, type, row, ints, doubles);
                        spread(row, n, present, ints, doubles);
                    } else {
                        values(d, 0, usize, dh.getEncoding(), n, type, row, ints, doubles);
                    }
                    row += n;
                }
                case DATA_PAGE_V2 -> {
                    DataPageHeaderV2 dh = h.getData_page_header_v2();
                    int n = dh.getNum_values();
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
                    if (dh.isIs_compressed() && snappy) {
                        ensurePage(len);
                        Snappy.uncompress(chunk, body + levels, csize - levels, page, 0);
                        d = page;
                        off = 0;
                    } else {
                        d = chunk;
                        off = body + levels;
                    }
                    values(d, off, len, dh.getEncoding(), present, type, row, ints, doubles);
                    if (present < n) {
                        spread(row, n, present, ints, doubles);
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
    public void strings(FileChannel ch, long start, int size, boolean snappy, int rows, java.util.function.Consumer<String> sink) throws IOException {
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
            byte[] d = uncompress(in.pos, csize, usize, snappy, 0);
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
            decode(ch, start, size, snappy, Type.STRING, rows, new int[rows], null);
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
                } else {
                    doubles[at] = doubles[j];
                }
                j--;
                nulls[at] = false;
            } else {
                if (ints != null) {
                    ints[at] = 0;
                } else {
                    doubles[at] = 0;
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

    /** Returns the page body uncompressed: in {@code page} for Snappy, else {@code chunk} itself (copied to keep offsets simple). */
    private byte[] uncompress(int off, int csize, int usize, boolean snappy, int dst) throws IOException {
        ensurePage(usize);
        if (snappy) {
            Snappy.uncompress(chunk, off, csize, page, dst);
        } else {
            System.arraycopy(chunk, off, page, dst, usize);
        }
        return page;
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
                    case FIRST_BYTE, STRING -> {
                        int p = off;
                        for (int i = 0; i < n; i++) {
                            int l = (d[p] & 0xFF) | (d[p + 1] & 0xFF) << 8 | (d[p + 2] & 0xFF) << 16 | (d[p + 3] & 0xFF) << 24;
                            ints[row + i] = stringValue(d, p + 4, l, type);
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
