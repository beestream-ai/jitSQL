package ai.beestream.jitexec.parquet;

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
 * Decodes one column chunk of a required (non-null, flat) column straight from its pages: page headers,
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
     * The column is optional in the file: its v1 data pages start with definition levels, which must all say
     * "present" (nulls are not supported). Set before each decode.
     */
    public boolean optional;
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
                    byte[] d = uncompress(body, csize, usize, snappy, 0);
                    // A flat column: no repetition levels; definition levels only if it is optional.
                    int off = optional ? 4 + present(d, dh.getNum_values()) : 0;
                    row += values(d, off, usize - off, dh.getEncoding(), dh.getNum_values(), type, row, ints, doubles);
                }
                case DATA_PAGE_V2 -> {
                    DataPageHeaderV2 dh = h.getData_page_header_v2();
                    if (dh.getNum_nulls() != 0) {
                        throw new IllegalStateException(dh.getNum_nulls() + " nulls in a page: nulls are not supported");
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
                    row += values(d, off, len, dh.getEncoding(), dh.getNum_values(), type, row, ints, doubles);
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
        code = s -> {
            sink.accept(s);
            return 0;
        };
        try {
            decode(ch, start, size, snappy, Type.STRING, rows, new int[rows], null);
        } finally {
            code = saved;
        }
    }

    /**
     * Checks that the definition levels at the start of a v1 page ({@code n} values, bit width 1, length-prefixed
     * RLE/bit-packed hybrid) mark every value present, and returns the levels' length in bytes.
     */
    private static int present(byte[] d, int n) {
        int len = (d[0] & 0xFF) | (d[1] & 0xFF) << 8 | (d[2] & 0xFF) << 16 | (d[3] & 0xFF) << 24;
        int p = 4;
        int end = 4 + len;
        int seen = 0;
        while (seen < n && p < end) {
            int header = 0;
            int shift = 0;
            int b;
            do {
                b = d[p++] & 0xFF;
                header |= (b & 0x7F) << shift;
                shift += 7;
            } while ((b & 0x80) != 0);
            if ((header & 1) == 0) {
                int count = header >>> 1;
                if ((d[p++] & 1) == 0) {
                    throw new IllegalStateException("a null in an optional column: nulls are not supported");
                }
                seen += count;
            } else {
                int groups = header >>> 1;
                for (int g = 0; g < groups; g++) {
                    int bits = d[p++] & 0xFF;
                    int valid = Math.min(8, n - seen);
                    if ((bits & ((1 << valid) - 1)) != (1 << valid) - 1) {
                        throw new IllegalStateException("a null in an optional column: nulls are not supported");
                    }
                    seen += valid;
                }
            }
        }
        if (seen < n) {
            throw new IllegalStateException("definition levels cover " + seen + " of " + n + " values");
        }
        return len;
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
