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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.function.LongFunction;

import org.junit.jupiter.api.Test;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * Parquet DECIMAL columns on INT32, INT64 and FIXED_LEN_BYTE_ARRAY, dictionary and plain, v1 and v2 pages,
 * with NULLs and with a file scale finer than the declared one (written by {@code resources/decimals/generate.py}).
 */
class DecimalTest {
    static final int N = 5000;

    static TableDef def(String name) {
        return TableDef.table(name)
                .col("k", SqlType.INTEGER)
                .col("a", SqlType.decimal(2))
                .col("b", SqlType.decimal(2))
                .col("c", SqlType.decimal(2))
                .col("f", SqlType.decimal(2))
                .col("nb", SqlType.decimal(2))
                .build();
    }

    static Path dir(String name) throws Exception {
        return Path.of(DecimalTest.class.getResource("/decimals/" + name).toURI());
    }

    /** The expected value of each column at row {@code k}, at scale 2; null for NULL. */
    static final java.util.Map<String, LongFunction<Long>> EXPECTED = java.util.Map.of(
            "a", k -> (k * 37) % 200000 - 100000,
            "b", k -> (k * 123456789L) % 10_000_000_000_000L - 5_000_000_000_000L,
            "c", k -> (k - N / 2) * 1_000_000_000_000_000L + 7,
            "f", k -> k * 3 - 7000,
            "nb", k -> k % 9 == 0 ? null : k - 2500);

    static long[] decodeAll(ParquetTable t, Column c, long[] sel) {
        TornadoNativeArray dst = c.wire().allocate(Math.toIntExact(t.rows()));
        int off = 0;
        for (ParquetTable.RowGroup rg : t.rowGroups()) {
            t.decode(rg, c, dst, off, sel);
            off += rg.rows();
        }
        long[] out = new long[off];
        for (int i = 0; i < off; i++) {
            out[i] = c.wire().get(dst.getSegment(), i);
        }
        return out;
    }

    @Test
    void everyPhysicalTypeDecodesExactly() throws Exception {
        ParquetTable t = ParquetTable.open(def("d"), dir("d"));
        assertEquals(N, t.rows());
        long[] k = decodeAll(t, t.column("k"), null);
        for (String name : EXPECTED.keySet()) {
            Column c = t.column(name);
            long[] v = decodeAll(t, c, null);
            for (int i = 0; i < N; i++) {
                Long want = EXPECTED.get(name).apply(k[i]);
                if (want == null) {
                    assertTrue(c.isNull(v[i]), name + " row " + i + " should be NULL");
                } else {
                    assertEquals(want.longValue(), v[i], name + " row " + i);
                }
            }
        }
    }

    @Test
    void rangesComeFromStatisticsAtTheDeclaredScale() throws Exception {
        ParquetTable t = ParquetTable.open(def("d"), dir("d"));
        Column c = t.column("c");
        assertEquals(EXPECTED.get("c").apply(0), c.lo());
        assertEquals(EXPECTED.get("c").apply(N - 1), c.hi());
        Column f = t.column("f");
        assertEquals(EXPECTED.get("f").apply(0), f.lo());
        assertEquals(EXPECTED.get("f").apply(N - 1), f.hi());
    }

    @Test
    void selectedRowsOnly() throws Exception {
        ParquetTable t = ParquetTable.open(def("d"), dir("d"));
        long[] k = decodeAll(t, t.column("k"), null);
        long[] sel = new long[(N + 63) / 64];
        for (int i = 0; i < N; i += 3) {
            sel[i >>> 6] |= 1L << (i & 63);
        }
        for (String name : new String[] {"b", "c", "nb"}) {
            Column c = t.column(name);
            long[] v = decodeAll(t, c, sel);
            for (int i = 0; i < N; i += 3) {
                Long want = EXPECTED.get(name).apply(k[i]);
                if (want == null) {
                    assertTrue(c.isNull(v[i]), name + " row " + i + " should be NULL");
                } else {
                    assertEquals(want.longValue(), v[i], name + " row " + i);
                }
            }
        }
    }

    @Test
    void lookedUpValuesAreBigDecimalsAtTheDeclaredScale() throws Exception {
        ParquetTable t = ParquetTable.open(def("d"), dir("d"));
        ParquetTable.RowGroup rg = t.rowGroups().get(0);
        int[] at = {0, 9, 1499};
        for (String name : EXPECTED.keySet()) {
            Object[] v = t.values(rg, name, at);
            for (int i = 0; i < at.length; i++) {
                Long want = EXPECTED.get(name).apply(at[i]);
                assertEquals(want == null ? null : BigDecimal.valueOf(want, 2), v[i], name + " row " + at[i]);
            }
        }
    }

    @Test
    void aValueNotExactAtTheDeclaredScaleFails() throws Exception {
        ParquetTable t = ParquetTable.open(def("bad"), dir("bad"));
        Column f = t.column("f");
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> decodeAll(t, f, null));
        assertTrue(e.getMessage().contains("not exact"), e.getMessage());
    }

    @Test
    void bigEndianBytesFit64BitsOrFail() {
        assertEquals(-2, PageDecoder.bigEndian(new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF,
                (byte) 0xFF, (byte) 0xFE}, 0, 9));
        assertEquals(258, PageDecoder.bigEndian(new byte[] {0, 0, 1, 2}, 0, 4));
        assertEquals(Long.MAX_VALUE, PageDecoder.bigEndian(new byte[] {0, 0x7F, -1, -1, -1, -1, -1, -1, -1}, 0, 9));
        assertThrows(IllegalStateException.class, () -> PageDecoder.bigEndian(new byte[] {0, (byte) 0x80, 0, 0, 0, 0, 0, 0, 0}, 0, 9));
        assertThrows(IllegalStateException.class, () -> PageDecoder.bigEndian(new byte[] {1, 0, 0, 0, 0, 0, 0, 0, 0}, 0, 9));
    }

    @Test
    void rescaleIsExactOrRefused() {
        assertEquals(1200, Narrow.rescale(12, 100));
        assertEquals(12, Narrow.rescale(1200, -100));
        assertEquals(Long.MIN_VALUE, Narrow.rescale(1201, -100));
        assertEquals(Long.MIN_VALUE, Narrow.rescale(Long.MAX_VALUE / 10 + 1, 10));
        assertEquals(-1200, Narrow.rescale(-12, 100));
    }
}
