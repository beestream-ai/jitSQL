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

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

import org.junit.jupiter.api.Test;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.WireType;

/** Checked narrowing of decoded values into a column's device width. */
class NarrowTest {
    static Column col(SqlType t, long lo, long hi) {
        return new Column("t", "c", t, WireType.narrowest(lo, hi), lo, hi, null);
    }

    @Test
    void decimalsScaleExactlyIncludingNegativesAndTails() {
        Column c = col(SqlType.decimal(2), -100000, 100000);
        int n = 37;
        double[] v = new double[n];
        for (int i = 0; i < n; i++) {
            v[i] = (i % 2 == 0 ? 1 : -1) * (i * 13.37 + 0.05);
            v[i] = Math.round(v[i] * 100) / 100.0;
        }
        try (Arena a = Arena.ofConfined()) {
            MemorySegment seg = a.allocate(8L * (n + 3));
            Narrow.decimals(c, v, n, seg, 3);
            for (int i = 0; i < n; i++) {
                long x = switch (c.wire()) {
                    case I32 -> seg.getAtIndex(ValueLayout.JAVA_INT, 3 + i);
                    case I64 -> seg.getAtIndex(ValueLayout.JAVA_LONG, 3 + i);
                    default -> throw new AssertionError(c.wire());
                };
                assertEquals(Math.round(v[i] * 100), x, "value " + i);
            }
        }
    }

    @Test
    void inexactOrOutOfRangeValuesFail() {
        Column c = col(SqlType.decimal(2), 0, 1000);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment seg = a.allocate(8L * 16);
            double[] inexact = new double[16];
            inexact[9] = 1.234;
            assertThrows(IllegalStateException.class, () -> Narrow.decimals(c, inexact, 16, seg, 0));
            double[] high = new double[16];
            high[2] = 10.01;
            assertThrows(IllegalStateException.class, () -> Narrow.decimals(c, high, 16, seg, 0));
            int[] ints = new int[16];
            ints[15] = 1001;
            assertThrows(IllegalStateException.class, () -> Narrow.ints(c, ints, 16, seg, 0));
        }
    }

    @Test
    void intsStoreAtEachWidth() {
        for (long hi : new long[] {100, 30000, 1 << 20}) {
            Column c = col(SqlType.INTEGER, 0, hi);
            int n = 21;
            int[] v = new int[n];
            for (int i = 0; i < n; i++) {
                v[i] = (int) (hi - i);
            }
            try (Arena a = Arena.ofConfined()) {
                MemorySegment seg = a.allocate(8L * n);
                Narrow.ints(c, v, n, seg, 0);
                for (int i = 0; i < n; i++) {
                    assertEquals(v[i], c.wire().get(seg, i), c.wire() + " value " + i);
                }
            }
        }
    }
}
