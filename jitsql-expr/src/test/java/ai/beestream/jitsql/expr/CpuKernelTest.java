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
package ai.beestream.jitsql.expr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.junit.jupiter.api.Test;

import ai.beestream.jitsql.kernels.Params;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/** A generated grid-stride kernel rewritten to run on the host's cores. */
class CpuKernelTest {
    static final String BODY = "        int t = ctx.globalIdx;\n"
            + "        int threads = p.get(" + Params.GRID + ");\n"
            + "        if (t < threads) {\n"
            + "            int n = p.get(" + Params.ROWS + ");\n"
            + "            for (int i = t; i < n; i += threads) {\n"
            + "                seen.set(i, seen.get(i) + 1);\n"
            + "                ctx.atomicAdd(sum, 0, (long) i);\n"
            + "            }\n"
            + "        }\n";

    @Test
    void everyRowRunsOnceAndAtomicsAddUp() throws Exception {
        Generated g = new Generated("Visit", "visit", List.of("IntArray", "LongArray", "IntArray"), List.of("seen", "sum", "p"), BODY);
        CpuKernel k = g.cpu();
        assertTrue(k.source.contains("ctx.lo(n)"), k.source);
        assertTrue(k.source.contains("seen$.getAtIndex("), k.source);
        int rows = 1_000_003;
        IntArray seen = new IntArray(rows);
        LongArray sum = new LongArray(1);
        IntArray p = new IntArray(Params.SIZE);
        p.set(Params.ROWS, rows);
        p.set(Params.GRID, 37);
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            k.run(pool, 4, 37, seen, sum, p);
        } finally {
            pool.shutdown();
        }
        for (int i = 0; i < rows; i++) {
            assertEquals(1, seen.get(i), "row " + i);
        }
        assertEquals((long) rows * (rows - 1) / 2, sum.get(0));
    }

    @Test
    void contiguousRangesCoverTheRowsWithoutGaps() {
        int n = 1001;
        int threads = 7;
        int next = 0;
        for (int t = 0; t < threads; t++) {
            CpuContext c = new CpuContext(threads);
            c.globalIdx = t;
            assertEquals(next, c.lo(n));
            next = c.hi(n);
        }
        assertEquals(n, next);
    }
}
