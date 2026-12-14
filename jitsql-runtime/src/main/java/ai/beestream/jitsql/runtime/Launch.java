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
package ai.beestream.jitsql.runtime;

import ai.beestream.jitsql.expr.AggregateKernel;
import ai.beestream.jitsql.kernels.Params;
import ai.beestream.jitsql.kernels.Reduce;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

/**
 * Launch geometry of one aggregate pass over {@code rows} rows: partial threads, and how the reduction splits
 * them into chunks whose 64-bit sums cannot overflow.
 */
record Launch(int rows, int threads, int perChunk, int chunks) {
    static final int MAX_CHUNK_THREADS = 1 << 16;

    /** Most per-thread partial sums one pass keeps: 64M longs, 512 MB. */
    static final long MAX_PARTIALS = 1L << 26;

    /**
     * Rows per thread for {@code rows} rows: {@code preferred}, or more where that many threads' partial sums
     * would pass {@link #MAX_PARTIALS} (plans with many groups).
     */
    static int rowsPerThread(long rows, int preferred, AggregateKernel k) {
        long need = (rows * k.slots + MAX_PARTIALS - 1) / MAX_PARTIALS;
        return (int) Math.max(preferred, Math.min(need, Math.max(1, k.safeRows)));
    }

    static Launch of(int rows, int rowsPerThread, AggregateKernel k) {
        if (rowsPerThread > k.safeRows) {
            throw new IllegalArgumentException(rowsPerThread + " rows per thread may overflow a 64-bit sum; at most " + k.safeRows);
        }
        int threads = Math.max(1, (int) ((rows + (long) rowsPerThread - 1) / rowsPerThread));
        if ((long) threads * k.slots > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(threads + " threads x " + k.slots + " slots exceed one array; raise rows per thread");
        }
        // A chunk is one work-group of the reduction: small enough that its 64-bit sum cannot overflow, and at
        // most MAX_CHUNK_THREADS partials, so that a slot's reduction spreads over many work-groups.
        int perChunk = (int) Math.max(1, Math.min(MAX_CHUNK_THREADS, k.safeRows / rowsPerThread));
        int chunks = (threads + perChunk - 1) / perChunk;
        return new Launch(rows, threads, perChunk, chunks);
    }

    void set(IntArray p, AggregateKernel k) {
        p.set(Params.ROWS, rows);
        p.set(Params.THREADS, threads);
        p.set(Params.SLOTS, k.slots);
        p.set(Params.CHUNK_THREADS, perChunk);
        p.set(Params.CHUNKS, chunks);
        p.set(Params.WIDTH, k.width);
        p.set(Params.SUM_WIDTH, k.sumWidth);
    }

    void grids(WorkerGrid1D partial, WorkerGrid1D reduce, AggregateKernel k) {
        partial.setLocalWork(k.local, 1, 1);
        partial.setGlobalWork((threads + (long) k.local - 1) / k.local * k.local, 1, 1);
        reduce.setLocalWork(Reduce.LOCAL, 1, 1);
        reduce.setGlobalWork((long) k.slots * chunks * Reduce.LOCAL, 1, 1);
    }
}
