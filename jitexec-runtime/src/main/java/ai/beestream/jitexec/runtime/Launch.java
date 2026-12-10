package ai.beestream.jitexec.runtime;

import ai.beestream.jitexec.expr.AggregateKernel;
import ai.beestream.jitexec.kernels.Params;
import ai.beestream.jitexec.kernels.Reduce;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

/**
 * Launch geometry of one aggregate pass over {@code rows} rows: partial threads, and how the reduction splits
 * them into chunks whose 64-bit sums cannot overflow.
 */
record Launch(int rows, int threads, int perChunk, int chunks) {
    static final int MAX_CHUNK_THREADS = 1 << 16;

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
    }

    void grids(WorkerGrid1D partial, WorkerGrid1D reduce, AggregateKernel k) {
        partial.setLocalWork(k.local, 1, 1);
        partial.setGlobalWork((threads + (long) k.local - 1) / k.local * k.local, 1, 1);
        reduce.setLocalWork(Reduce.LOCAL, 1, 1);
        reduce.setGlobalWork((long) k.slots * chunks * Reduce.LOCAL, 1, 1);
    }
}
