package ai.beestream.jitexec.kernels;

import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * Reduction of per-thread partial sums. Partial kernels leave slot {@code s} of thread {@code t} at
 * {@code partials[s * threads + t]}; this sums them in chunks of threads, so that each 64-bit sum covers a
 * bounded number of rows and cannot overflow. The host adds the chunks exactly.
 */
public final class Reduce {
    /** Work-group size of {@link #chunks}. */
    public static final int LOCAL = 256;

    private Reduce() {
    }

    /**
     * Work-group {@code g} reduces slot {@code g / chunks} over the threads of chunk {@code g % chunks} into
     * {@code out[slot * chunks + chunk]}. Launch {@code slots * chunks} work-groups of {@link #LOCAL} threads.
     */
    public static void chunks(KernelContext ctx, LongArray partials, LongArray out, IntArray p) {
        int g = ctx.groupIdx;
        int lid = ctx.localIdx;
        int threads = p.get(Params.THREADS);
        int slots = p.get(Params.SLOTS);
        int perChunk = p.get(Params.CHUNK_THREADS);
        int chunks = p.get(Params.CHUNKS);
        long[] scratch = ctx.allocateLongLocalArray(256);
        int slot = g / chunks;
        int chunk = g - slot * chunks;
        long acc = 0L;
        if (slot < slots) {
            int from = chunk * perChunk;
            int to = Math.min(from + perChunk, threads);
            for (int t = from + lid; t < to; t += 256) {
                acc += partials.get(slot * threads + t);
            }
        }
        scratch[lid] = acc;
        ctx.localBarrier();
        for (int stride = 128; stride > 0; stride >>= 1) {
            if (lid < stride) {
                scratch[lid] += scratch[lid + stride];
            }
            ctx.localBarrier();
        }
        if (lid == 0 && slot < slots) {
            out.set(slot * chunks + chunk, scratch[0]);
        }
    }
}
