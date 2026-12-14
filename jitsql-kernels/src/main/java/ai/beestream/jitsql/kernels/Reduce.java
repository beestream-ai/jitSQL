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
package ai.beestream.jitsql.kernels;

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
