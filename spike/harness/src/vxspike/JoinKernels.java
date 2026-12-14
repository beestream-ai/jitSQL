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
package vxspike;

import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;

/**
 * Kernels of the whole-table plans: array-mode joins (the build side is a dense array indexed by the join
 * key, as in Velox's array-mode hash table; TornadoVM has no global compare-and-swap for a general device
 * hash table), the Q3 and Q12 probes, a per-thread top-N, and a chunked slot reduction whose 64-bit sums
 * cover at most 2^25 rows each.
 *
 * <p>Every kernel takes the shared parameter array {@code p} (indexes below) and loops grid-stride over
 * its rows, so one fixed grid serves any table size.
 */
public final class JoinKernels {
    /** Rows of the scanned table. */
    public static final int ROWS = 0;
    /** Threads of the partial-aggregation kernels (rows are strided by this). */
    public static final int THREADS = 1;
    /** Groups of a partial-aggregation kernel ({@link Kernels#q1n} reads it). */
    public static final int GROUPS = 2;
    /** Long slots to reduce. */
    public static final int SLOTS = 4;
    /** Partial threads per reduction chunk. */
    public static final int CHUNK_THREADS = 6;
    /** Reduction chunks. */
    public static final int CHUNKS = 7;
    /** Size of the customer-key array (max key + 1). */
    public static final int CUST_KEYS = 8;
    /** Size of the order-key arrays (max key + 1). */
    public static final int ORDER_KEYS = 9;
    /** Customer rows. */
    public static final int CUST_ROWS = 10;
    /** Order rows. */
    public static final int ORDER_ROWS = 11;
    /** Threads of the grid-stride kernels. */
    public static final int GRID = 12;
    /** Threads of the top-N kernel. */
    public static final int TOP_THREADS = 13;
    public static final int SIZE = 16;

    /** Candidates kept per top-N thread. */
    public static final int TOP_K = 10;
    /** 1995-03-15 in days since 1970-01-01. */
    public static final int Q3_DATE = 9204;
    public static final int REDUCE_LOCAL = 256;

    private JoinKernels() {
    }

    public static void zeroLong(KernelContext ctx, LongArray a, IntArray p) {
        int n = p.get(ORDER_KEYS);
        int stride = p.get(GRID);
        for (int i = ctx.globalIdx; i < n; i += stride) {
            a.set(i, 0L);
        }
    }

    public static void zeroOrderBytes(KernelContext ctx, ByteArray a, IntArray p) {
        int n = p.get(ORDER_KEYS);
        int stride = p.get(GRID);
        for (int i = ctx.globalIdx; i < n; i += stride) {
            a.set(i, (byte) 0);
        }
    }

    public static void zeroOrderShorts(KernelContext ctx, ShortArray a, IntArray p) {
        int n = p.get(ORDER_KEYS);
        int stride = p.get(GRID);
        for (int i = ctx.globalIdx; i < n; i += stride) {
            a.set(i, (short) 0);
        }
    }

    public static void zeroCustBytes(KernelContext ctx, ByteArray a, IntArray p) {
        int n = p.get(CUST_KEYS);
        int stride = p.get(GRID);
        for (int i = ctx.globalIdx; i < n; i += stride) {
            a.set(i, (byte) 0);
        }
    }

    /** Q3 build 1: {@code inSegment[c_custkey] = (c_mktsegment = 'BUILDING')}. */
    public static void q3Customers(KernelContext ctx, IntArray custKey, ByteArray building, ByteArray inSegment, IntArray p) {
        int n = p.get(CUST_ROWS);
        int stride = p.get(GRID);
        for (int i = ctx.globalIdx; i < n; i += stride) {
            inSegment.set(custKey.get(i), building.get(i));
        }
    }

    /** Q3 build 2: orders before 1995-03-15 of customers in the segment, keyed by order key. */
    public static void q3Orders(KernelContext ctx, IntArray orderKey, IntArray custKey, ShortArray orderDate, ByteArray shipPriority,
            ByteArray inSegment, ShortArray dateByOrder, ByteArray priorityByOrder, IntArray p) {
        int n = p.get(ORDER_ROWS);
        int stride = p.get(GRID);
        for (int i = ctx.globalIdx; i < n; i += stride) {
            int d = orderDate.get(i);
            if (d < 9204 && inSegment.get(custKey.get(i)) == 1) {
                int k = orderKey.get(i);
                dateByOrder.set(k, (short) d);
                priorityByOrder.set(k, shipPriority.get(i));
            }
        }
    }

    /** Q3 probe: lineitems shipped after 1995-03-15 of a qualifying order add price * (100 - disc) (1e-4) to its revenue. */
    public static void q3Probe(KernelContext ctx, IntArray orderKey, IntArray price, ByteArray disc, ShortArray shipDate,
            ShortArray dateByOrder, LongArray revenue, IntArray p) {
        int n = p.get(ROWS);
        int stride = p.get(GRID);
        for (int i = ctx.globalIdx; i < n; i += stride) {
            if (shipDate.get(i) > 9204) {
                int k = orderKey.get(i);
                if (dateByOrder.get(k) != 0) {
                    ctx.atomicAdd(revenue, k, (long) price.get(i) * (100L - disc.get(i)));
                }
            }
        }
    }

    /**
     * Per-thread top {@link #TOP_K} of the order keys by revenue descending, then order date ascending. Each
     * thread keeps its candidates in its own slice of the output arrays; the host merges them.
     */
    public static void topRevenue(KernelContext ctx, LongArray revenue, ShortArray dateByOrder, ByteArray priorityByOrder,
            IntArray candKey, LongArray candRevenue, IntArray candDate, IntArray candPriority, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(TOP_THREADS);
        if (t < threads) {
            int n = p.get(ORDER_KEYS);
            int base = t * 10;
            for (int j = 0; j < 10; j++) {
                candRevenue.set(base + j, -1L);
                candDate.set(base + j, 0);
                candKey.set(base + j, -1);
                candPriority.set(base + j, 0);
            }
            int worst = 0;
            long worstRev = -1L;
            int worstDate = 0;
            for (int k = t; k < n; k += threads) {
                long r = revenue.get(k);
                if (r > 0) {
                    int d = dateByOrder.get(k);
                    if (r > worstRev || (r == worstRev && d < worstDate)) {
                        candRevenue.set(base + worst, r);
                        candDate.set(base + worst, d);
                        candKey.set(base + worst, k);
                        candPriority.set(base + worst, priorityByOrder.get(k));
                        // Find the new worst slot: lowest revenue, then latest date.
                        worst = 0;
                        worstRev = candRevenue.get(base);
                        worstDate = candDate.get(base);
                        for (int j = 1; j < 10; j++) {
                            long rj = candRevenue.get(base + j);
                            int dj = candDate.get(base + j);
                            if (rj < worstRev || (rj == worstRev && dj > worstDate)) {
                                worst = j;
                                worstRev = rj;
                                worstDate = dj;
                            }
                        }
                    }
                }
            }
        }
    }

    /** Q12 build: {@code highByOrder[o_orderkey] = o_orderpriority in ('1-URGENT', '2-HIGH')}. */
    public static void q12Orders(KernelContext ctx, IntArray orderKey, ByteArray high, ByteArray highByOrder, IntArray p) {
        int n = p.get(ORDER_ROWS);
        int stride = p.get(GRID);
        for (int i = ctx.globalIdx; i < n; i += stride) {
            highByOrder.set(orderKey.get(i), high.get(i));
        }
    }

    /**
     * Q12 probe and partial aggregation: slot {@code mode * 2 + (high ? 0 : 1)} counts rows (mode 0 MAIL, 1 SHIP;
     * other modes are coded 2 and skipped). Thread {@code t} owns entries {@code slot * threads + t}.
     */
    public static void q12Probe(KernelContext ctx, IntArray orderKey, ByteArray shipMode, ShortArray commitDate, ShortArray receiptDate,
            ShortArray shipDate, ByteArray highByOrder, LongArray lp, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(THREADS);
        if (t < threads) {
            int rows = p.get(ROWS);
            long mailHigh = 0L;
            long mailLow = 0L;
            long shipHigh = 0L;
            long shipLow = 0L;
            for (int i = t; i < rows; i += threads) {
                int m = shipMode.get(i);
                int c = commitDate.get(i);
                int r = receiptDate.get(i);
                if (m < 2 && c < r && shipDate.get(i) < c && r >= 8766 && r < 9131) {
                    boolean h = highByOrder.get(orderKey.get(i)) == 1;
                    if (m == 0) {
                        if (h) {
                            mailHigh += 1L;
                        } else {
                            mailLow += 1L;
                        }
                    } else {
                        if (h) {
                            shipHigh += 1L;
                        } else {
                            shipLow += 1L;
                        }
                    }
                }
            }
            lp.set(t, mailHigh);
            lp.set(threads + t, mailLow);
            lp.set(2 * threads + t, shipHigh);
            lp.set(3 * threads + t, shipLow);
        }
    }

    /**
     * Sums per-thread partials in chunks: work-group {@code g} reduces slot {@code g / chunks} over the threads of
     * chunk {@code g % chunks} into {@code out[slot * chunks + chunk]}. Chunks keep each 64-bit sum to a bounded
     * number of rows; the host adds the chunks exactly.
     */
    public static void reduceChunks(KernelContext ctx, LongArray lp, LongArray out, IntArray p) {
        int g = ctx.groupIdx;
        int lid = ctx.localIdx;
        int threads = p.get(THREADS);
        int slots = p.get(SLOTS);
        int perChunk = p.get(CHUNK_THREADS);
        int chunks = p.get(CHUNKS);
        long[] scratch = ctx.allocateLongLocalArray(256);
        int slot = g / chunks;
        int chunk = g - slot * chunks;
        long acc = 0L;
        if (slot < slots) {
            int from = chunk * perChunk;
            int to = Math.min(from + perChunk, threads);
            for (int t = from + lid; t < to; t += 256) {
                acc += lp.get(slot * threads + t);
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

    /** Reads element 0 of a column, so that the producer graph allocates the column and keeps it on the device. */
    public static void keepInt(KernelContext ctx, IntArray a, IntArray flag) {
        if (ctx.globalIdx < 1) {
            flag.set(0, a.get(0));
        }
    }

    public static void keepShort(KernelContext ctx, ShortArray a, IntArray flag) {
        if (ctx.globalIdx < 1) {
            flag.set(0, a.get(0));
        }
    }

    public static void keepByte(KernelContext ctx, ByteArray a, IntArray flag) {
        if (ctx.globalIdx < 1) {
            flag.set(0, a.get(0));
        }
    }
}
