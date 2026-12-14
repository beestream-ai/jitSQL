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

import io.github.beehivelab.jitsparksql.kernels.AggParams;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;

/**
 * Fused filter + project + partial-aggregate kernels for TPC-H Q1 and Q6, in the shape jitSparkSql generates:
 * thread {@code t} owns partial slot entries {@code slot * threads + t}, zeroes them, then walks rows
 * {@code t, t + threads, ...}. Long slot 0 of each group counts rows. The partials are then summed by
 * jitSparkSql's {@code ReduceKernels.reduceSlots}.
 */
public final class Kernels {
    /** Q1: l_shipdate <= 1998-09-02. */
    public static final int Q1_SHIPDATE_MAX = 10471;
    /** Q1 double slots per group: sum_qty, sum_base_price, sum_disc_price, sum_charge, sum_disc. */
    public static final int Q1_DW = 5;
    /** Q6: 1994-01-01 <= l_shipdate < 1995-01-01. */
    public static final int Q6_FROM = 8766;
    public static final int Q6_TO = 9131;

    private Kernels() {
    }

    public static void q1(KernelContext ctx, IntArray shipdate, DoubleArray qty, DoubleArray price, DoubleArray disc,
            DoubleArray tax, IntArray gid, LongArray lp, DoubleArray dp, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(AggParams.THREADS);
        if (t < threads) {
            int rows = p.get(AggParams.ROWS);
            int groups = p.get(AggParams.GROUPS);
            for (int s = 0; s < groups; s++) {
                lp.set(s * threads + t, 0L);
            }
            for (int s = 0; s < groups * 5; s++) {
                dp.set(s * threads + t, 0.0);
            }
            for (int row = t; row < rows; row += threads) {
                if (shipdate.get(row) <= 10471) {
                    int g = gid.get(row);
                    int lb = g * threads + t;
                    lp.set(lb, lp.get(lb) + 1L);
                    double q = qty.get(row);
                    double e = price.get(row);
                    double d = disc.get(row);
                    double dPrice = e * (1.0 - d);
                    int db = g * 5 * threads + t;
                    dp.set(db, dp.get(db) + q);
                    dp.set(db + threads, dp.get(db + threads) + e);
                    dp.set(db + 2 * threads, dp.get(db + 2 * threads) + dPrice);
                    dp.set(db + 3 * threads, dp.get(db + 3 * threads) + dPrice * (1.0 + tax.get(row)));
                    dp.set(db + 4 * threads, dp.get(db + 4 * threads) + d);
                }
            }
        }
    }

    public static void q6(KernelContext ctx, IntArray shipdate, DoubleArray qty, DoubleArray price, DoubleArray disc,
            LongArray lp, DoubleArray dp, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(AggParams.THREADS);
        if (t < threads) {
            int rows = p.get(AggParams.ROWS);
            long n = 0L;
            double revenue = 0.0;
            for (int row = t; row < rows; row += threads) {
                int sd = shipdate.get(row);
                double d = disc.get(row);
                if (sd >= 8766 && sd < 9131 && d >= 0.05 && d <= 0.07 && qty.get(row) < 24.0) {
                    n += 1L;
                    revenue += price.get(row) * d;
                }
            }
            lp.set(t, n);
            dp.set(t, revenue);
        }
    }

    /** Q1 long slots per group on the narrow wire: count, sum_qty, sum_price (1e-2), sum_disc_price (1e-4), sum_charge (1e-6), sum_disc (1e-2). */
    public static final int Q1_LW = 6;
    /** Q6 long slots on the narrow wire: count, revenue (1e-4). */
    public static final int Q6_LW = 2;

    /**
     * Q1 on narrow columns: shipdate as 16-bit days, quantity, discount and tax as 8-bit integers (units,
     * cents, cents), price as 32-bit cents, group id as 8 bits. All sums are exact 64-bit integers.
     */
    public static void q1n(KernelContext ctx, ShortArray shipdate, ByteArray qty, IntArray price, ByteArray disc, ByteArray tax,
            ByteArray gid, LongArray lp, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(AggParams.THREADS);
        if (t < threads) {
            int rows = p.get(AggParams.ROWS);
            int groups = p.get(AggParams.GROUPS);
            for (int s = 0; s < groups * 6; s++) {
                lp.set(s * threads + t, 0L);
            }
            for (int row = t; row < rows; row += threads) {
                if (shipdate.get(row) <= 10471) {
                    int g = gid.get(row);
                    long e = price.get(row);
                    long d = disc.get(row);
                    long dPrice = e * (100L - d);
                    int lb = g * 6 * threads + t;
                    lp.set(lb, lp.get(lb) + 1L);
                    lp.set(lb + threads, lp.get(lb + threads) + qty.get(row));
                    lp.set(lb + 2 * threads, lp.get(lb + 2 * threads) + e);
                    lp.set(lb + 3 * threads, lp.get(lb + 3 * threads) + dPrice);
                    lp.set(lb + 4 * threads, lp.get(lb + 4 * threads) + dPrice * (100L + tax.get(row)));
                    lp.set(lb + 5 * threads, lp.get(lb + 5 * threads) + d);
                }
            }
        }
    }

    /** Q6 on narrow columns (see {@link #q1n}); discount 0.05..0.07 is 5..7 cents, quantity < 24. */
    public static void q6n(KernelContext ctx, ShortArray shipdate, ByteArray qty, IntArray price, ByteArray disc, LongArray lp,
            IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(AggParams.THREADS);
        if (t < threads) {
            int rows = p.get(AggParams.ROWS);
            long n = 0L;
            long revenue = 0L;
            for (int row = t; row < rows; row += threads) {
                int sd = shipdate.get(row);
                int d = disc.get(row);
                if (sd >= 8766 && sd < 9131 && d >= 5 && d <= 7 && qty.get(row) < 24) {
                    n += 1L;
                    revenue += (long) price.get(row) * d;
                }
            }
            lp.set(t, n);
            lp.set(threads + t, revenue);
        }
    }

    /** Work-group size of {@link #q1s}; its shared accumulators hold 36 slots for each of these threads. */
    public static final int Q1S_LOCAL = 128;

    /**
     * {@link #q1n} with the 36 per-thread sums (6 groups x 6 slots) in shared memory instead of global memory:
     * slot {@code s} of local thread {@code lid} is {@code acc[s * 128 + lid]}. Each thread touches only its
     * own entries, so no barrier is needed. The sums are written once, at the end, in q1n's layout
     * ({@code lp[s * threads + t]}), so the same reduction follows.
     */
    public static void q1s(KernelContext ctx, ShortArray shipdate, ByteArray qty, IntArray price, ByteArray disc, ByteArray tax,
            ByteArray gid, LongArray lp, IntArray p) {
        long[] acc = ctx.allocateLongLocalArray(4608);
        int lid = ctx.localIdx;
        int t = ctx.globalIdx;
        int threads = p.get(AggParams.THREADS);
        for (int s = 0; s < 36; s++) {
            acc[s * 128 + lid] = 0L;
        }
        if (t < threads) {
            int rows = p.get(AggParams.ROWS);
            for (int row = t; row < rows; row += threads) {
                if (shipdate.get(row) <= 10471) {
                    int b = gid.get(row) * 768 + lid;
                    long e = price.get(row);
                    long d = disc.get(row);
                    long dPrice = e * (100L - d);
                    acc[b] += 1L;
                    acc[b + 128] += qty.get(row);
                    acc[b + 256] += e;
                    acc[b + 384] += dPrice;
                    acc[b + 512] += dPrice * (100L + tax.get(row));
                    acc[b + 640] += d;
                }
            }
            for (int s = 0; s < 36; s++) {
                lp.set(s * threads + t, acc[s * 128 + lid]);
            }
        }
    }
}
