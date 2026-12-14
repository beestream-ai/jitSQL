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
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;

/**
 * Sets the first {@code p[FILL_N]} elements of an array to {@code p[FILL_VALUE]}, {@code p[GRID]} threads
 * striding over them. Joins reset their key-indexed arrays with these before each build.
 */
public final class Fill {
    private Fill() {
    }

    public static void i8(KernelContext ctx, ByteArray a, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(Params.GRID);
        if (t < threads) {
            int n = p.get(Params.FILL_N);
            byte v = (byte) p.get(Params.FILL_VALUE);
            for (int i = t; i < n; i += threads) {
                a.set(i, v);
            }
        }
    }

    public static void i16(KernelContext ctx, ShortArray a, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(Params.GRID);
        if (t < threads) {
            int n = p.get(Params.FILL_N);
            short v = (short) p.get(Params.FILL_VALUE);
            for (int i = t; i < n; i += threads) {
                a.set(i, v);
            }
        }
    }

    public static void i32(KernelContext ctx, IntArray a, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(Params.GRID);
        if (t < threads) {
            int n = p.get(Params.FILL_N);
            int v = p.get(Params.FILL_VALUE);
            for (int i = t; i < n; i += threads) {
                a.set(i, v);
            }
        }
    }

    public static void i64(KernelContext ctx, LongArray a, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(Params.GRID);
        if (t < threads) {
            int n = p.get(Params.FILL_N);
            long v = p.get(Params.FILL_VALUE);
            for (int i = t; i < n; i += threads) {
                a.set(i, v);
            }
        }
    }

    /** Zeroes the first {@code FILL_N} elements of a Java {@code int[]} (minima and maxima kept by 32-bit atomics). */
    public static void ints(KernelContext ctx, int[] a, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(Params.GRID);
        if (t < threads) {
            int n = p.get(Params.FILL_N);
            for (int i = t; i < n; i += threads) {
                a[i] = 0;
            }
        }
    }
}
