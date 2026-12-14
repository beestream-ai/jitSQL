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
 * One-thread kernels that read element 0 of an array. An execution plan allocates device buffers only for
 * arrays some task references, so a plan that only holds tables on the device for other plans runs one of
 * these per array.
 */
public final class Keep {
    private Keep() {
    }

    public static void i8(KernelContext ctx, ByteArray a, IntArray flag) {
        int id = ctx.globalIdx;
        if (id < 1) {
            flag.set(0, a.get(0));
        }
    }

    public static void i16(KernelContext ctx, ShortArray a, IntArray flag) {
        int id = ctx.globalIdx;
        if (id < 1) {
            flag.set(0, a.get(0));
        }
    }

    public static void i32(KernelContext ctx, IntArray a, IntArray flag) {
        int id = ctx.globalIdx;
        if (id < 1) {
            flag.set(0, a.get(0));
        }
    }

    public static void i64(KernelContext ctx, LongArray a, IntArray flag) {
        int id = ctx.globalIdx;
        if (id < 1) {
            flag.set(0, (int) a.get(0));
        }
    }
}
