package ai.beestream.jitexec.kernels;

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
}
