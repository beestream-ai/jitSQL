package ai.beestream.jitexec.expr;

import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;

import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * What a generated kernel sees of its thread when it runs on the host: the {@code KernelContext} subset the
 * kernels use, with atomics that are atomic across Java threads. A kernel's grid-stride loops become
 * contiguous row ranges ({@link #lo}, {@link #hi}), so each thread reads its own stretch of every column.
 */
public final class CpuContext {
    private static final VarHandle INT = ValueLayout.JAVA_INT.arrayElementVarHandle();
    private static final VarHandle LONG = ValueLayout.JAVA_LONG.arrayElementVarHandle();

    /** The virtual thread this call runs as, of {@link #threads}. */
    public int globalIdx;
    public final int localIdx = 0;
    public final int threads;

    public CpuContext(int threads) {
        this.threads = threads;
    }

    /** The first of this thread's elements of {@code n}. */
    public int lo(int n) {
        return (int) ((long) n * globalIdx / threads);
    }

    /** One past the last of this thread's elements of {@code n}. */
    public int hi(int n) {
        return (int) ((long) n * (globalIdx + 1) / threads);
    }

    public void atomicAdd(IntArray a, int i, int v) {
        INT.getAndAdd(a.getSegment(), 0L, (long) i, v);
    }

    public void atomicAdd(LongArray a, int i, long v) {
        LONG.getAndAdd(a.getSegment(), 0L, (long) i, v);
    }

    public long[] allocateLongLocalArray(int n) {
        return new long[n];
    }
}
