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
package ai.beestream.jitsql.expr;

import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;

import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * What a generated kernel sees of its thread when it runs on the host: the {@code KernelContext} subset the
 * kernels use, with atomics that are atomic across Java threads. A kernel's grid-stride loops become
 * contiguous row ranges ({@link #lo}, {@link #hi}), so each thread reads its own stretch of every column.
 *
 * <p>A context belongs to one worker, which runs many virtual threads with it. An array the kernel only adds
 * to may be registered with the worker's own partial copy ({@link #partial}): its adds are then plain, and
 * the caller merges the copies after the kernel. Or it may be registered to combine runs ({@link #combine}):
 * adds to the index the worker added to last are summed, and one atomic add is made when the index changes
 * or at {@link #flush}; when few adds repeat the last index, the array goes back to atomic adds. Any other
 * array is added to atomically at once. {@link #adds} counts every add, for the caller to size the next run.
 */
public final class CpuContext {
    private static final VarHandle INT = ValueLayout.JAVA_INT.arrayElementVarHandle();
    private static final VarHandle LONG = ValueLayout.JAVA_LONG.arrayElementVarHandle();

    /** The virtual thread this call runs as, of {@link #threads}. */
    public int globalIdx;
    public final int localIdx = 0;
    public final int threads;
    /** Adds made through this context, to every array. */
    public long adds;
    /** Adds that went to the index of the run before them, in arrays that combine runs. */
    public long hits;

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

    private static final int ATOMIC = 0;
    private static final int RUNS = 1;
    private static final int PARTIAL = 2;

    // Per array this context has added to: the array, how it adds, its partial copy, and the pending run.
    private Object[] targets = new Object[4];
    private int[] modes = new int[4];
    private long[][] longParts = new long[4][];
    private int[][] intParts = new int[4][];
    private int[] runIndex = new int[4];
    private long[] runSum = new long[4];
    private int[] runAdds = new int[4];
    private int[] runHits = new int[4];
    private int count;

    private int register(Object a, int mode) {
        if (count == targets.length) {
            int n = count * 2;
            targets = java.util.Arrays.copyOf(targets, n);
            modes = java.util.Arrays.copyOf(modes, n);
            longParts = java.util.Arrays.copyOf(longParts, n);
            intParts = java.util.Arrays.copyOf(intParts, n);
            runIndex = java.util.Arrays.copyOf(runIndex, n);
            runSum = java.util.Arrays.copyOf(runSum, n);
            runAdds = java.util.Arrays.copyOf(runAdds, n);
            runHits = java.util.Arrays.copyOf(runHits, n);
        }
        targets[count] = a;
        modes[count] = mode;
        runIndex[count] = -1;
        return count++;
    }

    private int target(Object a) {
        for (int s = 0; s < count; s++) {
            if (targets[s] == a) {
                return s;
            }
        }
        return register(a, ATOMIC);
    }

    /** Adds to {@code a} go to {@code part}, this worker's copy of it, without atomics. */
    public void partial(LongArray a, long[] part) {
        // register first: it may grow longParts, which an assignment would read before the call.
        int s = register(a, PARTIAL);
        longParts[s] = part;
    }

    /** As {@link #partial(LongArray, long[])}, for an int array. */
    public void partial(IntArray a, int[] part) {
        int s = register(a, PARTIAL);
        intParts[s] = part;
    }

    /** Adds to {@code a} are summed while they go to one index, and added atomically when it changes. */
    public void combine(Object a) {
        register(a, RUNS);
    }

    public void atomicAdd(IntArray a, int i, int v) {
        adds++;
        int s = target(a);
        switch (modes[s]) {
            case PARTIAL -> intParts[s][i] += v;
            case RUNS -> run(s, i, v);
            default -> INT.getAndAdd(a.getSegment(), 0L, (long) i, v);
        }
    }

    public void atomicAdd(LongArray a, int i, long v) {
        adds++;
        int s = target(a);
        switch (modes[s]) {
            case PARTIAL -> longParts[s][i] += v;
            case RUNS -> run(s, i, v);
            default -> LONG.getAndAdd(a.getSegment(), 0L, (long) i, v);
        }
    }

    private static final java.lang.invoke.VarHandle INTS = java.lang.invoke.MethodHandles.arrayElementVarHandle(int[].class);

    /** As TornadoVM's: raises element {@code i} of {@code a} to {@code v} if it is below, atomically. */
    public int atomicMax(int[] a, int i, int v) {
        int cur = (int) INTS.getVolatile(a, i);
        while (v > cur) {
            int seen = (int) INTS.compareAndExchange(a, i, cur, v);
            if (seen == cur) {
                return cur;
            }
            cur = seen;
        }
        return cur;
    }

    /** Raises element {@code i} of {@code a} to {@code v} if it is below: a compare-and-swap that writes only when it raises. */
    public void atomicMax(LongArray a, int i, long v) {
        java.lang.foreign.MemorySegment m = a.getSegment();
        long cur = (long) LONG.getVolatile(m, 0L, (long) i);
        while (v > cur) {
            long seen = (long) LONG.compareAndExchange(m, 0L, (long) i, cur, v);
            if (seen == cur) {
                return;
            }
            cur = seen;
        }
    }

    /** Adds a run sees before it is judged: fewer than a quarter repeating the last index means atomics. */
    private static final int RUN_SAMPLE = 4096;

    private void run(int s, int i, long v) {
        if (runIndex[s] == i) {
            runSum[s] += v;
            runHits[s]++;
            hits++;
            return;
        }
        flush(s);
        if (++runAdds[s] == RUN_SAMPLE && runHits[s] < RUN_SAMPLE / 4) {
            modes[s] = ATOMIC;
            atomicAdd(targets[s], i, v);
            return;
        }
        runIndex[s] = i;
        runSum[s] = v;
    }

    private void flush(int s) {
        int i = runIndex[s];
        if (i >= 0) {
            if (targets[s] instanceof LongArray l) {
                LONG.getAndAdd(l.getSegment(), 0L, (long) i, runSum[s]);
            } else {
                INT.getAndAdd(((IntArray) targets[s]).getSegment(), 0L, (long) i, (int) runSum[s]);
            }
            runIndex[s] = -1;
        }
    }

    private static void atomicAdd(Object a, int i, long v) {
        if (a instanceof LongArray l) {
            LONG.getAndAdd(l.getSegment(), 0L, (long) i, v);
        } else {
            INT.getAndAdd(((IntArray) a).getSegment(), 0L, (long) i, (int) v);
        }
    }

    /** Adds every pending run to its array; call before anything reads the arrays. */
    public void flush() {
        for (int s = 0; s < count; s++) {
            if (modes[s] == RUNS) {
                flush(s);
            }
        }
    }

    public long[] allocateLongLocalArray(int n) {
        return new long[n];
    }
}
