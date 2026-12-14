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
package ai.beestream.jitsql.runtime;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.expr.CpuKernel;
import ai.beestream.jitsql.expr.Generated;
import ai.beestream.jitsql.kernels.Params;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * Build steps recorded for the host: {@link #run} executes them in order, each kernel on all workers of the
 * pool, one after the other (the barrier a task graph puts between tasks). Kernels run as {@link #grid}
 * virtual threads, a few per worker so that uneven ranges even out.
 */
final class CpuTasks implements Tasks {
    final ExecutorService pool;
    final int workers;
    final int grid;
    private final List<Runnable> steps = new ArrayList<>();

    CpuTasks(ExecutorService pool, int workers) {
        this.pool = pool;
        this.workers = workers;
        this.grid = workers * 4;
    }

    @Override
    public void fill(String task, TornadoNativeArray a, WireType w, int n, long value) {
        steps.add(() -> fill(pool, workers, a, w, n, value));
    }

    @Override
    public void zeroInts(String task, int[] a, int n) {
        steps.add(() -> java.util.Arrays.fill(a, 0, n, 0));
    }

    @Override
    public void kernel(String task, Generated k, Object... args) {
        CpuKernel c = k.cpu();
        // The kernel's parameters, its last argument, name its grid: run as many virtual threads.
        IntArray p = (IntArray) args[args.length - 1];
        steps.add(() -> c.run(pool, workers, p.get(Params.GRID), args));
    }

    @Override
    public void rounds(String task, int max, Generated claim, Generated verify, Generated unplaced, IntArray flags, Object... args) {
        CpuKernel c = claim.cpu();
        CpuKernel v = verify.cpu();
        CpuKernel n = unplaced.cpu();
        IntArray p = (IntArray) args[args.length - 1];
        steps.add(() -> {
            int threads = p.get(Params.GRID);
            for (int r = 0; r < max; r++) {
                c.run(pool, workers, threads, args);
                v.run(pool, workers, threads, args);
                flags.set(1, 0);
                n.run(pool, workers, threads, args);
                if (flags.get(1) == 0) {
                    return;
                }
            }
        });
    }

    @Override
    public IntArray params(int rows) {
        return params(rows, grid);
    }

    static IntArray params(int rows, int grid) {
        IntArray p = new IntArray(Params.SIZE);
        p.set(Params.ROWS, rows);
        p.set(Params.GRID, grid);
        p.set(Params.THREADS, grid);
        return p;
    }

    @Override
    public void toDevice(Object... arrays) {
    }

    @Override
    public void toHost(Object... arrays) {
    }

    /** Runs the recorded steps in order. */
    void run() {
        steps.forEach(Runnable::run);
    }

    /** Sets {@code a[0, n)} to {@code value}, in parallel stretches. */
    static void fill(ExecutorService pool, int workers, TornadoNativeArray a, WireType w, int n, long value) {
        MemorySegment s = a.getSegment();
        int parts = n < (1 << 16) ? 1 : workers;
        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < parts; i++) {
            long from = (long) n * i / parts;
            long to = (long) n * (i + 1) / parts;
            tasks.add(() -> {
                switch (w) {
                    case I8 -> s.asSlice(from, to - from).fill((byte) value);
                    case I16 -> {
                        for (long j = from; j < to; j++) {
                            s.setAtIndex(ValueLayout.JAVA_SHORT, j, (short) value);
                        }
                    }
                    case I32 -> {
                        if (value == 0 || value == -1) {
                            s.asSlice(from * 4, (to - from) * 4).fill((byte) value);
                        } else {
                            for (long j = from; j < to; j++) {
                                s.setAtIndex(ValueLayout.JAVA_INT, j, (int) value);
                            }
                        }
                    }
                    case I64 -> {
                        if (value == 0 || value == -1) {
                            s.asSlice(from * 8, (to - from) * 8).fill((byte) value);
                        } else {
                            for (long j = from; j < to; j++) {
                                s.setAtIndex(ValueLayout.JAVA_LONG, j, value);
                            }
                        }
                    }
                }
                return null;
            });
        }
        if (parts == 1) {
            try {
                tasks.get(0).call();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            return;
        }
        try {
            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
        }
    }
}
