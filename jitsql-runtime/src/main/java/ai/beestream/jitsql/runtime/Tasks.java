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

import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.expr.Generated;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * The steps of a plan's builds, in order, for a backend to run: a TornadoVM task graph on the GPU, or
 * {@link CpuTasks} on the host's cores.
 */
interface Tasks {
    /** Sets the first {@code n} elements of {@code a} to {@code value}. */
    void fill(String task, TornadoNativeArray a, WireType w, int n, long value);

    /** Zeroes the first {@code n} elements of {@code a}. */
    void zeroInts(String task, int[] a, int n);

    /** Runs the grid-stride kernel {@code k} over {@code args}. */
    void kernel(String task, Generated k, Object... args);

    /**
     * Claim and verify rounds of a hash insert, at most {@code max}, then {@code unplaced}, which adds the rows
     * left out to {@code flags[1]}. A backend that can read the count between rounds stops once it is zero.
     */
    default void rounds(String task, int max, Generated claim, Generated verify, Generated unplaced, IntArray flags, Object... args) {
        for (int r = 0; r < max; r++) {
            kernel(task + "c" + r, claim, args);
            kernel(task + "v" + r, verify, args);
        }
        kernel(task + "n", unplaced, args);
    }

    /** Kernel parameters for {@code rows} rows, with this backend's thread count. */
    IntArray params(int rows);

    /** Arrays the steps read that the host set up once. */
    void toDevice(Object... arrays);

    /** Arrays the host reads after every run. */
    void toHost(Object... arrays);

    /** A TornadoVM task graph: kernels on {@link ResidentJoin#GRID} threads in groups of {@link ResidentJoin#LOCAL}. */
    record Tornado(TaskGraph g, KernelContext ctx, GridScheduler gs, String graph) implements Tasks {
        @Override
        public void fill(String task, TornadoNativeArray a, WireType w, int n, long value) {
            ResidentJoin.addFill(g, task, ctx, a, w, n, value, gs, graph);
        }

        @Override
        public void zeroInts(String task, int[] a, int n) {
            ResidentJoin.addZeroInts(g, task, ctx, a, n, gs, graph);
        }

        @Override
        public void kernel(String task, Generated k, Object... args) {
            k.addTo(g, task, ctx, args);
            ResidentJoin.grid(gs, graph + "." + task, ResidentJoin.GRID, ResidentJoin.LOCAL);
        }

        @Override
        public IntArray params(int rows) {
            return ResidentJoin.params(g, rows, ResidentJoin.GRID, 0, 0);
        }

        @Override
        public void toDevice(Object... arrays) {
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, arrays);
        }

        @Override
        public void toHost(Object... arrays) {
            g.transferToHost(DataTransferMode.EVERY_EXECUTION, arrays);
        }
    }
}
