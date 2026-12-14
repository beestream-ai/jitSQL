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

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import ai.beestream.jitsql.columnar.Batch;
import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.Table;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.ImmutableTaskGraph;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * The engine's device-resident columns, shared by every resident query: each column of a table is decoded
 * and uploaded once, the first time a query needs it, and stays on the device until the engine closes.
 *
 * <p>A load decodes the columns not yet resident and uploads them with a producer plan of its own, which
 * keeps them on the device ({@code persistOnDevice}). A query's plan then reads them in place
 * ({@code consumeFromDevice} of the producer), so queries over the same table hold one copy of it between
 * them, not one each.
 */
final class DeviceTables implements AutoCloseable {
    private final Engine engine;
    private final Map<String, TornadoNativeArray> arrays = new LinkedHashMap<>();
    private final Map<Object, ImmutableTaskGraph> producerOf = new IdentityHashMap<>();
    private final List<TornadoExecutionPlan> producers = new ArrayList<>();
    private long bytes;

    DeviceTables(Engine engine) {
        this.engine = engine;
    }

    private static String key(Table t, Column c) {
        return t.def().name() + "." + c.name();
    }

    /**
     * The table's {@code columns} on the device, decoding and uploading those not resident yet; returns a
     * batch over the shared arrays and adds the host decode time of this call to {@code decodeNs[0]}.
     */
    synchronized Batch load(Table t, List<Column> columns, long[] decodeNs) {
        List<Column> missing = new ArrayList<>();
        for (Column c : columns) {
            if (!arrays.containsKey(key(t, c))) {
                missing.add(c);
            }
        }
        int rows = Math.toIntExact(t.rows());
        if (!missing.isEmpty()) {
            Batch b = new Batch(missing, rows);
            long d0 = System.nanoTime();
            engine.decode(t, t.rowGroups(), missing, b);
            decodeNs[0] += System.nanoTime() - d0;

            Options o = engine.options();
            String name = Engine.graphName("table");
            TaskGraph g = new TaskGraph(name);
            KernelContext ctx = new KernelContext();
            GridScheduler gs = new GridScheduler();
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, b.arrays());
            // A plan allocates only buffers some task uses: one empty fill per column keeps each.
            for (int i = 0; i < missing.size(); i++) {
                Column c = missing.get(i);
                ResidentJoin.addFill(g, "keep" + i, ctx, b.array(c.name()), c.wire(), 0, 0, gs, name);
            }
            g.persistOnDevice(b.arrays());
            ImmutableTaskGraph graph = g.snapshot();
            TornadoExecutionPlan plan = new TornadoExecutionPlan(graph).withGridScheduler(gs)
                    .withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device())).withoutIntraPlanConcurrency();
            plan.execute();
            producers.add(plan);
            for (Column c : missing) {
                TornadoNativeArray a = b.array(c.name());
                arrays.put(key(t, c), a);
                producerOf.put(a, graph);
                bytes += a.getNumBytesOfSegment();
            }
        }
        List<TornadoNativeArray> out = new ArrayList<>();
        columns.forEach(c -> out.add(arrays.get(key(t, c))));
        return Batch.of(columns, out, rows);
    }

    /**
     * Declares on {@code g} that it reads the resident arrays among {@code used} in place; call it after
     * adding the graph's tasks.
     */
    synchronized void consume(TaskGraph g, Object... used) {
        Map<ImmutableTaskGraph, List<Object>> by = new IdentityHashMap<>();
        for (Object a : used) {
            ImmutableTaskGraph p = producerOf.get(a);
            if (p != null && !by.computeIfAbsent(p, k -> new ArrayList<>()).contains(a)) {
                by.get(p).add(a);
            }
        }
        by.forEach((p, list) -> g.consumeFromDevice(p, list.toArray()));
    }

    /** True if {@code a} is a resident array (so a query must not upload it itself). */
    synchronized boolean resident(Object a) {
        return producerOf.containsKey(a);
    }

    /** Device bytes of the resident columns. */
    synchronized long bytes() {
        return bytes;
    }

    @Override
    public synchronized void close() {
        for (TornadoExecutionPlan p : producers) {
            try {
                p.freeDeviceMemory();
                p.close();
            } catch (Exception e) {
                // The device goes away with the process.
            }
        }
        producers.clear();
        arrays.clear();
        producerOf.clear();
    }
}
