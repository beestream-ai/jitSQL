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

import java.math.BigInteger;
import java.util.Arrays;

import ai.beestream.jitsql.columnar.Batch;
import ai.beestream.jitsql.kernels.Params;
import ai.beestream.jitsql.kernels.Reduce;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.TornadoExecutionResult;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.ProfilerMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * An aggregate over a whole table held on the device. Preparing loads the needed columns into the engine's
 * shared {@link DeviceTables} (decoding only those no earlier query loaded); every execution runs on them
 * and downloads only the reduced slots.
 */
final class ResidentAggregate implements Query {
    private final AggregatePlan p;
    private final Options o;
    /** Replay the plan as a CUDA graph: asked for, and the device is a CUDA one. */
    private final boolean graph;
    private final TornadoExecutionPlan plan;
    private final LongArray out;
    private final Launch launch;
    /** Host decode time of the table, when prepared. */
    final long decodeNs;
    private Timings last;

    ResidentAggregate(AggregatePlan p, Engine engine) {
        this.p = p;
        this.o = engine.options();
        this.graph = engine.cudaGraph();
        int rows = Math.toIntExact(p.table.rows());
        long[] dns = new long[1];
        Batch batch = engine.deviceTables().load(p.table, p.columns, dns);
        decodeNs = dns[0];

        int rpt = o.rowsPerThread() > 0 ? o.rowsPerThread() : 512;
        launch = Launch.of(rows, rpt, p.kernel);
        IntArray params = new IntArray(Params.SIZE);
        launch.set(params, p.kernel);
        LongArray partials = new LongArray(p.kernel.slots * launch.threads());
        out = new LongArray(p.kernel.slots * launch.chunks());

        String name = Engine.graphName("resident");
        TaskGraph g = new TaskGraph(name);
        KernelContext ctx = new KernelContext();
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, params, partials);
        p.kernel.addTo(g, "partial", ctx, batch.arrays(), partials, params);
        g.task("reduce", Reduce::chunks, ctx, partials, out, params);
        g.transferToHost(DataTransferMode.EVERY_EXECUTION, out);
        engine.deviceTables().consume(g, batch.arrays());
        WorkerGrid1D pg = new WorkerGrid1D(p.kernel.local);
        WorkerGrid1D rg = new WorkerGrid1D(Reduce.LOCAL);
        launch.grids(pg, rg, p.kernel);
        GridScheduler gs = new GridScheduler();
        gs.addWorkerGrid(name + ".partial", pg);
        gs.addWorkerGrid(name + ".reduce", rg);
        TornadoExecutionPlan ep = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs)
                .withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device())).withoutIntraPlanConcurrency();
        if (graph) {
            ep = ep.withCUDAGraph();
        }
        plan = o.profile() ? ep.withProfiler(ProfilerMode.SILENT) : ep;
    }

    @Override
    public Result execute() {
        long t0 = System.nanoTime();
        TornadoExecutionResult r = plan.execute();
        long gpu = System.nanoTime() - t0;
        BigInteger[] totals = new BigInteger[p.kernel.slots];
        Arrays.fill(totals, BigInteger.ZERO);
        AggregatePlan.addChunks(totals, out, launch.chunks(), p.kernel);
        Result res = p.finish(totals);
        long h2d = 0, kernel = 0, d2h = 0;
        if (o.profile()) {
            var pr = r.getProfilerResult();
            h2d = pr.getDeviceWriteTime();
            kernel = pr.getDeviceKernelTime();
            d2h = pr.getDeviceReadTime();
        }
        last = new Timings(System.nanoTime() - t0, 0, gpu, h2d, kernel, d2h);
        return res;
    }

    @Override
    public Timings timings() {
        return last;
    }
}
