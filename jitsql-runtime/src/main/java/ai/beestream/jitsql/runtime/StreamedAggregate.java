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
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import ai.beestream.jitsql.columnar.Batch;
import ai.beestream.jitsql.kernels.Params;
import ai.beestream.jitsql.kernels.Reduce;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.Table;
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
 * An aggregate read from the files on every execution. Row groups go in batches of up to
 * {@link Options#batchRows()} rows through two pipelines: while the GPU uploads and aggregates one batch, the
 * host decodes the next into the other pipeline's arrays. Each batch returns its reduced slots, which the host
 * adds exactly.
 */
final class StreamedAggregate implements Query {
    private final AggregatePlan p;
    private final Engine engine;
    private final Options o;
    private final int rowsPerThread;
    private final Pipe[] pipes = new Pipe[2];
    private final ExecutorService gpu = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "jitsql-gpu");
        t.setDaemon(true);
        return t;
    });
    /** Guards the totals and device times, which the GPU thread adds to while {@link #execute} waits on it. */
    private final Object sums = new Object();
    private BigInteger[] totals;
    private long h2d, kernel, d2h;
    private Timings last;

    /** One batch's arrays and the execution plan that aggregates them. */
    private final class Pipe {
        final Batch batch;
        final IntArray params = new IntArray(Params.SIZE);
        final LongArray out;
        final WorkerGrid1D pg = new WorkerGrid1D(p.kernel.local);
        final WorkerGrid1D rg = new WorkerGrid1D(Reduce.LOCAL);
        final TornadoExecutionPlan plan;

        Pipe() {
            int cap = o.batchRows();
            batch = new Batch(p.columns, cap);
            Launch max = Launch.of(cap, rowsPerThread, p.kernel);
            LongArray partials = new LongArray(p.kernel.slots * max.threads());
            out = new LongArray(p.kernel.slots * max.chunks());
            String name = Engine.graphName("streamed");
            TaskGraph g = new TaskGraph(name);
            KernelContext ctx = new KernelContext();
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, partials);
            g.transferToDevice(DataTransferMode.EVERY_EXECUTION, batch.arrays());
            g.transferToDevice(DataTransferMode.EVERY_EXECUTION, params);
            p.kernel.addTo(g, "partial", ctx, batch.arrays(), partials, params);
            g.task("reduce", Reduce::chunks, ctx, partials, out, params);
            g.transferToHost(DataTransferMode.EVERY_EXECUTION, out);
            GridScheduler gs = new GridScheduler();
            gs.addWorkerGrid(name + ".partial", pg);
            gs.addWorkerGrid(name + ".reduce", rg);
            max.grids(pg, rg, p.kernel);
            TornadoExecutionPlan ep = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs)
                    .withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device()));
            plan = o.profile() ? ep.withProfiler(ProfilerMode.SILENT) : ep;
        }

        /** Aggregates the batch's filled rows and adds the reduced slots into the totals. */
        void run() {
            Launch l = Launch.of(batch.rows(), rowsPerThread, p.kernel);
            l.set(params, p.kernel);
            l.grids(pg, rg, p.kernel);
            TornadoExecutionResult r = plan.execute();
            synchronized (sums) {
                AggregatePlan.addChunks(totals, out, l.chunks(), p.kernel);
                if (o.profile()) {
                    var pr = r.getProfilerResult();
                    h2d += pr.getDeviceWriteTime();
                    kernel += pr.getDeviceKernelTime();
                    d2h += pr.getDeviceReadTime();
                }
            }
        }
    }

    StreamedAggregate(AggregatePlan p, Engine engine) {
        this.p = p;
        this.engine = engine;
        this.o = engine.options();
        // Many groups need more rows per thread, or the per-thread partial sums outgrow one array.
        this.rowsPerThread = o.rowsPerThread() > 0 ? o.rowsPerThread() : Launch.rowsPerThread(o.batchRows(), 32, p.kernel);
        for (Table.RowGroup rg : p.table.rowGroups()) {
            if (rg.rows() > o.batchRows()) {
                throw new IllegalArgumentException("a row group of " + rg.rows() + " rows exceeds the batch of " + o.batchRows() + " rows");
            }
        }
        for (int i = 0; i < pipes.length; i++) {
            pipes[i] = new Pipe();
        }
    }

    @Override
    public synchronized Result execute() {
        long t0 = System.nanoTime();
        synchronized (sums) {
            totals = new BigInteger[p.kernel.slots];
            Arrays.fill(totals, BigInteger.ZERO);
            h2d = kernel = d2h = 0;
        }
        List<List<Table.RowGroup>> batches = p.table.batches(o.batchRows());
        @SuppressWarnings("unchecked")
        Future<Long>[] inFlight = new Future[pipes.length];
        long decodeNs = 0;
        long gpuNs = 0;
        try {
            for (int b = 0; b < batches.size(); b++) {
                int k = b % pipes.length;
                Pipe pipe = pipes[k];
                if (inFlight[k] != null) {
                    gpuNs += inFlight[k].get();
                }
                long d0 = System.nanoTime();
                engine.decode(p.table, batches.get(b), p.columns, pipe.batch);
                decodeNs += System.nanoTime() - d0;
                inFlight[k] = gpu.submit(() -> {
                    long g0 = System.nanoTime();
                    pipe.run();
                    return System.nanoTime() - g0;
                });
            }
            for (Future<Long> f : inFlight) {
                if (f != null) {
                    gpuNs += f.get();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
        }
        Result res;
        synchronized (sums) {
            res = p.finish(totals);
            last = new Timings(System.nanoTime() - t0, decodeNs, gpuNs, h2d, kernel, d2h);
        }
        return res;
    }

    @Override
    public Timings timings() {
        return last;
    }
}
