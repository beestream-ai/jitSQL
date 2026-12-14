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

import java.lang.foreign.ValueLayout;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import ai.beestream.jitsql.columnar.Batch;
import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.expr.DistinctKernel;
import ai.beestream.jitsql.kernels.Params;
import ai.beestream.jitsql.kernels.Reduce;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.Table;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.ImmutableTaskGraph;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.TornadoExecutionResult;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.ProfilerMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * A join plan read from the files on every execution. The build tables are decoded whole and uploaded by one
 * plan that runs every build and keeps the key-indexed arrays on the device ({@code persistOnDevice}). The
 * probe table then streams in batches through two plans that consume those arrays across plans: while the GPU
 * probes one batch, the host decodes the next. A dense aggregate returns each batch's reduced slots; a keyed
 * one adds into device arrays that a last top-N plan reads.
 */
final class StreamedJoin implements Query {
    private final JoinPlan p;
    private final Engine engine;
    private final Options o;
    private final int rowsPerThread;
    private final ExecutorService gpu = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "jitsql-gpu");
        t.setDaemon(true);
        return t;
    });
    /** Build tables, decoded whole on each execution. */
    private final Map<Table, Batch> buildTables = new LinkedHashMap<>();
    private final TornadoExecutionPlan buildPlan;
    private final Pipe[] pipes = new Pipe[2];
    private TornadoExecutionPlan topPlan;
    private IntArray cand;
    private LongArray vals;

    private final Object sums = new Object();
    private LongArray dcnt;
    private BigInteger[] totals;
    private long h2d, kernel, d2h;
    private Timings last;

    StreamedJoin(JoinPlan p, Engine engine) {
        this.p = p;
        this.engine = engine;
        this.o = engine.options();
        int rpt = o.rowsPerThread() > 0 ? o.rowsPerThread() : 32;
        this.rowsPerThread = p.sink == JoinPlan.Sink.DENSE && o.rowsPerThread() <= 0 ? Launch.rowsPerThread(o.batchRows(), rpt, p.denseKernel) : rpt;
        for (Table.RowGroup rg : p.probe.table.rowGroups()) {
            if (rg.rows() > o.batchRows()) {
                throw new IllegalArgumentException("a row group of " + rg.rows() + " rows exceeds the batch of " + o.batchRows() + " rows");
            }
        }
        Map<Table, Set<Column>> need = new LinkedHashMap<>();
        for (JoinPlan.Stage s : p.stages) {
            // A build may read the probe table too (an aggregate of it): it reads the whole table on its own.
            need.computeIfAbsent(s.pipe.table, t -> new LinkedHashSet<>()).addAll(s.pipe.rowColumns);
        }
        need.forEach((t, cols) -> buildTables.put(t, new Batch(new ArrayList<>(cols), Math.toIntExact(t.rows()))));

        // The build plan: resets and fills every key-indexed array, and (keyed) zeroes the per-key sums.
        Map<JoinPlan.Stage, Map<String, TornadoNativeArray>> stageArrays = new HashMap<>();
        List<Object> shared = new ArrayList<>();
        List<Object> borrowed = new ArrayList<>();
        for (JoinPlan.Stage s : p.stages) {
            Map<String, TornadoNativeArray> m = s.allocate();
            shared.addAll(m.values());
            Map<String, TornadoNativeArray> b = s.borrowed(buildTables.get(s.pipe.table));
            b.values().forEach(x -> {
                if (!borrowed.contains(x)) {
                    borrowed.add(x);
                }
            });
            m.putAll(b);
            stageArrays.put(s, m);
        }
        String name = Engine.graphName("jbuild");
        TaskGraph g = new TaskGraph(name);
        KernelContext ctx = new KernelContext();
        GridScheduler gs = new GridScheduler();
        buildTables.values().forEach(b -> g.transferToDevice(DataTransferMode.EVERY_EXECUTION, b.arrays()));
        if (!shared.isEmpty()) {
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, shared.toArray());
        }
        int task = 0;
        for (JoinPlan.Stage s : p.stages) {
            s.addBuild(new Tasks.Tornado(g, ctx, gs, name), "build" + task++, ResidentJoin.inputArrays(s.pipe, buildTables.get(s.pipe.table), stageArrays), stageArrays.get(s));
        }
        // Hash stages' probes read the build tables' rows in place: they stay on the device too.
        shared.addAll(borrowed);
        LongArray[] slots = null;
        if (p.sink == JoinPlan.Sink.DISTINCT) {
            // The set and the counts: slots[0] and slots[1], reset by every build.
            slots = new LongArray[] {new LongArray(1 << p.distinct.bits), new LongArray(p.distinct.groupCount)};
            shared.addAll(Arrays.asList(slots));
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, (Object[]) slots);
            ResidentJoin.addFill(g, "dset", ctx, slots[0], WireType.I64, 1 << p.distinct.bits, DistinctKernel.EMPTY, gs, name);
            ResidentJoin.addFill(g, "dzero", ctx, slots[1], WireType.I64, p.distinct.groupCount, 0, gs, name);
        }
        if (p.sink == JoinPlan.Sink.KEYED) {
            slots = new LongArray[p.keyed.slots];
            for (int s = 0; s < slots.length; s++) {
                slots[s] = new LongArray(p.keyed.keys);
                shared.add(slots[s]);
            }
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, (Object[]) slots);
            for (int s = 0; s < slots.length; s++) {
                ResidentJoin.addFill(g, "zero" + s, ctx, slots[s], WireType.I64, p.keyed.keys, 0, gs, name);
            }
        }
        g.persistOnDevice(shared.toArray());
        ImmutableTaskGraph build = g.snapshot();
        buildPlan = profiled(new TornadoExecutionPlan(build).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device()))
                .withoutIntraPlanConcurrency());

        for (int i = 0; i < pipes.length; i++) {
            pipes[i] = new Pipe(build, stageArrays, slots);
        }

        if (p.sink == JoinPlan.Sink.DISTINCT) {
            String fname = Engine.graphName("jdcount");
            TaskGraph f = new TaskGraph(fname);
            GridScheduler fg = new GridScheduler();
            p.addDistinctCount(new Tasks.Tornado(f, new KernelContext(), fg, fname), slots[0], slots[1]);
            f.consumeFromDevice(build, slots[0], slots[1]);
            dcnt = slots[1];
            topPlan = profiled(new TornadoExecutionPlan(f.snapshot()).withGridScheduler(fg).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device())));
        }
        if (p.sink == JoinPlan.Sink.KEYED) {
            int cands = ResidentJoin.TOP_THREADS * p.top.limit;
            cand = new IntArray(cands + (p.top.collect ? ResidentJoin.TOP_THREADS : 0));
            vals = new LongArray(cands * p.top.values);
            String fname = Engine.graphName("jtop");
            TaskGraph f = new TaskGraph(fname);
            List<Object> targs = new ArrayList<>(Arrays.asList(slots));
            List<Object> consumed = new ArrayList<>(Arrays.asList(slots));
            for (int d = 0; d < p.deps.size(); d++) {
                TornadoNativeArray a = stageArrays.get(p.depStages.get(d)).get(p.deps.get(d).name());
                targs.add(a);
                consumed.add(a);
            }
            targs.add(cand);
            targs.add(vals);
            IntArray tp = new IntArray(Params.SIZE);
            tp.set(Params.ROWS, p.keyed.keys);
            tp.set(Params.GRID, ResidentJoin.TOP_THREADS);
            targs.add(tp);
            f.transferToDevice(DataTransferMode.FIRST_EXECUTION, tp, cand, vals);
            p.top.kernel.addTo(f, "top", new KernelContext(), targs.toArray());
            f.transferToHost(DataTransferMode.EVERY_EXECUTION, cand, vals);
            f.consumeFromDevice(build, consumed.toArray());
            GridScheduler fg = new GridScheduler();
            ResidentJoin.grid(fg, fname + ".top", ResidentJoin.TOP_THREADS, ResidentJoin.TOP_LOCAL);
            topPlan = profiled(new TornadoExecutionPlan(f.snapshot()).withGridScheduler(fg).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device())));
        }
    }

    private TornadoExecutionPlan profiled(TornadoExecutionPlan ep) {
        return o.profile() ? ep.withProfiler(ProfilerMode.SILENT) : ep;
    }

    /** One probe batch's arrays and the plan that probes and aggregates them. */
    private final class Pipe {
        final Batch batch;
        final IntArray params = new IntArray(Params.SIZE);
        IntArray dflags;
        final TornadoExecutionPlan plan;
        // DENSE
        LongArray out;
        WorkerGrid1D pg;
        WorkerGrid1D rg;
        // KEYED
        WorkerGrid1D kg;

        Pipe(ImmutableTaskGraph build, Map<JoinPlan.Stage, Map<String, TornadoNativeArray>> stageArrays, LongArray[] slots) {
            int cap = o.batchRows();
            batch = new Batch(p.probe.rowColumns, cap);
            String name = Engine.graphName("jprobe");
            TaskGraph g = new TaskGraph(name);
            KernelContext ctx = new KernelContext();
            GridScheduler gs = new GridScheduler();
            g.transferToDevice(DataTransferMode.EVERY_EXECUTION, batch.arrays());
            g.transferToDevice(DataTransferMode.EVERY_EXECUTION, params);
            Object[] in = ResidentJoin.inputArrays(p.probe, batch, stageArrays);
            List<Object> consumed = new ArrayList<>();
            for (int i = 0; i < in.length; i++) {
                if (!p.probe.inputs.index().get(i).equals("row")) {
                    consumed.add(in[i]);
                }
            }
            if (p.sink == JoinPlan.Sink.DENSE) {
                Launch max = Launch.of(cap, rowsPerThread, p.denseKernel);
                LongArray partials = new LongArray(p.denseKernel.slots * max.threads());
                out = new LongArray(p.denseKernel.slots * max.chunks());
                g.transferToDevice(DataTransferMode.FIRST_EXECUTION, partials);
                p.denseKernel.addTo(g, "partial", ctx, in, partials, params);
                g.task("reduce", Reduce::chunks, ctx, partials, out, params);
                g.transferToHost(DataTransferMode.EVERY_EXECUTION, out);
                pg = new WorkerGrid1D(p.denseKernel.local);
                rg = new WorkerGrid1D(Reduce.LOCAL);
                max.grids(pg, rg, p.denseKernel);
                gs.addWorkerGrid(name + ".partial", pg);
                gs.addWorkerGrid(name + ".reduce", rg);
            } else if (p.sink == JoinPlan.Sink.DISTINCT) {
                params.set(Params.GRID, ResidentJoin.GRID);
                dflags = p.addDistinctProbe(new Tasks.Tornado(g, ctx, gs, name), in, slots[0], slots[1], cap, params);
                consumed.add(slots[0]);
                consumed.add(slots[1]);
            } else {
                List<Object> args = new ArrayList<>(Arrays.asList(in));
                args.addAll(Arrays.asList(slots));
                args.add(params);
                params.set(Params.GRID, ResidentJoin.GRID);
                p.keyed.kernel.addTo(g, "aggregate", ctx, args.toArray());
                ResidentJoin.grid(gs, name + ".aggregate", ResidentJoin.GRID, ResidentJoin.LOCAL);
                consumed.addAll(Arrays.asList(slots));
            }
            // Declared after the tasks: these arrays live in the build plan's device buffers.
            g.consumeFromDevice(build, consumed.toArray());
            plan = profiled(new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device()))
                    .withoutIntraPlanConcurrency());
        }

        void run() {
            Launch l = null;
            if (p.sink == JoinPlan.Sink.DENSE) {
                l = Launch.of(batch.rows(), rowsPerThread, p.denseKernel);
                l.set(params, p.denseKernel);
                l.grids(pg, rg, p.denseKernel);
            } else {
                params.set(Params.ROWS, batch.rows());
            }
            TornadoExecutionResult r = plan.execute();
            if (dflags != null) {
                p.checkDistinct(dflags);
            }
            synchronized (sums) {
                if (l != null) {
                    AggregatePlan.addChunks(totals, out, l.chunks(), p.denseKernel);
                }
                account(r);
            }
        }
    }

    private void account(TornadoExecutionResult r) {
        if (o.profile()) {
            var pr = r.getProfilerResult();
            h2d += pr.getDeviceWriteTime();
            kernel += pr.getDeviceKernelTime();
            d2h += pr.getDeviceReadTime();
        }
    }

    @Override
    public synchronized Result execute() {
        long t0 = System.nanoTime();
        synchronized (sums) {
            if (p.sink == JoinPlan.Sink.DENSE) {
                totals = new BigInteger[p.denseKernel.slots];
                Arrays.fill(totals, BigInteger.ZERO);
            }
            h2d = kernel = d2h = 0;
        }
        long decodeNs = 0;
        long gpuNs = 0;
        try {
            long d0 = System.nanoTime();
            for (var e : buildTables.entrySet()) {
                engine.decode(e.getKey(), e.getKey().rowGroups(), e.getValue().columns(), e.getValue());
            }
            decodeNs += System.nanoTime() - d0;
            // One GPU thread runs the plans in submission order: the builds before any probe.
            Future<Long> built = gpu.submit(() -> {
                long g0 = System.nanoTime();
                TornadoExecutionResult r = buildPlan.execute();
                p.stages.forEach(JoinPlan.Stage::check);
                synchronized (sums) {
                    account(r);
                }
                return System.nanoTime() - g0;
            });
            List<List<Table.RowGroup>> batches = p.probe.table.batches(o.batchRows());
            @SuppressWarnings("unchecked")
            Future<Long>[] inFlight = new Future[pipes.length];
            for (int b = 0; b < batches.size(); b++) {
                int k = b % pipes.length;
                Pipe pipe = pipes[k];
                if (inFlight[k] != null) {
                    gpuNs += inFlight[k].get();
                }
                long b0 = System.nanoTime();
                engine.decode(p.probe.table, batches.get(b), p.probe.rowColumns, pipe.batch);
                decodeNs += System.nanoTime() - b0;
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
            gpuNs += built.get();
            Result res;
            if (p.sink == JoinPlan.Sink.DISTINCT) {
                long g0 = System.nanoTime();
                TornadoExecutionResult r = topPlan.execute();
                gpuNs += System.nanoTime() - g0;
                synchronized (sums) {
                    account(r);
                }
                res = p.finishDistinct(dcnt.getSegment().toArray(ValueLayout.JAVA_LONG));
            } else if (p.sink == JoinPlan.Sink.KEYED) {
                long g0 = System.nanoTime();
                TornadoExecutionResult r = topPlan.execute();
                gpuNs += System.nanoTime() - g0;
                synchronized (sums) {
                    account(r);
                }
                res = p.finishKeyed(cand.getSegment().toArray(ValueLayout.JAVA_INT), vals.getSegment().toArray(ValueLayout.JAVA_LONG));
            } else {
                synchronized (sums) {
                    res = p.dense.finish(totals);
                }
            }
            synchronized (sums) {
                last = new Timings(System.nanoTime() - t0, decodeNs, gpuNs, h2d, kernel, d2h);
            }
            return res;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
        }
    }

    @Override
    public Timings timings() {
        return last;
    }
}
