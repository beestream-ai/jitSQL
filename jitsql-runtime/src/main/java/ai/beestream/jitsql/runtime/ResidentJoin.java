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

import ai.beestream.jitsql.columnar.Batch;
import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.expr.DistinctKernel;
import ai.beestream.jitsql.kernels.Fill;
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
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * A join plan over tables held on the device, in the engine's shared {@link DeviceTables};
 * each execution resets the key-indexed arrays, runs the builds, then the probe and its aggregate, all in one
 * task graph, and downloads only the result.
 */
final class ResidentJoin implements Query {
    /** Threads of the grid-stride kernels (builds, keyed aggregate, fills). */
    static final int GRID = 1 << 21;
    static final int LOCAL = 256;
    /** Threads of the top-N pass. */
    static final int TOP_THREADS = 1 << 14;
    static final int TOP_LOCAL = 128;

    private final JoinPlan p;
    private final Options o;
    /** Replay the plan as a CUDA graph: asked for, and the device is a CUDA one. */
    private final boolean graph;
    private final TornadoExecutionPlan plan;
    final long decodeNs;
    private Timings last;

    // DENSE
    private LongArray out;
    private Launch launch;
    // DISTINCT
    private LongArray dcnt;
    /** Minima and maxima over many groups ({@link JoinPlan#newExtremes}), or null. */
    private int[] ext;
    private IntArray dflags;

    // KEYED
    private IntArray cand;
    private LongArray vals;

    ResidentJoin(JoinPlan p, Engine engine) {
        this.p = p;
        this.o = engine.options();
        this.graph = engine.cudaGraph();

        // Decode each table's needed columns once.
        Map<Table, Set<Column>> need = new LinkedHashMap<>();
        List<JoinPlan.Pipeline> pipes = new ArrayList<>();
        p.stages.forEach(s -> pipes.add(s.pipe));
        pipes.add(p.probe);
        for (JoinPlan.Pipeline pp : pipes) {
            need.computeIfAbsent(pp.table, t -> new LinkedHashSet<>()).addAll(pp.rowColumns);
        }
        Map<Table, Batch> batches = new HashMap<>();
        long[] dns = new long[1];
        for (var e : need.entrySet()) {
            batches.put(e.getKey(), engine.deviceTables().load(e.getKey(), new ArrayList<>(e.getValue()), dns));
        }
        decodeNs = dns[0];

        // Key-indexed arrays of every build.
        Map<JoinPlan.Stage, Map<String, TornadoNativeArray>> stageArrays = new HashMap<>();
        List<Object> owned = new ArrayList<>();
        for (JoinPlan.Stage s : p.stages) {
            Map<String, TornadoNativeArray> m = s.allocate();
            owned.addAll(m.values());
            m.putAll(s.borrowed(batches.get(s.pipe.table)));
            stageArrays.put(s, m);
        }

        String name = Engine.graphName("join");
        TaskGraph g = new TaskGraph(name);
        KernelContext ctx = new KernelContext();
        GridScheduler gs = new GridScheduler();
        if (!owned.isEmpty()) {
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, owned.toArray());
        }

        int task = 0;
        for (JoinPlan.Stage s : p.stages) {
            s.addBuild(new Tasks.Tornado(g, ctx, gs, name), "build" + task++, inputArrays(s.pipe, batches.get(s.pipe.table), stageArrays), stageArrays.get(s));
        }
        Object[] probeIn = inputArrays(p.probe, batches.get(p.probe.table), stageArrays);
        int rows = Math.toIntExact(p.probe.table.rows());
        if (p.sink == JoinPlan.Sink.DENSE) {
            int rpt = o.rowsPerThread() > 0 ? o.rowsPerThread() : 512;
            launch = Launch.of(rows, Launch.rowsPerThread(rows, rpt, p.denseKernel), p.denseKernel);
            IntArray params = new IntArray(Params.SIZE);
            launch.set(params, p.denseKernel);
            LongArray partials = new LongArray(p.denseKernel.slots * launch.threads());
            out = new LongArray(p.denseKernel.slots * launch.chunks());
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, params, partials);
            p.denseKernel.addTo(g, "partial", ctx, probeIn, partials, params);
            g.task("reduce", Reduce::chunks, ctx, partials, out, params);
            g.transferToHost(DataTransferMode.EVERY_EXECUTION, out);
            WorkerGrid1D pg = new WorkerGrid1D(p.denseKernel.local);
            WorkerGrid1D rg = new WorkerGrid1D(Reduce.LOCAL);
            launch.grids(pg, rg, p.denseKernel);
            gs.addWorkerGrid(name + ".partial", pg);
            gs.addWorkerGrid(name + ".reduce", rg);
        } else if (p.sink == JoinPlan.Sink.DISTINCT) {
            LongArray set = new LongArray(1 << p.distinct.bits);
            dcnt = new LongArray(p.distinct.groupCount);
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, set, dcnt);
            addFill(g, "dset", ctx, set, WireType.I64, 1 << p.distinct.bits, DistinctKernel.EMPTY, gs, name);
            addFill(g, "dzero", ctx, dcnt, WireType.I64, p.distinct.groupCount, 0, gs, name);
            ext = p.newExtremes();
            dflags = p.addDistinctProbe(new Tasks.Tornado(g, ctx, gs, name), probeIn, set, dcnt, ext, rows, params(g, rows, GRID, 0, 0));
            p.addDistinctCount(new Tasks.Tornado(g, ctx, gs, name), set, dcnt);
        } else {
            var k = p.keyed;
            LongArray[] slots = new LongArray[k.slots];
            for (int s = 0; s < k.slots; s++) {
                slots[s] = new LongArray(k.keys);
            }
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, (Object[]) slots);
            for (int s = 0; s < k.slots; s++) {
                addFill(g, "zero" + s, ctx, slots[s], WireType.I64, k.keys, 0, gs, name);
            }
            List<Object> args = new ArrayList<>(Arrays.asList(probeIn));
            args.addAll(Arrays.asList(slots));
            ext = p.newExtremes();
            if (ext != null) {
                g.transferToDevice(DataTransferMode.FIRST_EXECUTION, ext);
                addZeroInts(g, "zext", ctx, ext, ext.length, gs, name);
                args.add(ext);
            }
            args.add(params(g, rows, GRID, 0, 0));
            k.kernel.addTo(g, "aggregate", ctx, args.toArray());
            grid(gs, name + ".aggregate", GRID, LOCAL);

            int cands = TOP_THREADS * p.top.limit;
            cand = new IntArray(cands + (p.top.collect ? ResidentJoin.TOP_THREADS : 0));
            if ((long) cands * p.top.values > Integer.MAX_VALUE) {
                throw new UnsupportedOperationException("a top " + p.top.limit + " of " + p.top.values + " values per row needs more than 2^31 candidate values");
            }
            vals = new LongArray(Math.max(1, cands * p.top.values));
            List<Object> targs = new ArrayList<>(Arrays.asList(slots));
            for (int d = 0; d < p.deps.size(); d++) {
                targs.add(stageArrays.get(p.depStages.get(d)).get(p.deps.get(d).name()));
            }
            targs.add(cand);
            targs.add(vals);
            targs.add(params(g, k.keys, TOP_THREADS, 0, 0));
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, cand, vals);
            p.top.kernel.addTo(g, "top", ctx, targs.toArray());
            grid(gs, name + ".top", TOP_THREADS, TOP_LOCAL);
            g.transferToHost(DataTransferMode.EVERY_EXECUTION, cand, vals);
            if (ext != null) {
                g.transferToHost(DataTransferMode.EVERY_EXECUTION, ext);
            }
        }

        // The tables' columns are the engine's; the graph reads them in place.
        batches.values().forEach(b -> engine.deviceTables().consume(g, b.arrays()));
        TornadoExecutionPlan ep = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs)
                .withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device())).withoutIntraPlanConcurrency();
        if (graph) {
            ep = ep.withCUDAGraph();
        }
        plan = o.profile() ? ep.withProfiler(ProfilerMode.SILENT) : ep;
    }

    /** The arrays of a pipeline's inputs, in kernel order: its table's columns, then its builds' arrays. */
    static Object[] inputArrays(JoinPlan.Pipeline pp, Batch batch, Map<JoinPlan.Stage, Map<String, TornadoNativeArray>> stageArrays) {
        List<Column> cols = pp.inputs.columns();
        Object[] a = new Object[cols.size()];
        for (int i = 0; i < cols.size(); i++) {
            String n = cols.get(i).name();
            if (pp.inputs.index().get(i).equals("row")) {
                a[i] = batch.array(n);
            } else {
                for (JoinPlan.Stage s : pp.joins) {
                    TornadoNativeArray x = stageArrays.get(s).get(n);
                    if (x != null) {
                        a[i] = x;
                    }
                }
            }
            if (a[i] == null) {
                throw new IllegalStateException("no array for input " + n);
            }
        }
        return a;
    }

    static IntArray params(TaskGraph g, int rows, int grid, int fillN, int fillValue) {
        IntArray p = new IntArray(Params.SIZE);
        p.set(Params.ROWS, rows);
        p.set(Params.GRID, grid);
        p.set(Params.FILL_N, fillN);
        p.set(Params.FILL_VALUE, fillValue);
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, p);
        return p;
    }

    static void addFill(TaskGraph g, String task, KernelContext ctx, TornadoNativeArray a, WireType w, int n, long value, GridScheduler gs,
            String graph) {
        IntArray p = params(g, 0, GRID, n, (int) value);
        switch (w) {
            case I8 -> g.task(task, Fill::i8, ctx, (ByteArray) a, p);
            case I16 -> g.task(task, Fill::i16, ctx, (ShortArray) a, p);
            case I32 -> g.task(task, Fill::i32, ctx, (IntArray) a, p);
            case I64 -> g.task(task, Fill::i64, ctx, (LongArray) a, p);
        }
        grid(gs, graph + "." + task, GRID, LOCAL);
    }

    static void addZeroInts(TaskGraph g, String task, KernelContext ctx, int[] a, int n, GridScheduler gs, String graph) {
        IntArray p = params(g, 0, GRID, n, 0);
        g.task(task, Fill::ints, ctx, a, p);
        grid(gs, graph + "." + task, GRID, LOCAL);
    }

    static void grid(GridScheduler gs, String task, int threads, int local) {
        WorkerGrid1D w = new WorkerGrid1D(threads);
        w.setLocalWork(local, 1, 1);
        w.setGlobalWork((threads + (long) local - 1) / local * local, 1, 1);
        gs.addWorkerGrid(task, w);
    }

    @Override
    public Result execute() {
        long t0 = System.nanoTime();
        TornadoExecutionResult r = plan.execute();
        long gpu = System.nanoTime() - t0;
        p.stages.forEach(JoinPlan.Stage::check);
        Result res;
        if (p.sink == JoinPlan.Sink.DENSE) {
            BigInteger[] totals = new BigInteger[p.denseKernel.slots];
            Arrays.fill(totals, BigInteger.ZERO);
            AggregatePlan.addChunks(totals, out, launch.chunks(), p.denseKernel);
            res = p.dense.finish(totals);
        } else if (p.sink == JoinPlan.Sink.DISTINCT) {
            p.checkDistinct(dflags);
            res = p.finishDistinct(dcnt.getSegment().toArray(ValueLayout.JAVA_LONG), ext);
        } else {
            res = p.finishKeyed(cand.getSegment().toArray(ValueLayout.JAVA_INT), vals.getSegment().toArray(ValueLayout.JAVA_LONG), ext);
        }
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
