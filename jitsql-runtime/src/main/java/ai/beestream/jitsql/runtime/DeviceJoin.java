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
import java.util.concurrent.Callable;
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
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * A plan (with or without joins) whose Parquet files are decoded on the GPU on every execution
 * ({@link DeviceReader}): nothing is decoded on the host, and only the files' compressed pages cross PCIe.
 *
 * <p>Each build table is read batch by batch into whole-table device arrays by a load plan, which keeps them on
 * the device. A build plan consumes them and runs every build. Then several probe plans, each on its own thread,
 * read batches of the probe table and probe and aggregate them, consuming the build arrays; a keyed aggregate
 * ends with a top-N plan.
 */
final class DeviceJoin implements Query {
    private final JoinPlan p;
    private final Options o;
    private final int rowsPerThread;
    private final ExecutorService pool;

    private final List<Load> loads = new ArrayList<>();
    private TornadoExecutionPlan buildPlan;
    private final List<List<ParquetTable.FileRows>> probeBatches;
    private final Probe[] probes;
    private TornadoExecutionPlan topPlan;
    private LongArray dcnt;
    private final Object distinctLock = new Object();
    private IntArray cand;
    private LongArray vals;

    /** Build-table rows that hash stages' probes read in place, and the load plan that holds each. */
    private final Map<Object, ImmutableTaskGraph> borrowedFrom = new java.util.IdentityHashMap<>();

    private final Object sums = new Object();
    private BigInteger[] totals;
    private Timings last;

    /** Reads one build table into whole-table arrays that stay on the device. */
    private final class Load {
        final DeviceReader reader;
        final List<List<ParquetTable.FileRows>> batches;
        final Batch table;
        final ImmutableTaskGraph graph;
        final TornadoExecutionPlan plan;

        Load(Table t, List<Column> cols) {
            batches = DeviceReader.batches(t, cols, o.batchFiles());
            reader = new DeviceReader(t, cols, DeviceReader.maxRows(batches));
            table = new Batch(cols, Math.toIntExact(t.rows()));
            String name = Engine.graphName("jload");
            TaskGraph g = new TaskGraph(name);
            GridScheduler gs = new GridScheduler();
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, table.arrays());
            reader.addTo(g, name, gs, "", targets(table));
            g.persistOnDevice(table.arrays());
            graph = g.snapshot();
            plan = new TornadoExecutionPlan(graph).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device()))
                    .withoutIntraPlanConcurrency();
        }

        void run() {
            int off = 0;
            for (List<ParquetTable.FileRows> b : batches) {
                reader.set(b, off);
                plan.execute();
                reader.check();
                off += reader.rows();
            }
        }
    }

    private static Map<String, Object> targets(Batch b) {
        Map<String, Object> m = new HashMap<>();
        b.columns().forEach(c -> m.put(c.name(), b.array(c.name())));
        return m;
    }

    /** Reads probe batches and probes them. */
    private final class Probe {
        final DeviceReader reader;
        final Batch batch;
        final IntArray params = new IntArray(Params.SIZE);
        IntArray dflags;
        final TornadoExecutionPlan plan;
        LongArray out;
        WorkerGrid1D pg;
        WorkerGrid1D rg;

        Probe(int stride, ImmutableTaskGraph build, Map<JoinPlan.Stage, Map<String, TornadoNativeArray>> stageArrays, LongArray[] slots) {
            reader = new DeviceReader(p.probe.table, p.probe.rowColumns, stride);
            batch = new Batch(p.probe.rowColumns, stride);
            String name = Engine.graphName("jdprobe");
            TaskGraph g = new TaskGraph(name);
            KernelContext ctx = new KernelContext();
            GridScheduler gs = new GridScheduler();
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, batch.arrays());
            g.transferToDevice(DataTransferMode.EVERY_EXECUTION, params);
            reader.addTo(g, name, gs, "r", targets(batch));
            Object[] in = ResidentJoin.inputArrays(p.probe, batch, stageArrays);
            List<Object> consumed = new ArrayList<>();
            for (int i = 0; i < in.length; i++) {
                if (!p.probe.inputs.index().get(i).equals("row")) {
                    consumed.add(in[i]);
                }
            }
            if (p.sink == JoinPlan.Sink.DENSE) {
                Launch max = Launch.of(stride, rowsPerThread, p.denseKernel);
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
                dflags = p.addDistinctProbe(new Tasks.Tornado(g, ctx, gs, name), in, slots[0], slots[1], stride, params);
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
            // Declared after the tasks: these arrays live in the build plan's device buffers, or (rows a hash
            // stage's probe reads) in a load plan's.
            Map<ImmutableTaskGraph, List<Object>> by = new java.util.IdentityHashMap<>();
            for (Object a : consumed) {
                ImmutableTaskGraph from = borrowedFrom.getOrDefault(a, build);
                List<Object> list = by.computeIfAbsent(from, k -> new ArrayList<>());
                if (!list.contains(a)) {
                    list.add(a);
                }
            }
            by.forEach((from, list) -> g.consumeFromDevice(from, list.toArray()));
            plan = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device()))
                    .withoutIntraPlanConcurrency();
        }

        void run(List<ParquetTable.FileRows> files) {
            reader.set(files, 0);
            int rows = reader.rows();
            Launch l = null;
            if (p.sink == JoinPlan.Sink.DENSE) {
                l = Launch.of(rows, rowsPerThread, p.denseKernel);
                l.set(params, p.denseKernel);
                l.grids(pg, rg, p.denseKernel);
            } else {
                params.set(Params.ROWS, rows);
            }
            if (dflags != null) {
                // Insert rounds of two batches must not interleave: a claim could overwrite a verified slot.
                synchronized (distinctLock) {
                    plan.execute();
                }
                p.checkDistinct(dflags);
            } else {
                plan.execute();
            }
            reader.check();
            if (l != null) {
                synchronized (sums) {
                    AggregatePlan.addChunks(totals, out, l.chunks(), p.denseKernel);
                }
            }
        }
    }

    DeviceJoin(JoinPlan p, Engine engine) {
        this.p = p;
        this.o = engine.options();
        int rpt = o.rowsPerThread() > 0 ? o.rowsPerThread() : 32;
        if (p.sink == JoinPlan.Sink.DENSE && o.rowsPerThread() <= 0) {
            // Roughly the rows of one batch: enough rows per thread that the partial sums fit.
            int files = Math.max(1, Table.parquet(p.probe.table).files().size());
            rpt = Launch.rowsPerThread(p.probe.table.rows() * Math.min(files, o.batchFiles()) / files, rpt, p.denseKernel);
        }
        this.rowsPerThread = rpt;
        this.pool = Executors.newFixedThreadPool(Math.max(1, o.plans()), r -> {
            Thread t = new Thread(r, "jitsql-device");
            t.setDaemon(true);
            return t;
        });

        // Whole build tables, read on the device.
        Map<Table, Set<Column>> need = new LinkedHashMap<>();
        for (JoinPlan.Stage s : p.stages) {
            // A build may read the probe table too (an aggregate of it): it reads the whole table on its own.
            need.computeIfAbsent(s.pipe.table, t -> new LinkedHashSet<>()).addAll(s.pipe.rowColumns);
        }
        Map<Table, Load> byTable = new HashMap<>();
        need.forEach((t, cols) -> {
            Load l = new Load(t, new ArrayList<>(cols));
            loads.add(l);
            byTable.put(t, l);
        });

        // The build plan: every build, and (keyed) zeroed per-key sums.
        Map<JoinPlan.Stage, Map<String, TornadoNativeArray>> stageArrays = new HashMap<>();
        List<Object> shared = new ArrayList<>();
        for (JoinPlan.Stage s : p.stages) {
            Map<String, TornadoNativeArray> m = s.allocate();
            shared.addAll(m.values());
            Load l = byTable.get(s.pipe.table);
            Map<String, TornadoNativeArray> b = s.borrowed(l.table);
            b.values().forEach(a -> borrowedFrom.put(a, l.graph));
            m.putAll(b);
            stageArrays.put(s, m);
        }
        LongArray[] slots = null;
        ImmutableTaskGraph build = null;
        if (!p.stages.isEmpty() || p.sink != JoinPlan.Sink.DENSE) {
            String name = Engine.graphName("jdbuild");
            TaskGraph g = new TaskGraph(name);
            KernelContext ctx = new KernelContext();
            GridScheduler gs = new GridScheduler();
            if (!shared.isEmpty()) {
                g.transferToDevice(DataTransferMode.FIRST_EXECUTION, shared.toArray());
            }
            int task = 0;
            for (JoinPlan.Stage s : p.stages) {
                s.addBuild(new Tasks.Tornado(g, ctx, gs, name), "build" + task++, ResidentJoin.inputArrays(s.pipe, byTable.get(s.pipe.table).table, stageArrays),
                        stageArrays.get(s));
            }
            if (p.sink == JoinPlan.Sink.DISTINCT) {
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
            for (Load l : loads) {
                g.consumeFromDevice(l.graph, l.table.arrays());
            }
            g.persistOnDevice(shared.toArray());
            build = g.snapshot();
            buildPlan = new TornadoExecutionPlan(build).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device()))
                    .withoutIntraPlanConcurrency();
        }

        probeBatches = DeviceReader.batches(p.probe.table, p.probe.rowColumns, o.batchFiles());
        int stride = DeviceReader.maxRows(probeBatches);
        probes = new Probe[Math.max(1, Math.min(o.plans(), probeBatches.size()))];
        for (int i = 0; i < probes.length; i++) {
            probes[i] = new Probe(stride, build, stageArrays, slots);
        }

        if (p.sink == JoinPlan.Sink.DISTINCT) {
            String fname = Engine.graphName("jdcount");
            TaskGraph f = new TaskGraph(fname);
            GridScheduler fg = new GridScheduler();
            p.addDistinctCount(new Tasks.Tornado(f, new KernelContext(), fg, fname), slots[0], slots[1]);
            f.consumeFromDevice(build, slots[0], slots[1]);
            dcnt = slots[1];
            topPlan = new TornadoExecutionPlan(f.snapshot()).withGridScheduler(fg).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device()));
        }
        if (p.sink == JoinPlan.Sink.KEYED) {
            int cands = ResidentJoin.TOP_THREADS * p.top.limit;
            cand = new IntArray(cands + (p.top.collect ? ResidentJoin.TOP_THREADS : 0));
            vals = new LongArray(cands * p.top.values);
            String fname = Engine.graphName("jdtop");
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
            Map<ImmutableTaskGraph, List<Object>> from = new java.util.IdentityHashMap<>();
            for (Object a : consumed) {
                List<Object> l = from.computeIfAbsent(borrowedFrom.getOrDefault(a, build), k -> new ArrayList<>());
                if (!l.contains(a)) {
                    l.add(a);
                }
            }
            from.forEach((g, l) -> f.consumeFromDevice(g, l.toArray()));
            GridScheduler fg = new GridScheduler();
            ResidentJoin.grid(fg, fname + ".top", ResidentJoin.TOP_THREADS, ResidentJoin.TOP_LOCAL);
            topPlan = new TornadoExecutionPlan(f.snapshot()).withGridScheduler(fg).withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device()));
        }
    }

    @Override
    public synchronized Result execute() {
        long t0 = System.nanoTime();
        if (p.sink == JoinPlan.Sink.DENSE) {
            synchronized (sums) {
                totals = new BigInteger[p.denseKernel.slots];
                Arrays.fill(totals, BigInteger.ZERO);
            }
        }
        try {
            // Build tables load at once, each on its own thread.
            run(loads.stream().<Callable<Void>>map(l -> () -> {
                l.run();
                return null;
            }).toList());
            if (buildPlan != null) {
                buildPlan.execute();
                p.stages.forEach(JoinPlan.Stage::check);
            }
            List<Callable<Void>> work = new ArrayList<>();
            for (int i = 0; i < probes.length; i++) {
                int pi = i;
                work.add(() -> {
                    for (int b = pi; b < probeBatches.size(); b += probes.length) {
                        probes[pi].run(probeBatches.get(b));
                    }
                    return null;
                });
            }
            run(work);
            Result res;
            if (p.sink == JoinPlan.Sink.DISTINCT) {
                topPlan.execute();
                res = p.finishDistinct(dcnt.getSegment().toArray(ValueLayout.JAVA_LONG));
            } else if (p.sink == JoinPlan.Sink.KEYED) {
                topPlan.execute();
                res = p.finishKeyed(cand.getSegment().toArray(ValueLayout.JAVA_INT), vals.getSegment().toArray(ValueLayout.JAVA_LONG));
            } else {
                synchronized (sums) {
                    res = p.dense.finish(totals);
                }
            }
            long ns = System.nanoTime() - t0;
            last = new Timings(ns, 0, ns, 0, 0, 0);
            return res;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
        }
    }

    private void run(List<Callable<Void>> tasks) throws InterruptedException, ExecutionException {
        if (tasks.isEmpty()) {
            return;
        }
        for (Future<Void> f : pool.invokeAll(tasks)) {
            f.get();
        }
    }

    @Override
    public Timings timings() {
        return last;
    }
}
