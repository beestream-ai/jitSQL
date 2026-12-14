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
package vxspike;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.ImmutableTaskGraph;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;

/**
 * End-to-end Q3 and Q12 with decode overlapped with the GPU. Each run decodes the build tables (customer and
 * orders) and runs the build plan, then streams lineitem in batches through two buffer sets: the CPU decodes
 * batch i+1 while the GPU probes batch i. The build plan keeps the build arrays on the device
 * ({@code persistOnDevice}); the probe plans and Q3's final top-N plan consume them across plans
 * ({@code consumeFromDevice}). Q3's revenue array accumulates over all batches on the device; Q12's counts
 * come back per batch and are added on the host.
 *
 * <p>With {@code --decode cudf} nothing is decoded on the host. A state plan owns and zeroes the key-indexed build
 * arrays. Batch stages read customer and orders files with libcudf ({@link DeviceReader}) and scatter each batch
 * straight into them; several stages run at once, one thread each, since rows of different batches write
 * different keys. Probe plans then read their own lineitem batches the same way, again several at once.
 */
final class Pipelined {
    static final int LOCAL = Resident.LOCAL;
    static final int GRID = Resident.GRID;

    final Resident r;
    final int query;
    int batchRows;
    final int rowsPerThread;
    final List<Resident.Col> buildCols = new ArrayList<>();
    final List<Resident.Col> lineCols = new ArrayList<>();
    TornadoExecutionPlan buildPlan;
    TornadoExecutionPlan finalPlan;
    Probe[] probes = new Probe[2];
    int orderKeys;
    int custKeys;
    long q12Sums[] = new long[4];
    // GPU decode (--decode cudf).
    final boolean cudf;
    int batchFiles = 8;
    final Map<String, List<Path>> files = new java.util.HashMap<>();
    final Map<Path, Long> fileRows = new java.util.HashMap<>();

    // GPU decode: the build arrays' owner (zeroes them each run) and the batch stages that fill them.
    TornadoExecutionPlan statePlan;
    volatile Future<?> buildDone;
    int buildBatchFiles = 2;
    final List<Stage> custStages = new ArrayList<>();
    final List<Stage> orderStages = new ArrayList<>();

    /**
     * One build batch on the device: libcudf reads a batch of customer or orders files, the narrowing kernels fill
     * batch-sized arrays, and the build kernel scatters the batch's rows into the shared, key-indexed build arrays
     * (consumed from the state plan). Rows of different batches write different keys, so several stages run at once.
     */
    final class Stage {
        final String table;
        final DeviceReader reader;
        final IntArray sp = new IntArray(JoinKernels.SIZE);
        final TornadoExecutionPlan plan;

        Stage(String table, int id, int stride, ImmutableTaskGraph state, Object[] stateArrays, int backend, int device) throws Exception {
            this.table = table;
            List<Resident.Col> cols = buildCols.stream().filter(c -> c.table().equals(table)).toList();
            Map<String, Object> batch = new java.util.HashMap<>();
            for (Resident.Col c : cols) {
                batch.put(c.name(), switch (c.kind()) {
                    case KEY, CENTS32 -> new IntArray(stride);
                    case DATE16 -> new ShortArray(stride);
                    default -> new ByteArray(stride);
                });
            }
            reader = new DeviceReader(table, stride);
            String name = "s" + query + table.charAt(0) + id;
            TaskGraph g = new TaskGraph(name);
            GridScheduler gs = new GridScheduler();
            sp.set(JoinKernels.GRID, GRID);
            g.transferToDevice(DataTransferMode.EVERY_EXECUTION, sp);
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, batch.values().toArray());
            reader.addTo(g, name, gs, "", cols, batch, files.get(table).get(0), maxKeys());
            KernelContext ctx = new KernelContext();
            if (table.equals("customer")) {
                g.task("build", JoinKernels::q3Customers, ctx, (IntArray) batch.get("c_custkey"), (ByteArray) batch.get("c_mktsegment"), (ByteArray) stateArrays[3], sp);
                g.consumeFromDevice(state, stateArrays[3]);
            } else if (query == 3) {
                g.task("build", JoinKernels::q3Orders, ctx, (IntArray) batch.get("o_orderkey"), (IntArray) batch.get("o_custkey"), (ShortArray) batch.get("o_orderdate"),
                        (ByteArray) batch.get("o_shippriority"), (ByteArray) stateArrays[3], (ShortArray) stateArrays[0], (ByteArray) stateArrays[1], sp);
                g.consumeFromDevice(state, stateArrays[3], stateArrays[0], stateArrays[1]);
            } else {
                g.task("build", JoinKernels::q12Orders, ctx, (IntArray) batch.get("o_orderkey"), (ByteArray) batch.get("o_orderpriority"), (ByteArray) stateArrays[0], sp);
                g.consumeFromDevice(state, stateArrays[0]);
            }
            grid(gs, name, "build", GRID);
            plan = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(backend, device))
                    .withoutIntraPlanConcurrency();
        }

        void run(List<Path> b) {
            long rows = b.stream().mapToLong(fileRows::get).sum();
            reader.set(b, rows, 0);
            sp.set(table.equals("customer") ? JoinKernels.CUST_ROWS : JoinKernels.ORDER_ROWS, (int) rows);
            plan.execute();
            reader.check();
        }
    }

    /** Runs {@code batches} over {@code workers}, worker i taking batches i, i + n, ...; returns when all are done. */
    static <W> void fanOut(ExecutorService pool, List<W> workers, List<List<Path>> batches, java.util.function.BiConsumer<W, List<Path>> run) throws Exception {
        List<Future<?>> parts = new ArrayList<>();
        for (int i = 0; i < workers.size(); i++) {
            final W w = workers.get(i);
            final int wi = i;
            parts.add(pool.submit(() -> {
                for (int b = wi; b < batches.size(); b += workers.size()) {
                    run.accept(w, batches.get(b));
                }
                return null;
            }));
        }
        for (Future<?> f : parts) {
            f.get();
        }
    }

    /** Each key column's largest allowed value: the size, less one, of the array its values index. */
    Map<String, Integer> maxKeys() {
        return Map.of("o_orderkey", orderKeys - 1, "l_orderkey", orderKeys - 1, "o_custkey", Math.max(0, custKeys - 1), "c_custkey",
                Math.max(0, custKeys - 1));
    }

    /** One lineitem batch buffer set and its probe plan. */
    final class Probe {
        final Map<String, Object> cols = new java.util.HashMap<>();
        final IntArray params = new IntArray(JoinKernels.SIZE);
        final GridScheduler grids = new GridScheduler();
        final WorkerGrid1D probeGrid = new WorkerGrid1D(LOCAL);
        final WorkerGrid1D reduceGrid = new WorkerGrid1D(LOCAL);
        LongArray out;
        int chunks;
        TornadoExecutionPlan plan;
        DeviceReader reader;
        /** GPU decode: reads and narrows a batch, keeping it on the device; needs no build array, so it runs during the build. */
        TornadoExecutionPlan readPlan;
        final long[] sums = new long[4];
        ImmutableTaskGraph readGraph;

        Probe(int id, ImmutableTaskGraph build, Object[] shared, int backend, int device) throws Exception {
            for (Resident.Col c : lineCols) {
                cols.put(c.name(), switch (c.kind()) {
                    case KEY, CENTS32 -> new IntArray(batchRows);
                    case DATE16 -> new ShortArray(batchRows);
                    default -> new ByteArray(batchRows);
                });
            }
            String name = "p" + query + "_" + id;
            TaskGraph g = new TaskGraph(name);
            KernelContext ctx = new KernelContext();
            if (cudf) {
                // The batch's columns never leave the device: a read plan of their own fills them (libcudf, then the
                // narrowing kernels), and this plan consumes them, so reads can run before the build is done.
                Object[] colArrays = cols.values().toArray();
                String rname = "r" + query + "_" + id;
                TaskGraph rg = new TaskGraph(rname);
                GridScheduler rgs = new GridScheduler();
                rg.transferToDevice(DataTransferMode.FIRST_EXECUTION, colArrays);
                reader = new DeviceReader("lineitem", batchRows);
                reader.addTo(rg, rname, rgs, "", lineCols, cols, files.get("lineitem").get(0), maxKeys());
                rg.persistOnDevice(colArrays);
                readGraph = rg.snapshot();
                readPlan = new TornadoExecutionPlan(readGraph).withGridScheduler(rgs).withDevice(TornadoExecutionPlan.getDevice(backend, device))
                        .withoutIntraPlanConcurrency();
            } else {
                for (Resident.Col c : lineCols) {
                    g.transferToDevice(DataTransferMode.EVERY_EXECUTION, cols.get(c.name()));
                }
            }
            g.transferToDevice(DataTransferMode.EVERY_EXECUTION, params);
            params.set(JoinKernels.GRID, GRID);
            params.set(JoinKernels.ORDER_KEYS, orderKeys);
            probeGrid.setLocalWork(LOCAL, 1, 1);
            reduceGrid.setLocalWork(LOCAL, 1, 1);
            if (query == 3) {
                ShortArray dateByOrder = (ShortArray) shared[0];
                LongArray revenue = (LongArray) shared[2];
                g.task("probe", JoinKernels::q3Probe, ctx, (IntArray) cols.get("l_orderkey"), (IntArray) cols.get("l_extendedprice"),
                        (ByteArray) cols.get("l_discount"), (ShortArray) cols.get("l_shipdate"), dateByOrder, revenue, params);
                g.consumeFromDevice(build, dateByOrder, revenue);
                if (cudf) {
                    g.consumeFromDevice(readGraph, cols.values().toArray());
                }
                probeGrid.setGlobalWork(GRID, 1, 1);
            } else {
                ByteArray highByOrder = (ByteArray) shared[0];
                int maxThreads = (batchRows + rowsPerThread - 1) / rowsPerThread;
                LongArray lp = new LongArray(4 * maxThreads);
                out = new LongArray(4 * (maxThreads / Math.max(1, Resident.CHUNK_ROWS / rowsPerThread) + 1));
                g.transferToDevice(DataTransferMode.FIRST_EXECUTION, lp);
                g.task("probe", JoinKernels::q12Probe, ctx, (IntArray) cols.get("l_orderkey"), (ByteArray) cols.get("l_shipmode"),
                        (ShortArray) cols.get("l_commitdate"), (ShortArray) cols.get("l_receiptdate"), (ShortArray) cols.get("l_shipdate"), highByOrder, lp,
                        params);
                g.task("reduce", JoinKernels::reduceChunks, ctx, lp, out, params);
                g.transferToHost(DataTransferMode.EVERY_EXECUTION, out);
                g.consumeFromDevice(build, highByOrder);
                if (cudf) {
                    g.consumeFromDevice(readGraph, cols.values().toArray());
                }
                grids.addWorkerGrid(name + ".reduce", reduceGrid);
            }
            grids.addWorkerGrid(name + ".probe", probeGrid);
            plan = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(grids).withDevice(TornadoExecutionPlan.getDevice(backend, device))
                    .withoutIntraPlanConcurrency();
        }

        /** Reads {@code batch} on the device (GPU decode) and probes it. */
        void run(List<Path> batch) {
            long rows = batch.stream().mapToLong(fileRows::get).sum();
            reader.set(batch, rows, 0);
            readPlan.execute();
            reader.check();
            try {
                // Probing needs every order in the build arrays.
                buildDone.get();
            } catch (Exception e) {
                throw new IllegalStateException("build failed", e);
            }
            run((int) rows);
        }

        /** Probes the first {@code rows} rows of this buffer set (on the GPU thread). */
        void run(int rows) {
            params.set(JoinKernels.ROWS, rows);
            if (query == 12) {
                int threads = Math.max(1, (rows + rowsPerThread - 1) / rowsPerThread);
                int perChunk = Math.max(1, Resident.CHUNK_ROWS / rowsPerThread);
                chunks = (threads + perChunk - 1) / perChunk;
                params.set(JoinKernels.THREADS, threads);
                params.set(JoinKernels.SLOTS, 4);
                params.set(JoinKernels.CHUNK_THREADS, perChunk);
                params.set(JoinKernels.CHUNKS, chunks);
                probeGrid.setGlobalWork((threads + LOCAL - 1L) / LOCAL * LOCAL, 1, 1);
                reduceGrid.setGlobalWork(4L * chunks * LOCAL, 1, 1);
            }
            plan.execute();
            if (query == 12) {
                for (int s = 0; s < 4; s++) {
                    for (int c = 0; c < chunks; c++) {
                        sums[s] += out.get(s * chunks + c);
                    }
                }
            }
        }
    }

    Pipelined(int query, int batchRows, int rowsPerThread, boolean cudf) {
        this.cudf = cudf;
        this.query = query;
        this.batchRows = batchRows;
        this.rowsPerThread = rowsPerThread;
        r = new Resident(query, rowsPerThread, false, false, false);
        for (Resident.Col c : r.cols) {
            (c.table().equals("lineitem") ? lineCols : buildCols).add(c);
        }
    }

    private WorkerGrid1D grid(GridScheduler gs, String graph, String task, long global) {
        WorkerGrid1D g = new WorkerGrid1D(LOCAL);
        g.setLocalWork(LOCAL, 1, 1);
        g.setGlobalWork((global + LOCAL - 1) / LOCAL * LOCAL, 1, 1);
        gs.addWorkerGrid(graph + "." + task, g);
        return g;
    }

    /** Builds the build plan (persisting its arrays), the two probe plans and Q3's final plan. */
    void buildPlans(int backend, int device, int nProbes) throws Exception {
        orderKeys = r.maxOrderKey.get() + 1;
        custKeys = r.maxCustKey.get() + 1;
        IntArray params = new IntArray(JoinKernels.SIZE);
        params.set(JoinKernels.GRID, GRID);
        params.set(JoinKernels.TOP_THREADS, Resident.TOP_THREADS);
        params.set(JoinKernels.ORDER_KEYS, orderKeys);
        params.set(JoinKernels.CUST_KEYS, custKeys);
        params.set(JoinKernels.ORDER_ROWS, r.rows.get("orders"));
        if (query == 3) {
            params.set(JoinKernels.CUST_ROWS, r.rows.get("customer"));
        }
        String name = "b" + query;
        TaskGraph g = new TaskGraph(name);
        KernelContext ctx = new KernelContext();
        GridScheduler gs = new GridScheduler();
        if (!cudf) {
            for (Resident.Col c : buildCols) {
                g.transferToDevice(DataTransferMode.EVERY_EXECUTION, r.a(c.name()));
            }
        }
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, params);
        Object[] shared;
        if (query == 3) {
            ByteArray inSegment = new ByteArray(custKeys);
            ShortArray dateByOrder = new ShortArray(orderKeys);
            ByteArray priorityByOrder = new ByteArray(orderKeys);
            LongArray revenue = new LongArray(orderKeys);
            shared = new Object[] { dateByOrder, priorityByOrder, revenue };
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, inSegment, dateByOrder, priorityByOrder, revenue);
            g.task("zeroSeg", JoinKernels::zeroCustBytes, ctx, inSegment, params);
            g.task("zeroDate", JoinKernels::zeroOrderShorts, ctx, dateByOrder, params);
            g.task("zeroRev", JoinKernels::zeroLong, ctx, revenue, params);
            if (cudf) {
                // The batch stages build from here; the state plan only owns and zeroes the arrays.
                shared = new Object[] { dateByOrder, priorityByOrder, revenue, inSegment };
                // A plan only allocates buffers some task references, and the stages consume this one.
                g.task("zeroPrio", JoinKernels::zeroOrderBytes, ctx, priorityByOrder, params);
                for (String t : new String[] { "zeroSeg", "zeroDate", "zeroRev", "zeroPrio" }) {
                    grid(gs, name, t, GRID);
                }
            } else {
            g.task("customers", JoinKernels::q3Customers, ctx, (IntArray) r.a("c_custkey"), (ByteArray) r.a("c_mktsegment"), inSegment, params);
            g.task("orders", JoinKernels::q3Orders, ctx, (IntArray) r.a("o_orderkey"), (IntArray) r.a("o_custkey"), (ShortArray) r.a("o_orderdate"),
                    (ByteArray) r.a("o_shippriority"), inSegment, dateByOrder, priorityByOrder, params);
            for (String t : new String[] { "zeroSeg", "zeroDate", "zeroRev", "customers", "orders" }) {
                grid(gs, name, t, GRID);
            }
            }
        } else {
            ByteArray highByOrder = new ByteArray(orderKeys);
            shared = new Object[] { highByOrder };
            g.transferToDevice(DataTransferMode.FIRST_EXECUTION, highByOrder);
            g.task("zero", JoinKernels::zeroOrderBytes, ctx, highByOrder, params);
            grid(gs, name, "zero", GRID);
            if (!cudf) {
                g.task("build", JoinKernels::q12Orders, ctx, (IntArray) r.a("o_orderkey"), (ByteArray) r.a("o_orderpriority"), highByOrder, params);
                grid(gs, name, "build", GRID);
            }
        }
        g.persistOnDevice(shared);
        ImmutableTaskGraph build = g.snapshot();
        buildPlan = new TornadoExecutionPlan(build).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(backend, device))
                .withoutIntraPlanConcurrency();
        if (cudf) {
            statePlan = buildPlan;
            for (String t : query == 3 ? new String[] { "customer", "orders" } : new String[] { "orders" }) {
                int stride = (int) DeviceReader.batches(files.get(t), buildBatchFiles).stream().mapToLong(b -> b.stream().mapToLong(fileRows::get).sum()).max()
                        .orElse(1);
                for (int i = 0; i < nProbes; i++) {
                    (t.equals("customer") ? custStages : orderStages).add(new Stage(t, i, stride, build, shared, backend, device));
                }
            }
        }
        probes = new Probe[nProbes];
        for (int i = 0; i < nProbes; i++) {
            probes[i] = new Probe(i, build, shared, backend, device);
        }
        if (query == 3) {
            int cands = Resident.TOP_THREADS * JoinKernels.TOP_K;
            r.candKey = new IntArray(cands);
            r.candRevenue = new LongArray(cands);
            r.candDate = new IntArray(cands);
            r.candPriority = new IntArray(cands);
            String fname = "f3";
            TaskGraph f = new TaskGraph(fname);
            f.transferToDevice(DataTransferMode.FIRST_EXECUTION, params);
            f.task("top", JoinKernels::topRevenue, ctx, (LongArray) shared[2], (ShortArray) shared[0], (ByteArray) shared[1], r.candKey, r.candRevenue,
                    r.candDate, r.candPriority, params);
            f.transferToHost(DataTransferMode.EVERY_EXECUTION, r.candKey, r.candRevenue, r.candDate, r.candPriority);
            f.consumeFromDevice(build, shared);
            GridScheduler fg = new GridScheduler();
            grid(fg, fname, "top", Resident.TOP_THREADS);
            finalPlan = new TornadoExecutionPlan(f.snapshot()).withGridScheduler(fg).withDevice(TornadoExecutionPlan.getDevice(backend, device));
        }
    }

    long decode(ExecutorService pool, List<Callable<Void>> tasks) throws Exception {
        long t0 = System.nanoTime();
        for (Future<Void> f : pool.invokeAll(tasks)) {
            f.get();
        }
        return System.nanoTime() - t0;
    }

    List<Callable<Void>> buildTasks() {
        List<Callable<Void>> tasks = new ArrayList<>();
        for (Resident.Col c : buildCols) {
            int off = 0;
            for (Lineitem.RowGroup rg : r.rowGroups.get(c.table())) {
                final int o = off;
                tasks.add(Main.task(() -> {
                    long d0 = System.nanoTime();
                    r.decodeInto(rg, c, o, r.a(c.name()));
                    if (Resident.DEBUG) {
                        Resident.COL_NS.merge(c.name(), System.nanoTime() - d0, Long::sum);
                    }
                }));
                off += rg.rows();
            }
        }
        return tasks;
    }

    /** One end-to-end run; returns {total, decode wall, gpu wall} in ns. */
    long[] runOnce(ExecutorService pool, ExecutorService gpu) throws Exception {
        long t0 = System.nanoTime();
        long decodeNs = decode(pool, buildTasks());
        long[] gpuNs = new long[1];
        q12Sums = new long[4];
        Future<?> build = gpu.submit(() -> {
            long g0 = System.nanoTime();
            buildPlan.execute();
            gpuNs[0] += System.nanoTime() - g0;
        });
        List<List<Lineitem.RowGroup>> batches = new ArrayList<>();
        List<Lineitem.RowGroup> cur = new ArrayList<>();
        long curRows = 0;
        for (Lineitem.RowGroup rg : r.rowGroups.get("lineitem")) {
            if (curRows + rg.rows() > batchRows && !cur.isEmpty()) {
                batches.add(cur);
                cur = new ArrayList<>();
                curRows = 0;
            }
            cur.add(rg);
            curRows += rg.rows();
        }
        if (!cur.isEmpty()) {
            batches.add(cur);
        }
        @SuppressWarnings("unchecked")
        Future<?>[] inFlight = new Future[2];
        for (int b = 0; b < batches.size(); b++) {
            Probe p = probes[b % 2];
            if (inFlight[b % 2] != null) {
                inFlight[b % 2].get();
            }
            List<Callable<Void>> tasks = new ArrayList<>();
            int off = 0;
            for (Lineitem.RowGroup rg : batches.get(b)) {
                for (Resident.Col c : lineCols) {
                    final int o = off;
                    tasks.add(Main.task(() -> {
                        long d0 = System.nanoTime();
                        r.decodeInto(rg, c, o, p.cols.get(c.name()));
                        if (Resident.DEBUG) {
                            Resident.COL_NS.merge(c.name(), System.nanoTime() - d0, Long::sum);
                        }
                    }));
                }
                off += rg.rows();
            }
            decodeNs += decode(pool, tasks);
            // Keys index the build arrays on the device: every probe key must be within the orders' key range.
            if (r.maxOrderKey.get() >= orderKeys) {
                throw new IllegalStateException("lineitem order key " + r.maxOrderKey.get() + " outside the orders' key range");
            }
            final int rows = off;
            inFlight[b % 2] = gpu.submit(() -> {
                long g0 = System.nanoTime();
                p.run(rows);
                gpuNs[0] += System.nanoTime() - g0;
            });
        }
        for (Future<?> f : inFlight) {
            if (f != null) {
                f.get();
            }
        }
        build.get();
        for (Probe p : probes) {
            for (int s = 0; s < 4; s++) {
                q12Sums[s] += p.sums[s];
                p.sums[s] = 0;
            }
        }
        if (query == 3) {
            gpu.submit(() -> {
                long g0 = System.nanoTime();
                finalPlan.execute();
                gpuNs[0] += System.nanoTime() - g0;
            }).get();
        }
        if (Resident.DEBUG) {
            System.out.println("  decode cpu ms per column: " + Resident.COL_NS.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue() / 1_000_000)
                    .collect(java.util.stream.Collectors.joining(" ")));
            Resident.COL_NS.clear();
        }
        return new long[] { System.nanoTime() - t0, decodeNs, gpuNs[0] };
    }

    /** One end-to-end run with GPU decode; returns {total, 0, total} in ns (no host decode). */
    ExecutorService stagePool = Executors.newSingleThreadExecutor();
    ExecutorService stagePool2;

    long[] runOnceCudf(ExecutorService probePool) throws Exception {
        long t0 = System.nanoTime();
        q12Sums = new long[4];
        statePlan.execute();
        // The build runs beside the lineitem reads: customers mark the segment before any order looks it up, and
        // each probe waits for the whole build after reading its batch.
        buildDone = stagePool.submit(() -> {
            if (query == 3) {
                fanOut(stagePool2, custStages, DeviceReader.batches(files.get("customer"), buildBatchFiles), Stage::run);
            }
            fanOut(stagePool2, orderStages, DeviceReader.batches(files.get("orders"), buildBatchFiles), Stage::run);
            return null;
        });
        fanOut(probePool, java.util.Arrays.asList(probes), DeviceReader.batches(files.get("lineitem"), batchFiles), Probe::run);
        buildDone.get();
        for (Probe p : probes) {
            for (int s = 0; s < 4; s++) {
                q12Sums[s] += p.sums[s];
                p.sums[s] = 0;
            }
        }
        if (query == 3) {
            finalPlan.execute();
        }
        long ns = System.nanoTime() - t0;
        return new long[] { ns, 0, ns };
    }

    static void run(Map<String, String> a) throws Exception {
        int query = Integer.parseInt(a.get("query"));
        if (query != 3 && query != 12) {
            throw new IllegalArgumentException("pipelined mode runs Q3 and Q12 (Q1 and Q6 use the batched default)");
        }
        Path data = Path.of(a.get("data"));
        int runs = Integer.parseInt(a.getOrDefault("runs", "9"));
        int warmups = Integer.parseInt(a.getOrDefault("warmup", "1"));
        int threads = Integer.parseInt(a.getOrDefault("threads", "128"));
        int rpt = Integer.parseInt(a.getOrDefault("rows-per-thread", "512"));
        int batchRows = Integer.parseInt(a.getOrDefault("batch-rows", "16777216"));
        String[] dev = a.getOrDefault("device", "0:0").split(":");
        Path answers = Resident.answer(a, query);
        Path outFile = a.containsKey("out") ? Path.of(a.get("out")) : null;

        boolean cudf = a.getOrDefault("decode", "cpu").equals("cudf");
        int nProbes = Integer.parseInt(a.getOrDefault("plans", cudf ? "3" : "2"));
        Pipelined p = new Pipelined(query, batchRows, rpt, cudf);
        p.batchFiles = Integer.parseInt(a.getOrDefault("batch-files", "8"));
        p.buildBatchFiles = Integer.parseInt(a.getOrDefault("build-batch-files", "2"));
        p.stagePool2 = Executors.newFixedThreadPool(nProbes);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        ExecutorService gpu = Executors.newSingleThreadExecutor();
        ExecutorService probePool = Executors.newFixedThreadPool(nProbes);
        long l0 = System.nanoTime();
        p.r.listTables(data);
        // Whole-table build arrays on the host only for CPU decode; GPU decode builds from batch-sized arrays.
        for (Resident.Col c : cudf ? List.<Resident.Col>of() : p.buildCols) {
            int n = p.r.rows.get(c.table());
            p.r.arrays.put(c.name(), switch (c.kind()) {
                case KEY, CENTS32 -> new IntArray(n);
                case DATE16 -> new ShortArray(n);
                default -> new ByteArray(n);
            });
        }
        long decode0 = 0;
        if (cudf) {
            for (String t : p.r.rowGroups.keySet()) {
                java.util.TreeMap<Path, Long> rowsOf = new java.util.TreeMap<>();
                for (Lineitem.RowGroup rg : p.r.rowGroups.get(t)) {
                    rowsOf.merge(rg.file(), (long) rg.rows(), Long::sum);
                }
                p.fileRows.putAll(rowsOf);
                p.files.put(t, new ArrayList<>(rowsOf.keySet()));
            }
            // Key ranges from the footers' statistics: nothing is decoded on the host.
            p.r.maxOrderKey.set(Math.toIntExact(DeviceReader.maxOf(p.files.get("orders"), "o_orderkey")));
            if (query == 3) {
                p.r.maxCustKey.set(Math.toIntExact(DeviceReader.maxOf(p.files.get("customer"), "c_custkey")));
            }
            p.batchRows = Math.toIntExact(DeviceReader.batches(p.files.get("lineitem"), p.batchFiles).stream()
                    .mapToLong(b -> b.stream().mapToLong(p.fileRows::get).sum()).max().orElse(1));
        } else {
            // Sizes the key arrays from the build tables' key ranges (setup, not timed).
            decode0 = p.decode(pool, p.buildTasks());
        }
        p.buildPlans(Integer.parseInt(dev[0]), Integer.parseInt(dev[1]), nProbes);
        long setupNs = System.nanoTime() - l0;
        for (int run = 0; run < warmups + runs; run++) {
            long[] t = cudf ? p.runOnceCudf(probePool) : p.runOnce(pool, gpu);
            long h0 = System.nanoTime();
            String ok;
            List<String> show = new ArrayList<>();
            if (query == 3) {
                List<Resident.Q3Row> top = p.r.q3Top();
                long hostNs = System.nanoTime() - h0;
                t[0] += hostNs;
                ok = Resident.checkQ3(top, answers);
                top.forEach(x -> show.add(x.toString()));
            } else {
                List<double[]> res = List.of(new double[] { p.q12Sums[0], p.q12Sums[1] }, new double[] { p.q12Sums[2], p.q12Sums[3] });
                ok = Main.check(res, answers);
                res.forEach(x -> show.add(java.util.Arrays.toString(x)));
            }
            String line = String.format(Locale.ROOT,
                    "{\"engine\":\"tornado-harness\",\"tornadovm\":\"" + System.getProperty("vx.tornadovm", "?")
                            + "\",\"sf\":%s,\"query\":%d,\"mode\":\"pipelined\",\"decode\":\"" + (cudf ? "cudf" : "cpu") + "\",\"cuda_graph\":false,\"run\":%d,\"warmup\":%b,\"ms\":%.1f,"
                            + "\"decode_ms\":%.1f,\"gpu_ms\":%.1f,\"profiled\":false,\"setup_ms\":%.0f,\"first_decode_ms\":%.0f,\"batch_rows\":%d,"
                            + "\"rows_per_thread\":%d,\"wire\":\"narrow\",\"check\":\"%s\"}",
                    a.getOrDefault("sf", "0"), query, run, run < warmups, t[0] / 1e6, t[1] / 1e6, t[2] / 1e6, setupNs / 1e6, decode0 / 1e6, batchRows, rpt, ok);
            System.out.println(line);
            if (outFile != null) {
                Files.writeString(outFile, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            if (run == 0) {
                show.forEach(x -> System.out.println("  " + x));
            }
        }
        pool.shutdown();
        gpu.shutdown();
        probePool.shutdown();
        p.stagePool.shutdown();
        p.stagePool2.shutdown();
        System.exit(0);
    }
}
