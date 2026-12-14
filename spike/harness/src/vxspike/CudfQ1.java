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

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import uk.ac.manchester.tornado.api.GridScheduler;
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
 * TPC-H Q1 end to end with Parquet decoded on the GPU ({@code --decode cudf}). Each plan execution reads a batch
 * of lineitem files with libcudf ({@link DeviceReader}), narrows the columns on the device into the CPU decoder's
 * wire types, runs the same Q1 kernel as the other paths ({@link Kernels#q1s}) and the chunk reduction, and
 * returns only the 36 slot sums per chunk. Several plans, each on its own thread, read batches concurrently.
 */
final class CudfQ1 {
    static final int SLOTS = 6 * Kernels.Q1_LW;

    final DeviceReader reader;
    final IntArray params = new IntArray(JoinKernels.SIZE);
    final WorkerGrid1D scan = new WorkerGrid1D(Kernels.Q1S_LOCAL);
    final WorkerGrid1D reduce = new WorkerGrid1D(Resident.LOCAL);
    final LongArray out;
    final TornadoExecutionPlan plan;
    final int rowsPerThread;
    int chunks;

    CudfQ1(int id, int stride, int rowsPerThread, Resident cols, Path schemaFile, int backend, int device) throws Exception {
        this.rowsPerThread = rowsPerThread;
        reader = new DeviceReader("lineitem", stride);
        int maxThreads = (stride + rowsPerThread - 1) / rowsPerThread;
        int perChunk = Math.max(1, Resident.CHUNK_ROWS / rowsPerThread);
        Map<String, Object> t = new java.util.HashMap<>();
        ShortArray shipdate = new ShortArray(stride);
        ByteArray qty = new ByteArray(stride), disc = new ByteArray(stride), tax = new ByteArray(stride), group = new ByteArray(stride);
        IntArray price = new IntArray(stride);
        t.put("l_shipdate", shipdate);
        t.put("l_quantity", qty);
        t.put("l_extendedprice", price);
        t.put("l_discount", disc);
        t.put("l_tax", tax);
        t.put("q1_group", group);
        LongArray lp = new LongArray((long) SLOTS * maxThreads);
        out = new LongArray((long) SLOTS * (maxThreads / perChunk + 1));
        String name = "cq1_" + id;
        TaskGraph g = new TaskGraph(name);
        GridScheduler gs = new GridScheduler();
        g.transferToDevice(DataTransferMode.EVERY_EXECUTION, params);
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, shipdate, qty, price, disc, tax, group, lp, out);
        reader.addTo(g, name, gs, "", cols.cols, t, schemaFile);
        KernelContext ctx = new KernelContext();
        g.task("scan", Kernels::q1s, ctx, shipdate, qty, price, disc, tax, group, lp, params);
        g.task("reduce", JoinKernels::reduceChunks, ctx, lp, out, params);
        g.transferToHost(DataTransferMode.EVERY_EXECUTION, out);
        scan.setLocalWork(Kernels.Q1S_LOCAL, 1, 1);
        reduce.setLocalWork(Resident.LOCAL, 1, 1);
        gs.addWorkerGrid(name + ".scan", scan);
        gs.addWorkerGrid(name + ".reduce", reduce);
        plan = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(backend, device))
                .withoutIntraPlanConcurrency();
    }

    /** Reads and aggregates one batch into {@code acc} (the 36 exact slot totals). */
    void run(List<Path> files, long rows, BigInteger[] acc) {
        reader.set(files, rows, 0);
        int threads = (int) ((rows + rowsPerThread - 1) / rowsPerThread);
        int perChunk = Math.max(1, Resident.CHUNK_ROWS / rowsPerThread);
        chunks = (threads + perChunk - 1) / perChunk;
        params.set(JoinKernels.ROWS, (int) rows);
        params.set(JoinKernels.THREADS, threads);
        params.set(JoinKernels.GROUPS, 6);
        params.set(JoinKernels.SLOTS, SLOTS);
        params.set(JoinKernels.CHUNK_THREADS, perChunk);
        params.set(JoinKernels.CHUNKS, chunks);
        // q1s needs whole work groups: its shared sums are indexed by the local id.
        scan.setGlobalWork((threads + Kernels.Q1S_LOCAL - 1L) / Kernels.Q1S_LOCAL * Kernels.Q1S_LOCAL, 1, 1);
        reduce.setGlobalWork((long) SLOTS * chunks * Resident.LOCAL, 1, 1);
        plan.execute();
        reader.check();
        for (int s = 0; s < SLOTS; s++) {
            for (int c = 0; c < chunks; c++) {
                acc[s] = acc[s].add(BigInteger.valueOf(out.get(s * chunks + c)));
            }
        }
    }

    static void run(Map<String, String> a) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "9"));
        int warmups = Integer.parseInt(a.getOrDefault("warmup", "1"));
        int batchFiles = Integer.parseInt(a.getOrDefault("batch-files", "8"));
        int plans = Integer.parseInt(a.getOrDefault("plans", "3"));
        int rpt = Integer.parseInt(a.getOrDefault("rows-per-thread", "512"));
        String[] dev = a.getOrDefault("device", "0:0").split(":");
        Path answers = Resident.answer(a, 1);
        Path outFile = a.containsKey("out") ? Path.of(a.get("out")) : null;

        long l0 = System.nanoTime();
        Resident meta = new Resident(1, rpt, false, false, false);
        meta.listTables(Path.of(a.get("data")));
        Map<Path, Long> fileRows = new java.util.TreeMap<>();
        for (Lineitem.RowGroup rg : meta.rowGroups.get("lineitem")) {
            fileRows.merge(rg.file(), (long) rg.rows(), Long::sum);
        }
        List<Path> files = new ArrayList<>(fileRows.keySet());
        List<List<Path>> batches = DeviceReader.batches(files, batchFiles);
        List<Long> batchRows = new ArrayList<>();
        long maxRows = 0;
        for (List<Path> b : batches) {
            long r = b.stream().mapToLong(fileRows::get).sum();
            batchRows.add(r);
            maxRows = Math.max(maxRows, r);
        }
        CudfQ1[] ps = new CudfQ1[plans];
        for (int i = 0; i < plans; i++) {
            ps[i] = new CudfQ1(i, (int) maxRows, rpt, meta, files.get(0), Integer.parseInt(dev[0]), Integer.parseInt(dev[1]));
        }
        ExecutorService pool = Executors.newFixedThreadPool(plans);
        long setupNs = System.nanoTime() - l0;
        System.out.printf(Locale.ROOT, "  %d files in %d batches of up to %d rows, %d plans%n", files.size(), batches.size(), maxRows, plans);

        for (int run = 0; run < warmups + runs; run++) {
            long t0 = System.nanoTime();
            List<Future<BigInteger[]>> parts = new ArrayList<>();
            for (int i = 0; i < plans; i++) {
                final int pi = i;
                parts.add(pool.submit(() -> {
                    BigInteger[] acc = new BigInteger[SLOTS];
                    java.util.Arrays.fill(acc, BigInteger.ZERO);
                    for (int b = pi; b < batches.size(); b += plans) {
                        ps[pi].run(batches.get(b), batchRows.get(b), acc);
                    }
                    return acc;
                }));
            }
            BigInteger[] e = new BigInteger[SLOTS];
            java.util.Arrays.fill(e, BigInteger.ZERO);
            for (Future<BigInteger[]> f : parts) {
                BigInteger[] x = f.get();
                for (int s = 0; s < SLOTS; s++) {
                    e[s] = e[s].add(x[s]);
                }
            }
            List<double[]> res = Resident.q1Rows(e);
            long ns = System.nanoTime() - t0;
            String ok = Main.check(res, answers);
            String line = String.format(Locale.ROOT,
                    "{\"engine\":\"tornado-harness\",\"tornadovm\":\"" + System.getProperty("vx.tornadovm", "?")
                            + "\",\"sf\":%s,\"query\":1,\"mode\":\"batched\",\"decode\":\"cudf\",\"cuda_graph\":false,\"run\":%d,\"warmup\":%b,\"ms\":%.1f,"
                            + "\"decode_ms\":0.0,\"profiled\":false,\"setup_ms\":%.0f,\"batch_files\":%d,\"plans\":%d,\"rows_per_thread\":%d,\"wire\":\"parquet\",\"check\":\"%s\"}",
                    a.getOrDefault("sf", "0"), run, run < warmups, ns / 1e6, setupNs / 1e6, batchFiles, plans, rpt, ok);
            System.out.println(line);
            if (outFile != null) {
                Files.writeString(outFile, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            if (run == 0) {
                res.forEach(x -> System.out.println("  " + java.util.Arrays.toString(x)));
            }
        }
        pool.shutdown();
        System.exit(0);
    }
}
