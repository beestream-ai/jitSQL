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
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.cudf.Cudf;
import uk.ac.manchester.tornado.cudf.enums.CudfType;

/**
 * TPC-H Q6 end to end with Parquet decoded on the GPU. Each execution of a plan reads a batch of lineitem
 * files with libcudf ({@code Cudf.readParquetColumns}, a TornadoVM library task) straight into device arrays,
 * then runs a JIT-compiled filter and sum kernel over them and returns only the partial sums. The CPU parses
 * no pages; it only names the files. With several plans, each on its own thread, batches are read
 * concurrently.
 */
final class CudfQ6 {
    static final int LOCAL = 256;
    /** Columns read: l_shipdate (date32), l_quantity, l_extendedprice, l_discount (doubles). */
    static final int[] COLUMNS = { 10, 4, 5, 6 };
    static final CudfType[] TYPES = { CudfType.INT32, CudfType.FLOAT64, CudfType.FLOAT64, CudfType.FLOAT64 };

    /** Q6 over decoded columns: dates at {@code ints[row]}; quantity, price, discount at {@code doubles[k * stride + row]}. */
    public static void q6c(KernelContext ctx, IntArray ints, DoubleArray doubles, LongArray lp, IntArray p) {
        int t = ctx.globalIdx;
        int threads = p.get(JoinKernels.THREADS);
        if (t < threads) {
            int rows = p.get(JoinKernels.ROWS);
            int stride = p.get(JoinKernels.GRID);
            long n = 0L;
            long revenue = 0L;
            for (int row = t; row < rows; row += threads) {
                int sd = ints.get(row);
                // Prices and discounts are exact cents in the files; scaled and rounded to integers here.
                int d = (int) (doubles.get(2 * stride + row) * 100.0 + 0.5);
                if (sd >= 8766 && sd < 9131 && d >= 5 && d <= 7 && doubles.get(row) < 24.0) {
                    long e = (long) (doubles.get(stride + row) * 100.0 + 0.5);
                    n += 1L;
                    revenue += e * d;
                }
            }
            lp.set(t, n);
            lp.set(threads + t, revenue);
        }
    }

    /** One plan: a batch's columns, partial sums and chunk totals on the device. */
    static final class Plan {
        final StringBuilder paths = new StringBuilder(1 << 16);
        final long[] rowsHolder = new long[1];
        final IntArray params = new IntArray(JoinKernels.SIZE);
        final LongArray out;
        final WorkerGrid1D scan = new WorkerGrid1D(LOCAL);
        final WorkerGrid1D reduce = new WorkerGrid1D(LOCAL);
        final TornadoExecutionPlan plan;
        final int stride;
        final int rowsPerThread;
        int chunks;

        Plan(int id, int stride, int rowsPerThread, int backend, int device) {
            this.stride = stride;
            this.rowsPerThread = rowsPerThread;
            int maxThreads = (stride + rowsPerThread - 1) / rowsPerThread;
            int perChunk = Math.max(1, Resident.CHUNK_ROWS / rowsPerThread);
            IntArray ints = new IntArray(stride);
            DoubleArray doubles = new DoubleArray(3L * stride);
            LongArray longs = new LongArray(1);
            ByteArray valid = new ByteArray(1);
            LongArray lp = new LongArray(2L * maxThreads);
            out = new LongArray(2L * (maxThreads / perChunk + 1));
            String name = "cq6_" + id;
            KernelContext ctx = new KernelContext();
            TaskGraph g = new TaskGraph(name) //
                    .transferToDevice(DataTransferMode.EVERY_EXECUTION, params) //
                    .transferToDevice(DataTransferMode.FIRST_EXECUTION, ints, doubles, longs, valid, lp, out) //
                    .libraryTask("read", Cudf::readParquetColumns, paths, 0, 0, COLUMNS, TYPES, rowsHolder, stride, ints, longs, doubles, valid, false) //
                    .task("scan", CudfQ6::q6c, ctx, ints, doubles, lp, params) //
                    .task("reduce", JoinKernels::reduceChunks, ctx, lp, out, params) //
                    .transferToHost(DataTransferMode.EVERY_EXECUTION, out);
            scan.setLocalWork(LOCAL, 1, 1);
            reduce.setLocalWork(LOCAL, 1, 1);
            GridScheduler gs = new GridScheduler();
            gs.addWorkerGrid(name + ".scan", scan);
            gs.addWorkerGrid(name + ".reduce", reduce);
            plan = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(backend, device))
                    .withoutIntraPlanConcurrency();
        }

        /** Reads and aggregates one batch; returns {count, revenue in 1e-4 units} for it. */
        long[] run(List<Path> files, long rows) {
            paths.setLength(0);
            for (Path f : files) {
                if (paths.length() > 0) {
                    paths.append('\n');
                }
                paths.append(f);
            }
            rowsHolder[0] = rows;
            int threads = (int) ((rows + rowsPerThread - 1) / rowsPerThread);
            int perChunk = Math.max(1, Resident.CHUNK_ROWS / rowsPerThread);
            chunks = (threads + perChunk - 1) / perChunk;
            params.set(JoinKernels.ROWS, (int) rows);
            params.set(JoinKernels.THREADS, threads);
            params.set(JoinKernels.GRID, stride);
            params.set(JoinKernels.SLOTS, 2);
            params.set(JoinKernels.CHUNK_THREADS, perChunk);
            params.set(JoinKernels.CHUNKS, chunks);
            scan.setGlobalWork((threads + LOCAL - 1L) / LOCAL * LOCAL, 1, 1);
            reduce.setGlobalWork(2L * chunks * LOCAL, 1, 1);
            plan.execute();
            long n = 0;
            long revenue = 0;
            for (int c = 0; c < chunks; c++) {
                n += out.get(c);
                revenue += out.get(chunks + c);
            }
            return new long[] { n, revenue };
        }
    }

    static void run(Map<String, String> a) throws Exception {
        int runs = Integer.parseInt(a.getOrDefault("runs", "9"));
        int warmups = Integer.parseInt(a.getOrDefault("warmup", "1"));
        int batchFiles = Integer.parseInt(a.getOrDefault("batch-files", "8"));
        int plans = Integer.parseInt(a.getOrDefault("plans", "2"));
        int rpt = Integer.parseInt(a.getOrDefault("rows-per-thread", "512"));
        String[] dev = a.getOrDefault("device", "0:0").split(":");
        Path answers = Resident.answer(a, 6);
        Path outFile = a.containsKey("out") ? Path.of(a.get("out")) : null;
        if (!Cudf.isColumnsAvailable()) {
            throw new IllegalStateException("the TornadoVM cuDF shim on this machine has no readParquetColumns (libcudf on LD_LIBRARY_PATH?)");
        }

        long l0 = System.nanoTime();
        // Rows per file from the footers (host metadata only), to size each read exactly.
        Resident meta = new Resident(6, rpt, false, false, false);
        meta.listTables(Path.of(a.get("data")));
        Map<Path, Long> fileRows = new java.util.TreeMap<>();
        for (Lineitem.RowGroup rg : meta.rowGroups.get("lineitem")) {
            fileRows.merge(rg.file(), (long) rg.rows(), Long::sum);
        }
        List<Path> files = new ArrayList<>(fileRows.keySet());
        List<List<Path>> batches = new ArrayList<>();
        List<Long> batchRows = new ArrayList<>();
        long maxRows = 0;
        for (int i = 0; i < files.size(); i += batchFiles) {
            List<Path> b = files.subList(i, Math.min(files.size(), i + batchFiles));
            long r = 0;
            for (Path f : b) {
                r += fileRows.get(f);
            }
            batches.add(b);
            batchRows.add(r);
            maxRows = Math.max(maxRows, r);
        }
        Plan[] ps = new Plan[plans];
        for (int i = 0; i < plans; i++) {
            ps[i] = new Plan(i, (int) maxRows, rpt, Integer.parseInt(dev[0]), Integer.parseInt(dev[1]));
        }
        ExecutorService pool = Executors.newFixedThreadPool(plans);
        long setupNs = System.nanoTime() - l0;
        System.out.printf(Locale.ROOT, "  %d files in %d batches of up to %d rows, %d plans%n", files.size(), batches.size(), maxRows, plans);

        for (int run = 0; run < warmups + runs; run++) {
            long t0 = System.nanoTime();
            // Plan i takes batches i, i + plans, ...: one thread per plan, so each plan runs one batch at a time.
            List<Future<long[]>> parts = new ArrayList<>();
            for (int i = 0; i < plans; i++) {
                final int pi = i;
                parts.add(pool.submit(() -> {
                    long[] acc = new long[2];
                    for (int b = pi; b < batches.size(); b += plans) {
                        long[] r = ps[pi].run(batches.get(b), batchRows.get(b));
                        acc[0] += r[0];
                        acc[1] += r[1];
                    }
                    return acc;
                }));
            }
            BigInteger revenue = BigInteger.ZERO;
            for (Future<long[]> f : parts) {
                revenue = revenue.add(BigInteger.valueOf(f.get()[1]));
            }
            long ns = System.nanoTime() - t0;
            double rev = new java.math.BigDecimal(revenue).movePointLeft(4).doubleValue();
            String ok = Main.check(List.of(new double[] { rev }), answers);
            String line = String.format(Locale.ROOT,
                    "{\"engine\":\"tornado-harness\",\"tornadovm\":\"" + System.getProperty("vx.tornadovm", "?")
                            + "\",\"sf\":%s,\"query\":6,\"mode\":\"batched\",\"decode\":\"cudf\",\"cuda_graph\":false,\"run\":%d,\"warmup\":%b,\"ms\":%.1f,"
                            + "\"decode_ms\":0.0,\"profiled\":false,\"setup_ms\":%.0f,\"batch_files\":%d,\"plans\":%d,\"rows_per_thread\":%d,\"wire\":\"parquet\",\"check\":\"%s\"}",
                    a.getOrDefault("sf", "0"), run, run < warmups, ns / 1e6, setupNs / 1e6, batchFiles, plans, rpt, ok);
            System.out.println(line);
            if (outFile != null) {
                Files.writeString(outFile, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            if (run == 0) {
                System.out.println("  revenue " + rev);
            }
        }
        pool.shutdown();
        System.exit(0);
    }
}
