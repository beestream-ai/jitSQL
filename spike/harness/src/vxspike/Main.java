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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.foreign.MemorySegment;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Arrays;
import java.lang.foreign.ValueLayout;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import io.github.beehivelab.jitsparksql.kernels.AggParams;
import io.github.beehivelab.jitsparksql.kernels.ReduceKernels;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.ImmutableTaskGraph;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.TornadoExecutionResult;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.ProfilerMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;

/**
 * Spike week 2: TPC-H Q1 and Q6 end to end from Parquet, without Spark.
 *
 * <pre>
 *   Main --query 1|6 --data DIR --sf N [--runs 9] [--batch-rows 16777216] [--threads 128]
 *        [--rows-per-thread 32] [--profile] [--answers DIR] [--out FILE] [--device 0:0] [--decoder direct|mr]
 *        [--wire narrow|wide]
 *   Main --query 1|3|6|12 --mode resident|e2e ...   whole-table plans (see Resident)
 * </pre>
 *
 * Each run: list the lineitem row groups, then for each batch of row groups decode the needed columns in
 * parallel into one of two pipelines' off-heap arrays while the other pipeline's batch runs on the GPU
 * (upload, fused kernel, slot reduction, download of the reduced slots). Partial results are added on the host.
 */
public final class Main {
    static final int LOCAL = 256;

    final int query;
    final int groups;
    final int dw;
    final int batchRows;
    final int rowsPerThread;
    final boolean profile;
    /** Narrow wire types (16/8/32-bit integers, exact sums) instead of int and double columns. */
    final boolean narrow;
    /** Long slots per group: count plus the sums (narrow), or count only (wide). */
    final int lw;
    boolean direct = true;
    /** Exact per-run totals of the narrow long slots. */
    BigInteger[] exact;
    final Pipe[] pipes = new Pipe[2];
    long h2dNs, kernelNs, d2hNs;

    /** Work-group size of the partial kernel: the shared-memory Q1 kernel needs 128. */
    int local() {
        return narrow && query == 1 && Resident.Q1_SHARED ? Kernels.Q1S_LOCAL : LOCAL;
    }

    /** One batch buffer set and its execution plan. */
    final class Pipe {
        IntArray shipdate;
        DoubleArray qty, price, disc, tax;
        IntArray gid;
        ShortArray sd16;
        ByteArray q8, d8, t8, g8;
        IntArray p32;
        final LongArray lp;
        final DoubleArray dp;
        final LongArray lo;
        final DoubleArray dout;
        final IntArray params = new IntArray(AggParams.SIZE);
        final WorkerGrid1D partialGrid = new WorkerGrid1D(local());
        final WorkerGrid1D reduceGrid = new WorkerGrid1D(ReduceKernels.LOCAL_SIZE);
        final TornadoExecutionPlan plan;

        Pipe(int id, int backend, int device) {
            int maxThreads = (batchRows + rowsPerThread - 1) / rowsPerThread;
            lp = new LongArray(groups * lw * maxThreads);
            dp = new DoubleArray(Math.max(1, groups * dw * maxThreads));
            lo = new LongArray(groups * lw);
            dout = new DoubleArray(Math.max(1, groups * dw));
            String name = "q" + query + "p" + id;
            TaskGraph g = new TaskGraph(name).transferToDevice(DataTransferMode.FIRST_EXECUTION, lp, dp);
            KernelContext ctx = new KernelContext();
            if (narrow) {
                sd16 = new ShortArray(batchRows);
                q8 = new ByteArray(batchRows);
                p32 = new IntArray(batchRows);
                d8 = new ByteArray(batchRows);
                if (query == 1) {
                    t8 = new ByteArray(batchRows);
                    g8 = new ByteArray(batchRows);
                    g.transferToDevice(DataTransferMode.EVERY_EXECUTION, sd16, q8, p32, d8, t8, g8, params)
                            .task("partial", Resident.Q1_SHARED ? Kernels::q1s : Kernels::q1n, ctx, sd16, q8, p32, d8, t8, g8, lp, params);
                } else {
                    g.transferToDevice(DataTransferMode.EVERY_EXECUTION, sd16, q8, p32, d8, params)
                            .task("partial", Kernels::q6n, ctx, sd16, q8, p32, d8, lp, params);
                }
            } else if (query == 1) {
                shipdate = new IntArray(batchRows);
                qty = new DoubleArray(batchRows);
                price = new DoubleArray(batchRows);
                disc = new DoubleArray(batchRows);
                tax = new DoubleArray(batchRows);
                gid = new IntArray(batchRows);
                g.transferToDevice(DataTransferMode.EVERY_EXECUTION, shipdate, qty, price, disc, tax, gid, params)
                        .task("partial", Kernels::q1, ctx, shipdate, qty, price, disc, tax, gid, lp, dp, params);
            } else {
                shipdate = new IntArray(batchRows);
                qty = new DoubleArray(batchRows);
                price = new DoubleArray(batchRows);
                disc = new DoubleArray(batchRows);
                g.transferToDevice(DataTransferMode.EVERY_EXECUTION, shipdate, qty, price, disc, params)
                        .task("partial", Kernels::q6, ctx, shipdate, qty, price, disc, lp, dp, params);
            }
            g.task("reduce", ReduceKernels::reduceSlots, ctx, lp, dp, lo, dout, params)
                    .transferToHost(DataTransferMode.EVERY_EXECUTION, lo, dout);
            ImmutableTaskGraph itg = g.snapshot();
            partialGrid.setLocalWork(local(), 1, 1);
            reduceGrid.setLocalWork(ReduceKernels.LOCAL_SIZE, 1, 1);
            GridScheduler gs = new GridScheduler();
            gs.addWorkerGrid(name + ".partial", partialGrid);
            gs.addWorkerGrid(name + ".reduce", reduceGrid);
            TornadoExecutionPlan p = new TornadoExecutionPlan(itg).withGridScheduler(gs)
                    .withDevice(TornadoExecutionPlan.getDevice(backend, device));
            plan = profile ? p.withProfiler(ProfilerMode.SILENT) : p;
        }

        /** Runs the batch's first {@code rows} rows and adds the reduced slots into the totals. */
        void run(int rows, long[] count, double[] sums) {
            int threads = Math.max(1, (rows + rowsPerThread - 1) / rowsPerThread);
            params.set(AggParams.ROWS, rows);
            params.set(AggParams.THREADS, threads);
            params.set(AggParams.GROUPS, groups);
            params.set(AggParams.CAPACITY, batchRows);
            params.set(AggParams.LONG_SLOTS, groups * lw);
            params.set(AggParams.DOUBLE_SLOTS, groups * dw);
            partialGrid.setGlobalWork((threads + local() - 1L) / local() * local(), 1, 1);
            reduceGrid.setGlobalWork((long) Math.max(groups * lw, groups * dw) * ReduceKernels.LOCAL_SIZE, 1, 1);
            TornadoExecutionResult r = plan.execute();
            if (profile) {
                var pr = r.getProfilerResult();
                h2dNs += pr.getDeviceWriteTime();
                kernelNs += pr.getDeviceKernelTime();
                d2hNs += pr.getDeviceReadTime();
            }
            if (narrow) {
                synchronized (Main.this) {
                    for (int s = 0; s < groups * lw; s++) {
                        exact[s] = exact[s].add(BigInteger.valueOf(lo.get(s)));
                    }
                }
                return;
            }
            for (int g = 0; g < groups; g++) {
                count[g] += lo.get(g);
            }
            for (int s = 0; s < groups * dw; s++) {
                sums[s] += dout.get(s);
            }
        }
    }

    Main(int query, int batchRows, int rowsPerThread, boolean profile, boolean narrow, int backend, int device) {
        this.query = query;
        this.groups = query == 1 ? 6 : 1;
        this.narrow = narrow;
        this.dw = narrow ? 0 : query == 1 ? Kernels.Q1_DW : 1;
        this.lw = narrow ? (query == 1 ? Kernels.Q1_LW : Kernels.Q6_LW) : 1;
        if (narrow && batchRows > (1 << 25)) {
            // Largest Q1 charge per row is about 1.14e11 (1e-6 units): 2^25 rows stay below 2^63.
            throw new IllegalArgumentException("narrow wire: batch rows above 2^25 could overflow the 64-bit sums");
        }
        this.batchRows = batchRows;
        this.rowsPerThread = rowsPerThread;
        this.profile = profile;
        for (int i = 0; i < 2; i++) {
            pipes[i] = new Pipe(i, backend, device);
        }
    }

    static final ThreadLocal<int[][]> INTS = ThreadLocal.withInitial(() -> new int[2][0]);
    static final ThreadLocal<double[]> DOUBLES = ThreadLocal.withInitial(() -> new double[0]);

    static int[] ints(int k, int n) {
        int[][] s = INTS.get();
        if (s[k].length < n) {
            s[k] = new int[n];
        }
        return s[k];
    }

    static double[] doubles(int n) {
        double[] d = DOUBLES.get();
        if (d.length < n) {
            d = new double[n];
            DOUBLES.set(d);
        }
        return d;
    }

    static Callable<Void> directDouble(Lineitem.RowGroup rg, String col, int off, DoubleArray dst) {
        return task(() -> {
            double[] v = doubles(rg.rows());
            Lineitem.decodeDirect(rg, col, PageDecoder.Type.DOUBLE, null, v);
            MemorySegment.copy(v, 0, dst.getSegment(), ValueLayout.JAVA_DOUBLE, (long) off * 8, rg.rows());
        });
    }

    /** {@code v} in hundredths, if exact and within {@code [0, max]}; otherwise the narrow wire cannot carry it. */
    static long cents(double v, long max, String col) {
        long c = Math.round(v * 100.0);
        if (c / 100.0 != v || c < 0 || c > max) {
            throw new IllegalStateException(col + " value " + v + " is not representable on the narrow wire");
        }
        return c;
    }

    /** Decodes a DOUBLE column and stores it as exact 8-bit integers of {@code scale} (1 = units, 100 = cents). */
    static Callable<Void> narrowByte(Lineitem.RowGroup rg, String col, int off, ByteArray dst, boolean centsScale) {
        return task(() -> {
            int n = rg.rows();
            double[] v = doubles(n);
            Lineitem.decodeDirect(rg, col, PageDecoder.Type.DOUBLE, null, v);
            MemorySegment seg = dst.getSegment();
            for (int i = 0; i < n; i++) {
                long c = centsScale ? cents(v[i], 127, col) : cents(v[i], 12700, col) / 100;
                if (!centsScale && c * 1.0 != v[i]) {
                    throw new IllegalStateException(col + " value " + v[i] + " is not an integer");
                }
                seg.set(ValueLayout.JAVA_BYTE, off + i, (byte) c);
            }
        });
    }

    /** Decode tasks for one row group on the narrow wire, with exactness checks on every value. */
    List<Callable<Void>> narrowTasks(Lineitem.RowGroup rg, int off, Pipe p) {
        List<Callable<Void>> t = new ArrayList<>();
        t.add(task(() -> {
            int n = rg.rows();
            int[] v = ints(0, n);
            Lineitem.decodeDirect(rg, "l_shipdate", PageDecoder.Type.INT32, v, null);
            MemorySegment seg = p.sd16.getSegment();
            for (int i = 0; i < n; i++) {
                if (v[i] < 0 || v[i] > Short.MAX_VALUE) {
                    throw new IllegalStateException("l_shipdate " + v[i] + " is not representable on the narrow wire");
                }
                seg.setAtIndex(ValueLayout.JAVA_SHORT, off + i, (short) v[i]);
            }
        }));
        t.add(narrowByte(rg, "l_quantity", off, p.q8, false));
        t.add(task(() -> {
            int n = rg.rows();
            double[] v = doubles(n);
            Lineitem.decodeDirect(rg, "l_extendedprice", PageDecoder.Type.DOUBLE, null, v);
            MemorySegment seg = p.p32.getSegment();
            for (int i = 0; i < n; i++) {
                seg.setAtIndex(ValueLayout.JAVA_INT, off + i, (int) cents(v[i], Integer.MAX_VALUE, "l_extendedprice"));
            }
        }));
        t.add(narrowByte(rg, "l_discount", off, p.d8, true));
        if (query == 1) {
            t.add(narrowByte(rg, "l_tax", off, p.t8, true));
            t.add(task(() -> {
                int n = rg.rows();
                int[] f = ints(0, n);
                int[] s = ints(1, n);
                Lineitem.decodeDirect(rg, "l_returnflag", PageDecoder.Type.FIRST_BYTE, f, null);
                Lineitem.decodeDirect(rg, "l_linestatus", PageDecoder.Type.FIRST_BYTE, s, null);
                MemorySegment seg = p.g8.getSegment();
                for (int i = 0; i < n; i++) {
                    seg.set(ValueLayout.JAVA_BYTE, off + i, (byte) (flag(f[i]) * 2 + (s[i] == 'O' ? 1 : 0)));
                }
            }));
        }
        return t;
    }

    /** Decode tasks for one row group placed at {@code off} in pipe {@code p}, reading pages directly. */
    List<Callable<Void>> directTasks(Lineitem.RowGroup rg, int off, Pipe p) {
        List<Callable<Void>> t = new ArrayList<>();
        t.add(task(() -> {
            int[] v = ints(0, rg.rows());
            Lineitem.decodeDirect(rg, "l_shipdate", PageDecoder.Type.INT32, v, null);
            MemorySegment.copy(v, 0, p.shipdate.getSegment(), ValueLayout.JAVA_INT, (long) off * 4, rg.rows());
        }));
        t.add(directDouble(rg, "l_quantity", off, p.qty));
        t.add(directDouble(rg, "l_extendedprice", off, p.price));
        t.add(directDouble(rg, "l_discount", off, p.disc));
        if (query == 1) {
            t.add(directDouble(rg, "l_tax", off, p.tax));
            t.add(task(() -> {
                int n = rg.rows();
                int[] f = ints(0, n);
                int[] s = ints(1, n);
                Lineitem.decodeDirect(rg, "l_returnflag", PageDecoder.Type.FIRST_BYTE, f, null);
                Lineitem.decodeDirect(rg, "l_linestatus", PageDecoder.Type.FIRST_BYTE, s, null);
                for (int i = 0; i < n; i++) {
                    f[i] = flag(f[i]) * 2 + (s[i] == 'O' ? 1 : 0);
                }
                MemorySegment.copy(f, 0, p.gid.getSegment(), ValueLayout.JAVA_INT, (long) off * 4, n);
            }));
        }
        return t;
    }

    /** Decode tasks for one row group placed at {@code off} in pipe {@code p}, through parquet-mr's column readers. */
    List<Callable<Void>> decodeTasks(Lineitem.RowGroup rg, int off, Pipe p) {
        List<Callable<Void>> t = new ArrayList<>();
        t.add(task(() -> Lineitem.decode(rg, "l_shipdate", off, (row, r) -> p.shipdate.set(row, r.getInteger()))));
        t.add(task(() -> Lineitem.decode(rg, "l_quantity", off, (row, r) -> p.qty.set(row, r.getDouble()))));
        t.add(task(() -> Lineitem.decode(rg, "l_extendedprice", off, (row, r) -> p.price.set(row, r.getDouble()))));
        t.add(task(() -> Lineitem.decode(rg, "l_discount", off, (row, r) -> p.disc.set(row, r.getDouble()))));
        if (query == 1) {
            t.add(task(() -> Lineitem.decode(rg, "l_tax", off, (row, r) -> p.tax.set(row, r.getDouble()))));
            // Flag and status go into one group id, so both are decoded by the same task (no race).
            t.add(task(() -> {
                Lineitem.decode(rg, "l_returnflag", off, (row, r) -> p.gid.set(row, flag(Lineitem.firstByte(r)) * 2));
                Lineitem.decode(rg, "l_linestatus", off, (row, r) -> p.gid.set(row, p.gid.get(row) + (Lineitem.firstByte(r) == 'O' ? 1 : 0)));
            }));
        }
        return t;
    }

    static int flag(int c) {
        return c == 'A' ? 0 : c == 'N' ? 1 : 2;
    }

    interface IoAction {
        void run() throws IOException;
    }

    static Callable<Void> task(IoAction a) {
        return () -> {
            a.run();
            return null;
        };
    }

    /** One query run; returns {wall, decode wall, gpu wall} in ns and fills the totals. */
    long[] runOnce(Path table, ExecutorService pool, ExecutorService gpu, long[] count, double[] sums) throws Exception {
        long t0 = System.nanoTime();
        List<Lineitem.RowGroup> rgs = Lineitem.rowGroups(table);
        List<List<Lineitem.RowGroup>> batches = new ArrayList<>();
        List<Lineitem.RowGroup> cur = new ArrayList<>();
        long curRows = 0;
        for (Lineitem.RowGroup rg : rgs) {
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
        Future<Long>[] inFlight = new Future[2];
        long decodeNs = 0, gpuNs = 0;
        for (int b = 0; b < batches.size(); b++) {
            Pipe p = pipes[b % 2];
            if (inFlight[b % 2] != null) {
                gpuNs += inFlight[b % 2].get();
            }
            long d0 = System.nanoTime();
            List<Callable<Void>> tasks = new ArrayList<>();
            int off = 0;
            for (Lineitem.RowGroup rg : batches.get(b)) {
                tasks.addAll(narrow ? narrowTasks(rg, off, p) : direct ? directTasks(rg, off, p) : decodeTasks(rg, off, p));
                off += rg.rows();
            }
            for (Future<Void> f : pool.invokeAll(tasks)) {
                f.get();
            }
            decodeNs += System.nanoTime() - d0;
            final int rows = off;
            inFlight[b % 2] = gpu.submit(() -> {
                long g0 = System.nanoTime();
                p.run(rows, count, sums);
                return System.nanoTime() - g0;
            });
        }
        for (Future<Long> f : inFlight) {
            if (f != null) {
                gpuNs += f.get();
            }
        }
        return new long[] { System.nanoTime() - t0, decodeNs, gpuNs };
    }

    /** Result rows in DuckDB's column order. */
    List<double[]> rows(long[] count, double[] sums) {
        List<double[]> out = new ArrayList<>();
        if (narrow) {
            if (query == 6) {
                out.add(new double[] { new BigDecimal(exact[1], 4).doubleValue() });
                return out;
            }
            for (int g = 0; g < groups; g++) {
                BigInteger[] e = Arrays.copyOfRange(exact, g * lw, g * lw + lw);
                if (e[0].signum() == 0) {
                    continue;
                }
                double n = e[0].doubleValue();
                double qty = e[1].doubleValue();
                double price = new BigDecimal(e[2], 2).doubleValue();
                out.add(new double[] { qty, price, new BigDecimal(e[3], 4).doubleValue(), new BigDecimal(e[4], 6).doubleValue(),
                        qty / n, price / n, new BigDecimal(e[5], 2).doubleValue() / n, n });
            }
            return out;
        }
        if (query == 6) {
            out.add(new double[] { sums[0] });
            return out;
        }
        for (int g = 0; g < groups; g++) {
            if (count[g] == 0) {
                continue;
            }
            double n = count[g];
            double[] s = new double[5];
            System.arraycopy(sums, g * 5, s, 0, 5);
            out.add(new double[] { s[0], s[1], s[2], s[3], s[0] / n, s[1] / n, s[4] / n, n });
        }
        return out;
    }

    /** Compares numeric fields with DuckDB's answer (string key columns of Q1 are skipped), 1e-9 relative. */
    static String check(List<double[]> got, Path csv) throws IOException {
        if (csv == null || !Files.exists(csv)) {
            return "no answer";
        }
        List<String> lines = Files.readAllLines(csv);
        if (lines.size() - 1 != got.size()) {
            return "rows " + got.size() + " vs " + (lines.size() - 1);
        }
        int bad = 0;
        double worst = 0;
        for (int i = 0; i < got.size(); i++) {
            String[] f = lines.get(i + 1).split(",");
            double[] g = got.get(i);
            int skip = f.length - g.length;
            for (int k = 0; k < g.length; k++) {
                double w = Double.parseDouble(f[k + skip]);
                double rel = Math.abs(g[k] - w) / Math.max(1.0, Math.abs(w));
                worst = Math.max(worst, rel);
                if (rel > 1e-9) {
                    bad++;
                }
            }
        }
        return (bad == 0 ? "match" : bad + " fields differ") + String.format(Locale.ROOT, " (max rel %.1e)", worst);
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--profile")) {
                a.put("profile", "true");
            } else {
                a.put(args[i].substring(2), args[++i]);
            }
        }
        int query = Integer.parseInt(a.get("query"));
        // --decode cpu (default): our Java page decoder on the host. --decode cudf: libcudf decodes the Parquet
        // files on the GPU through TornadoVM's cuDF library tasks (CUDA only).
        String decode = a.getOrDefault("decode", "cpu");
        if (decode.equals("cudf")) {
            switch (query) {
                case 1 -> CudfQ1.run(a);
                case 6 -> CudfQ6.run(a);
                case 3, 12 -> Pipelined.run(a);
                default -> throw new IllegalArgumentException("--decode cudf runs Q1, Q3, Q6 and Q12");
            }
            return;
        }
        if (!decode.equals("cpu")) {
            throw new IllegalArgumentException("--decode is cpu or cudf, not " + decode);
        }
        if (query == 3 || query == 12 || a.containsKey("mode")) {
            // Whole-table plans: Q3 and Q12 always, Q1 and Q6 with --mode resident|e2e.
            Resident.run(a);
            return;
        }
        Path data = Path.of(a.get("data"));
        int runs = Integer.parseInt(a.getOrDefault("runs", "9"));
        int batchRows = Integer.parseInt(a.getOrDefault("batch-rows", "16777216"));
        int threads = Integer.parseInt(a.getOrDefault("threads", "128"));
        int rpt = Integer.parseInt(a.getOrDefault("rows-per-thread", "32"));
        boolean profile = a.containsKey("profile");
        String[] dev = a.getOrDefault("device", "0:0").split(":");
        Path answers = a.containsKey("answers") ? Path.of(a.get("answers"), String.format("q%02d.csv", query)) : null;
        Path out = a.containsKey("out") ? Path.of(a.get("out")) : null;

        boolean narrow = a.getOrDefault("wire", "narrow").equals("narrow");
        Main m = new Main(query, batchRows, rpt, profile, narrow, Integer.parseInt(dev[0]), Integer.parseInt(dev[1]));
        m.direct = !a.getOrDefault("decoder", "direct").equals("mr");
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        ExecutorService gpu = Executors.newSingleThreadExecutor();
        Path table = data.resolve("lineitem");
        for (int run = 0; run <= runs; run++) {
            long[] count = new long[m.groups];
            double[] sums = new double[Math.max(1, m.groups * m.dw)];
            m.exact = new BigInteger[m.groups * m.lw];
            Arrays.fill(m.exact, BigInteger.ZERO);
            m.h2dNs = m.kernelNs = m.d2hNs = 0;
            long[] t = m.runOnce(table, pool, gpu, count, sums);
            List<double[]> rows = m.rows(count, sums);
            String ok = check(rows, answers);
            String line = String.format(Locale.ROOT,
                    "{\"engine\":\"tornado-harness\",\"tornadovm\":\"" + System.getProperty("vx.tornadovm", "?") + "\",\"sf\":%s,\"query\":%d,\"run\":%d,\"warmup\":%b,\"ms\":%.1f,"
                            + "\"decode_ms\":%.1f,\"gpu_ms\":%.1f,\"h2d_ms\":%.1f,\"kernel_ms\":%.1f,\"d2h_ms\":%.1f,"
                            + "\"profiled\":%b,\"decoder\":\"%s\",\"wire\":\"%s\",\"batch_rows\":%d,\"threads\":%d,\"rows_per_thread\":%d,\"check\":\"%s\"}",
                    a.getOrDefault("sf", "0"), query, run, run == 0, t[0] / 1e6, t[1] / 1e6, t[2] / 1e6, m.h2dNs / 1e6,
                    m.kernelNs / 1e6, m.d2hNs / 1e6, profile, m.direct ? "direct" : "mr", narrow ? "narrow" : "wide", batchRows, threads, rpt, ok);
            System.out.println(line);
            if (out != null) {
                Files.writeString(out, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            if (run == 0) {
                for (double[] r : rows) {
                    System.out.println("  " + java.util.Arrays.toString(r));
                }
            }
        }
        pool.shutdown();
        gpu.shutdown();
        System.exit(0);
    }

    static {
        Thread.setDefaultUncaughtExceptionHandler((th, e) -> {
            e.printStackTrace();
            System.exit(1);
        });
    }

    static RuntimeException unchecked(IOException e) {
        return new UncheckedIOException(e);
    }
}
