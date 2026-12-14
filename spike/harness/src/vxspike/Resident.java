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

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.ToIntFunction;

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
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.ShortArray;

/**
 * Whole-table plans for TPC-H Q1, Q3, Q6 and Q12: every needed column of every table is decoded (narrow wire
 * types) into one TornadoVM array, and each query is one task graph.
 *
 * <ul>
 * <li>{@code --mode resident}: the tables are decoded and uploaded once (first execution, not timed); timed runs
 * execute the captured plan (under CUDA graphs unless {@code --cuda-graph false}) and download the result.
 * <li>{@code --mode e2e}: every run decodes the Parquet files and uploads all columns, then executes.
 * </ul>
 */
final class Resident {
    enum Kind {
        /** INT64 or INT32 key into int32. */
        KEY,
        /** INT32 date into int16 days. */
        DATE16,
        /** DOUBLE integer into int8. */
        UNITS8,
        /** DOUBLE into int8 cents. */
        CENTS8,
        /** DOUBLE into int32 cents. */
        CENTS32,
        /** INT32 into int8. */
        INT8,
        /** String mapped to an int8 code. */
        CODE8,
        /** Q1 group id from l_returnflag and l_linestatus. */
        Q1_GROUP
    }

    record Col(String table, String name, Kind kind, ToIntFunction<String> code) {
    }

    static final boolean DEBUG = Boolean.getBoolean("vx.debug");
    static final java.util.concurrent.ConcurrentHashMap<String, Long> COL_NS = new java.util.concurrent.ConcurrentHashMap<>();
    static final int LOCAL = 256;
    /** Q1 partial sums in shared memory ({@link Kernels#q1s}) unless {@code -Dvx.q1=global} ({@link Kernels#q1n}). */
    static final boolean Q1_SHARED = !"global".equals(System.getProperty("vx.q1"));
    static final int GRID = 1 << 21;
    static final int TOP_THREADS = 1 << 14;
    /** Rows one reduction chunk may sum (Q1's largest charge per row is about 1.14e11 in 1e-6 units). */
    static final int CHUNK_ROWS = 1 << 25;

    final int query;
    final int rowsPerThread;
    final boolean profile;
    final boolean resident;
    final boolean cudaGraph;
    // Table state; shared by the plans of one process in shared mode (see shareTablesOf).
    Map<String, List<Lineitem.RowGroup>> rowGroups = new java.util.HashMap<>();
    Map<String, Integer> rows = new java.util.HashMap<>();
    Map<String, Object> arrays = new java.util.HashMap<>();
    java.util.Set<String> decoded = java.util.concurrent.ConcurrentHashMap.newKeySet();
    AtomicInteger maxOrderKey = new AtomicInteger(-1);
    AtomicInteger maxCustKey = new AtomicInteger(-1);
    final List<Col> cols = new ArrayList<>();
    /** The producer graph holding the table columns on the device (shared mode); null otherwise. */
    ImmutableTaskGraph producer;
    final IntArray params = new IntArray(JoinKernels.SIZE);
    final GridScheduler grids = new GridScheduler();
    TornadoExecutionPlan plan;
    LongArray out;
    IntArray candKey, candDate, candPriority;
    LongArray candRevenue;
    int chunks;
    int slots;
    long h2dNs, kernelNs, d2hNs;

    Resident(int query, int rowsPerThread, boolean profile, boolean resident, boolean cudaGraph) {
        this.query = query;
        this.rowsPerThread = rowsPerThread;
        this.profile = profile;
        this.resident = resident;
        this.cudaGraph = cudaGraph;
        switch (query) {
            case 1 -> {
                col("lineitem", "l_shipdate", Kind.DATE16);
                col("lineitem", "l_quantity", Kind.UNITS8);
                col("lineitem", "l_extendedprice", Kind.CENTS32);
                col("lineitem", "l_discount", Kind.CENTS8);
                col("lineitem", "l_tax", Kind.CENTS8);
                col("lineitem", "q1_group", Kind.Q1_GROUP);
            }
            case 6 -> {
                col("lineitem", "l_shipdate", Kind.DATE16);
                col("lineitem", "l_quantity", Kind.UNITS8);
                col("lineitem", "l_extendedprice", Kind.CENTS32);
                col("lineitem", "l_discount", Kind.CENTS8);
            }
            case 3 -> {
                col("customer", "c_custkey", Kind.KEY);
                cols.add(new Col("customer", "c_mktsegment", Kind.CODE8, s -> s.equals("BUILDING") ? 1 : 0));
                col("orders", "o_orderkey", Kind.KEY);
                col("orders", "o_custkey", Kind.KEY);
                col("orders", "o_orderdate", Kind.DATE16);
                col("orders", "o_shippriority", Kind.INT8);
                col("lineitem", "l_orderkey", Kind.KEY);
                col("lineitem", "l_extendedprice", Kind.CENTS32);
                col("lineitem", "l_discount", Kind.CENTS8);
                col("lineitem", "l_shipdate", Kind.DATE16);
            }
            case 12 -> {
                col("orders", "o_orderkey", Kind.KEY);
                cols.add(new Col("orders", "o_orderpriority", Kind.CODE8, s -> s.equals("1-URGENT") || s.equals("2-HIGH") ? 1 : 0));
                col("lineitem", "l_orderkey", Kind.KEY);
                cols.add(new Col("lineitem", "l_shipmode", Kind.CODE8, s -> s.equals("MAIL") ? 0 : s.equals("SHIP") ? 1 : 2));
                col("lineitem", "l_commitdate", Kind.DATE16);
                col("lineitem", "l_receiptdate", Kind.DATE16);
                col("lineitem", "l_shipdate", Kind.DATE16);
            }
            default -> throw new IllegalArgumentException("query " + query);
        }
    }

    private void col(String table, String name, Kind kind) {
        cols.add(new Col(table, name, kind, null));
    }

    void listTables(Path data) throws Exception {
        for (Col c : cols) {
            if (!rowGroups.containsKey(c.table())) {
                List<Lineitem.RowGroup> rgs = Lineitem.rowGroups(data.resolve(c.table()));
                rowGroups.put(c.table(), rgs);
                long n = rgs.stream().mapToLong(Lineitem.RowGroup::rows).sum();
                rows.put(c.table(), Math.toIntExact(n));
            }
        }
    }

    /** Uses {@code owner}'s tables (row groups, arrays, key ranges) instead of this plan's own. */
    void shareTablesOf(Resident owner) {
        rowGroups = owner.rowGroups;
        rows = owner.rows;
        arrays = owner.arrays;
        decoded = owner.decoded;
        maxOrderKey = owner.maxOrderKey;
        maxCustKey = owner.maxCustKey;
    }

    void allocateColumns() {
        for (Col c : cols) {
            if (arrays.containsKey(c.name())) {
                continue;
            }
            int n = rows.get(c.table());
            Object a = switch (c.kind()) {
                case KEY, CENTS32 -> new IntArray(n);
                case DATE16 -> new ShortArray(n);
                default -> new ByteArray(n);
            };
            arrays.put(c.name(), a);
        }
    }

    Object a(String name) {
        Object o = arrays.get(name);
        if (o == null) {
            throw new IllegalArgumentException("no array " + name);
        }
        return o;
    }

    /** Decodes every needed column of every table into its array; returns the wall time in ns. */
    long decodeAll(ExecutorService pool) throws Exception {
        return decodeAll(pool, false);
    }

    /** As above; with {@code onlyNew}, skips columns another plan sharing these tables already decoded. */
    long decodeAll(ExecutorService pool, boolean onlyNew) throws Exception {
        long t0 = System.nanoTime();
        List<Callable<Void>> tasks = new ArrayList<>();
        for (Col c : cols) {
            if (onlyNew && !decoded.add(c.name())) {
                continue;
            }
            int off = 0;
            for (Lineitem.RowGroup rg : rowGroups.get(c.table())) {
                final int o = off;
                tasks.add(Main.task(() -> {
                    long d0 = System.nanoTime();
                    decode(rg, c, o);
                    if (DEBUG) {
                        COL_NS.merge(c.name(), System.nanoTime() - d0, Long::sum);
                    }
                }));
                off += rg.rows();
            }
        }
        for (Future<Void> f : pool.invokeAll(tasks)) {
            f.get();
        }
        if (DEBUG) {
            System.out.println("  decode cpu ms per column: " + COL_NS.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue() / 1_000_000)
                    .collect(java.util.stream.Collectors.joining(" ")));
            COL_NS.clear();
        }
        return System.nanoTime() - t0;
    }

    private void decode(Lineitem.RowGroup rg, Col c, int off) throws java.io.IOException {
        decodeInto(rg, c, off, a(c.name()));
    }

    /** Decodes column {@code c} of {@code rg} into {@code dst} (an array of the column's kind) at row {@code off}. */
    void decodeInto(Lineitem.RowGroup rg, Col c, int off, Object dst) throws java.io.IOException {
        int n = rg.rows();
        switch (c.kind()) {
            case KEY -> {
                int[] v = Main.ints(0, n);
                Lineitem.decodeDirect(rg, c.name(), PageDecoder.Type.INT64, v, null);
                MemorySegment seg = ((IntArray) dst).getSegment();
                int max = -1;
                for (int i = 0; i < n; i++) {
                    if (v[i] < 0) {
                        throw new IllegalStateException(c.name() + " key " + v[i] + " is negative");
                    }
                    max = Math.max(max, v[i]);
                }
                MemorySegment.copy(v, 0, seg, ValueLayout.JAVA_INT, (long) off * 4, n);
                AtomicInteger tracker = c.name().equals("c_custkey") || c.name().equals("o_custkey") ? maxCustKey : maxOrderKey;
                tracker.accumulateAndGet(max, Math::max);
            }
            case DATE16 -> {
                int[] v = Main.ints(0, n);
                Lineitem.decodeDirect(rg, c.name(), PageDecoder.Type.INT32, v, null);
                MemorySegment seg = ((ShortArray) dst).getSegment();
                for (int i = 0; i < n; i++) {
                    if (v[i] <= 0 || v[i] > Short.MAX_VALUE) {
                        throw new IllegalStateException(c.name() + " " + v[i] + " is not representable as int16 days");
                    }
                    seg.setAtIndex(ValueLayout.JAVA_SHORT, off + i, (short) v[i]);
                }
            }
            case UNITS8, CENTS8 -> {
                double[] v = Main.doubles(n);
                Lineitem.decodeDirect(rg, c.name(), PageDecoder.Type.DOUBLE, null, v);
                MemorySegment seg = ((ByteArray) dst).getSegment();
                for (int i = 0; i < n; i++) {
                    long x = c.kind() == Kind.CENTS8 ? Main.cents(v[i], 127, c.name()) : Main.cents(v[i], 12700, c.name()) / 100;
                    if (c.kind() == Kind.UNITS8 && x != v[i]) {
                        throw new IllegalStateException(c.name() + " value " + v[i] + " is not an integer");
                    }
                    seg.set(ValueLayout.JAVA_BYTE, off + i, (byte) x);
                }
            }
            case CENTS32 -> {
                double[] v = Main.doubles(n);
                Lineitem.decodeDirect(rg, c.name(), PageDecoder.Type.DOUBLE, null, v);
                MemorySegment seg = ((IntArray) dst).getSegment();
                for (int i = 0; i < n; i++) {
                    seg.setAtIndex(ValueLayout.JAVA_INT, off + i, (int) Main.cents(v[i], Integer.MAX_VALUE, c.name()));
                }
            }
            case INT8 -> {
                int[] v = Main.ints(0, n);
                Lineitem.decodeDirect(rg, c.name(), PageDecoder.Type.INT32, v, null);
                MemorySegment seg = ((ByteArray) dst).getSegment();
                for (int i = 0; i < n; i++) {
                    if (v[i] < 0 || v[i] > 127) {
                        throw new IllegalStateException(c.name() + " " + v[i] + " is not representable as int8");
                    }
                    seg.set(ValueLayout.JAVA_BYTE, off + i, (byte) v[i]);
                }
            }
            case CODE8 -> {
                int[] v = Main.ints(0, n);
                Lineitem.decodeDirect(rg, c.name(), PageDecoder.Type.STRING, v, null, c.code());
                MemorySegment seg = ((ByteArray) dst).getSegment();
                for (int i = 0; i < n; i++) {
                    seg.set(ValueLayout.JAVA_BYTE, off + i, (byte) v[i]);
                }
            }
            case Q1_GROUP -> {
                int[] f = Main.ints(0, n);
                int[] s = Main.ints(1, n);
                Lineitem.decodeDirect(rg, "l_returnflag", PageDecoder.Type.FIRST_BYTE, f, null);
                Lineitem.decodeDirect(rg, "l_linestatus", PageDecoder.Type.FIRST_BYTE, s, null);
                MemorySegment seg = ((ByteArray) dst).getSegment();
                for (int i = 0; i < n; i++) {
                    seg.set(ValueLayout.JAVA_BYTE, off + i, (byte) (Main.flag(f[i]) * 2 + (s[i] == 'O' ? 1 : 0)));
                }
            }
        }
    }

    private WorkerGrid1D grid(String graph, String task, long global) {
        return grid(graph, task, global, LOCAL);
    }

    private WorkerGrid1D grid(String graph, String task, long global, int local) {
        WorkerGrid1D g = new WorkerGrid1D(local);
        g.setLocalWork(local, 1, 1);
        g.setGlobalWork((global + local - 1) / local * local, 1, 1);
        grids.addWorkerGrid(graph + "." + task, g);
        return g;
    }

    /** Builds the query's task graph; inputs move once (resident) or on every execution (e2e). */
    void buildPlan(int backend, int device) {
        int in = resident ? DataTransferMode.FIRST_EXECUTION : DataTransferMode.EVERY_EXECUTION;
        String name = "w" + query;
        TaskGraph g = new TaskGraph(name);
        KernelContext ctx = new KernelContext();
        params.set(JoinKernels.GRID, GRID);
        params.set(JoinKernels.TOP_THREADS, TOP_THREADS);
        if (producer == null) {
            for (Col c : cols) {
                g.transferToDevice(in, a(c.name()));
            }
        }
        int lineRows = rows.get("lineitem");
        params.set(JoinKernels.ROWS, lineRows);
        switch (query) {
            case 1, 6, 12 -> {
                int groups = query == 1 ? 6 : 1;
                slots = query == 1 ? groups * Kernels.Q1_LW : query == 6 ? Kernels.Q6_LW : 4;
                int threads = Math.max(1, (lineRows + rowsPerThread - 1) / rowsPerThread);
                int perChunk = Math.max(1, CHUNK_ROWS / rowsPerThread);
                chunks = (threads + perChunk - 1) / perChunk;
                params.set(JoinKernels.THREADS, threads);
                params.set(JoinKernels.GROUPS, groups);
                params.set(JoinKernels.SLOTS, slots);
                params.set(JoinKernels.CHUNK_THREADS, perChunk);
                params.set(JoinKernels.CHUNKS, chunks);
                LongArray lp = new LongArray(slots * threads);
                out = new LongArray(slots * chunks);
                g.transferToDevice(DataTransferMode.FIRST_EXECUTION, params, lp);
                if (query == 1) {
                    g.task("partial", Q1_SHARED ? Kernels::q1s : Kernels::q1n, ctx, (ShortArray) a("l_shipdate"), (ByteArray) a("l_quantity"), (IntArray) a("l_extendedprice"),
                            (ByteArray) a("l_discount"), (ByteArray) a("l_tax"), (ByteArray) a("q1_group"), lp, params);
                } else if (query == 6) {
                    g.task("partial", Kernels::q6n, ctx, (ShortArray) a("l_shipdate"), (ByteArray) a("l_quantity"), (IntArray) a("l_extendedprice"),
                            (ByteArray) a("l_discount"), lp, params);
                } else {
                    params.set(JoinKernels.ORDER_ROWS, rows.get("orders"));
                    params.set(JoinKernels.ORDER_KEYS, maxOrderKey.get() + 1);
                    ByteArray highByOrder = new ByteArray(maxOrderKey.get() + 1);
                    g.transferToDevice(DataTransferMode.FIRST_EXECUTION, highByOrder);
                    g.task("zero", JoinKernels::zeroOrderBytes, ctx, highByOrder, params);
                    g.task("build", JoinKernels::q12Orders, ctx, (IntArray) a("o_orderkey"), (ByteArray) a("o_orderpriority"), highByOrder, params);
                    g.task("partial", JoinKernels::q12Probe, ctx, (IntArray) a("l_orderkey"), (ByteArray) a("l_shipmode"), (ShortArray) a("l_commitdate"),
                            (ShortArray) a("l_receiptdate"), (ShortArray) a("l_shipdate"), highByOrder, lp, params);
                    grid(name, "zero", GRID);
                    grid(name, "build", GRID);
                }
                g.task("reduce", JoinKernels::reduceChunks, ctx, lp, out, params);
                g.transferToHost(DataTransferMode.EVERY_EXECUTION, out);
                grid(name, "partial", threads, query == 1 && Q1_SHARED ? Kernels.Q1S_LOCAL : LOCAL);
                grid(name, "reduce", (long) slots * chunks * LOCAL);
            }
            case 3 -> {
                int custKeys = maxCustKey.get() + 1;
                int orderKeys = maxOrderKey.get() + 1;
                params.set(JoinKernels.CUST_KEYS, custKeys);
                params.set(JoinKernels.ORDER_KEYS, orderKeys);
                params.set(JoinKernels.CUST_ROWS, rows.get("customer"));
                params.set(JoinKernels.ORDER_ROWS, rows.get("orders"));
                ByteArray inSegment = new ByteArray(custKeys);
                ShortArray dateByOrder = new ShortArray(orderKeys);
                ByteArray priorityByOrder = new ByteArray(orderKeys);
                LongArray revenue = new LongArray(orderKeys);
                int cands = TOP_THREADS * JoinKernels.TOP_K;
                candKey = new IntArray(cands);
                candRevenue = new LongArray(cands);
                candDate = new IntArray(cands);
                candPriority = new IntArray(cands);
                g.transferToDevice(DataTransferMode.FIRST_EXECUTION, params, inSegment, dateByOrder, priorityByOrder, revenue);
                g.task("zeroSeg", JoinKernels::zeroCustBytes, ctx, inSegment, params);
                g.task("zeroDate", JoinKernels::zeroOrderShorts, ctx, dateByOrder, params);
                g.task("zeroRev", JoinKernels::zeroLong, ctx, revenue, params);
                g.task("customers", JoinKernels::q3Customers, ctx, (IntArray) a("c_custkey"), (ByteArray) a("c_mktsegment"), inSegment, params);
                g.task("orders", JoinKernels::q3Orders, ctx, (IntArray) a("o_orderkey"), (IntArray) a("o_custkey"), (ShortArray) a("o_orderdate"),
                        (ByteArray) a("o_shippriority"), inSegment, dateByOrder, priorityByOrder, params);
                g.task("probe", JoinKernels::q3Probe, ctx, (IntArray) a("l_orderkey"), (IntArray) a("l_extendedprice"), (ByteArray) a("l_discount"),
                        (ShortArray) a("l_shipdate"), dateByOrder, revenue, params);
                g.task("top", JoinKernels::topRevenue, ctx, revenue, dateByOrder, priorityByOrder, candKey, candRevenue, candDate, candPriority, params);
                g.transferToHost(DataTransferMode.EVERY_EXECUTION, candKey, candRevenue, candDate, candPriority);
                for (String t : new String[] { "zeroSeg", "zeroDate", "zeroRev", "customers", "orders", "probe" }) {
                    grid(name, t, GRID);
                }
                grid(name, "top", TOP_THREADS);
            }
            default -> throw new IllegalStateException();
        }
        if (producer != null) {
            // Declared after the tasks: the columns live in the producer plan's device buffers.
            for (Col c : cols) {
                g.consumeFromDevice(producer, a(c.name()));
            }
        }
        TornadoExecutionPlan p = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(grids)
                .withDevice(TornadoExecutionPlan.getDevice(backend, device)).withoutIntraPlanConcurrency();
        if (cudaGraph) {
            p = p.withCUDAGraph();
        }
        plan = profile ? p.withProfiler(ProfilerMode.SILENT) : p;
    }

    void execute() {
        TornadoExecutionResult r = plan.execute();
        if (profile) {
            var pr = r.getProfilerResult();
            h2dNs += pr.getDeviceWriteTime();
            kernelNs += pr.getDeviceKernelTime();
            d2hNs += pr.getDeviceReadTime();
        }
    }

    /** Exact slot totals: the chunks of each slot added as big integers. */
    BigInteger[] slotTotals() {
        BigInteger[] t = new BigInteger[slots];
        for (int s = 0; s < slots; s++) {
            BigInteger acc = BigInteger.ZERO;
            for (int c = 0; c < chunks; c++) {
                acc = acc.add(BigInteger.valueOf(out.get(s * chunks + c)));
            }
            t[s] = acc;
        }
        return t;
    }

    /** Result rows (numeric fields, DuckDB's column order) for the generic checker; Q3 is checked apart. */
    List<double[]> result() {
        List<double[]> res = new ArrayList<>();
        BigInteger[] e = slotTotals();
        switch (query) {
            case 1 -> res.addAll(q1Rows(e));
            case 6 -> res.add(new double[] { new BigDecimal(e[1], 4).doubleValue() });
            case 12 -> {
                res.add(new double[] { e[0].doubleValue(), e[1].doubleValue() });
                res.add(new double[] { e[2].doubleValue(), e[3].doubleValue() });
            }
            default -> throw new IllegalStateException();
        }
        return res;
    }

    /** Q1's result rows from its 36 exact slot totals (6 groups x {count, qty, price, disc price, charge, disc}). */
    static List<double[]> q1Rows(BigInteger[] e) {
        List<double[]> res = new ArrayList<>();
        for (int g = 0; g < 6; g++) {
            int b = g * Kernels.Q1_LW;
            if (e[b].signum() == 0) {
                continue;
            }
            double n = e[b].doubleValue();
            double qty = e[b + 1].doubleValue();
            double price = new BigDecimal(e[b + 2], 2).doubleValue();
            res.add(new double[] { qty, price, new BigDecimal(e[b + 3], 4).doubleValue(), new BigDecimal(e[b + 4], 6).doubleValue(), qty / n, price / n,
                    new BigDecimal(e[b + 5], 2).doubleValue() / n, n });
        }
        return res;
    }

    record Q3Row(int key, long revenue, int date, int priority) {
    }

    /** Merges the per-thread candidates into the top 10 by revenue descending, then order date ascending. */
    List<Q3Row> q3Top() {
        // Bulk copies first: element-wise reads of the native arrays JIT unevenly from run to run.
        int[] keys = candKey.getSegment().toArray(ValueLayout.JAVA_INT);
        long[] revs = candRevenue.getSegment().toArray(ValueLayout.JAVA_LONG);
        int[] dates = candDate.getSegment().toArray(ValueLayout.JAVA_INT);
        int k = 10;
        int[] idx = new int[k];
        int have = 0;
        for (int i = 0; i < keys.length; i++) {
            if (keys[i] < 0) {
                continue;
            }
            long r = revs[i];
            int d = dates[i];
            if (have == k && !better(r, d, revs[idx[k - 1]], dates[idx[k - 1]])) {
                continue;
            }
            int j = have < k ? have++ : k - 1;
            while (j > 0 && better(r, d, revs[idx[j - 1]], dates[idx[j - 1]])) {
                idx[j] = idx[j - 1];
                j--;
            }
            idx[j] = i;
        }
        List<Q3Row> top = new ArrayList<>();
        for (int j = 0; j < have; j++) {
            int i = idx[j];
            top.add(new Q3Row(keys[i], revs[i], dates[i], candPriority.get(i)));
        }
        return top;
    }

    private static boolean better(long r, int d, long r2, int d2) {
        return r > r2 || (r == r2 && d < d2);
    }

    static String checkQ3(List<Q3Row> got, Path csv) throws java.io.IOException {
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
            Q3Row r = got.get(i);
            double rev = new BigDecimal(BigInteger.valueOf(r.revenue()), 4).doubleValue();
            double w = Double.parseDouble(f[1]);
            double rel = Math.abs(rev - w) / Math.max(1.0, Math.abs(w));
            worst = Math.max(worst, rel);
            if (Integer.parseInt(f[0]) != r.key() || rel > 1e-9 || !LocalDate.ofEpochDay(r.date()).toString().equals(f[2])
                    || Integer.parseInt(f[3]) != r.priority()) {
                bad++;
            }
        }
        return (bad == 0 ? "match" : bad + " rows differ") + String.format(Locale.ROOT, " (max rel %.1e)", worst);
    }

    /** Uploads {@code arrays} once into a producer plan that keeps them on the device for other plans to consume. */
    static TornadoExecutionPlan producerPlan(Map<String, Object> arrays, int backend, int device, ImmutableTaskGraph[] snapshot) {
        String name = "tables";
        TaskGraph g = new TaskGraph(name);
        IntArray flag = new IntArray(1);
        Object[] all = arrays.values().toArray();
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, all);
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, flag);
        KernelContext ctx = new KernelContext();
        GridScheduler gs = new GridScheduler();
        // A producer only allocates buffers some task references: one tiny keep task per column.
        for (int i = 0; i < all.length; i++) {
            String task = "k" + i;
            if (all[i] instanceof IntArray x) {
                g.task(task, JoinKernels::keepInt, ctx, x, flag);
            } else if (all[i] instanceof ShortArray x) {
                g.task(task, JoinKernels::keepShort, ctx, x, flag);
            } else {
                g.task(task, JoinKernels::keepByte, ctx, (ByteArray) all[i], flag);
            }
            WorkerGrid1D wg = new WorkerGrid1D(32);
            wg.setLocalWork(32, 1, 1);
            gs.addWorkerGrid(name + "." + task, wg);
        }
        g.persistOnDevice(all);
        snapshot[0] = g.snapshot();
        return new TornadoExecutionPlan(snapshot[0]).withGridScheduler(gs).withDevice(TornadoExecutionPlan.getDevice(backend, device));
    }

    /** One timed query execution: runs the plan, finishes on the host, checks, and prints one result line. */
    String runQuery(Map<String, String> a, String mode, int run, boolean warmup, long decodeNs, long setupNs, long decode0, Path answers, Path outFile, boolean show)
            throws java.io.IOException {
        h2dNs = kernelNs = d2hNs = 0;
        long t0 = System.nanoTime();
        execute();
        long gpuNs = System.nanoTime() - t0;
        long h0 = System.nanoTime();
        List<Q3Row> top = null;
        List<double[]> res = null;
        if (query == 3) {
            top = q3Top();
        } else {
            res = result();
        }
        long hostNs = System.nanoTime() - h0;
        long total = System.nanoTime() - t0 + decodeNs;
        // Checking against DuckDB's answer is not part of the timed query.
        String ok = query == 3 ? checkQ3(top, answers) : Main.check(res, answers);
        String line = String.format(Locale.ROOT,
                "{\"engine\":\"tornado-harness\",\"tornadovm\":\"" + System.getProperty("vx.tornadovm", "?") + "\",\"sf\":%s,\"query\":%d,\"mode\":\"%s\",\"cuda_graph\":%b,\"run\":%d,\"warmup\":%b,\"ms\":%.1f,"
                        + "\"decode_ms\":%.1f,\"gpu_ms\":%.1f,\"host_ms\":%.2f,\"h2d_ms\":%.1f,\"kernel_ms\":%.1f,\"d2h_ms\":%.1f,\"profiled\":%b,"
                        + "\"setup_ms\":%.0f,\"first_decode_ms\":%.0f,\"rows_per_thread\":%d,\"q1_kernel\":\"%s\",\"wire\":\"narrow\",\"check\":\"%s\"}",
                a.getOrDefault("sf", "0"), query, mode, cudaGraph, run, warmup, total / 1e6, decodeNs / 1e6, gpuNs / 1e6, hostNs / 1e6, h2dNs / 1e6,
                kernelNs / 1e6, d2hNs / 1e6, profile, setupNs / 1e6, decode0 / 1e6, rowsPerThread, Q1_SHARED ? "shared" : "global", ok);
        System.out.println(line);
        if (outFile != null) {
            Files.writeString(outFile, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
        if (show) {
            if (top != null) {
                top.forEach(x -> System.out.println("  " + x));
            } else {
                res.forEach(x -> System.out.println("  " + Arrays.toString(x)));
            }
        }
        return ok;
    }

    static Path answer(Map<String, String> a, int query) {
        return a.containsKey("answers") ? Path.of(a.get("answers"), String.format("q%02d.csv", query)) : null;
    }

    static void run(Map<String, String> a) throws Exception {
        Path data = Path.of(a.get("data"));
        int runs = Integer.parseInt(a.getOrDefault("runs", "9"));
        int warmups = Integer.parseInt(a.getOrDefault("warmup", "1"));
        int threads = Integer.parseInt(a.getOrDefault("threads", "128"));
        int rpt = Integer.parseInt(a.getOrDefault("rows-per-thread", "512"));
        boolean profile = a.containsKey("profile");
        String mode = a.getOrDefault("mode", "resident");
        boolean resident = !mode.equals("e2e");
        boolean shared = mode.equals("shared");
        if (mode.equals("pipelined")) {
            Pipelined.run(a);
            return;
        }
        boolean graph = Boolean.parseBoolean(a.getOrDefault("cuda-graph", String.valueOf(resident)));
        String[] dev = a.getOrDefault("device", "0:0").split(":");
        int backend = Integer.parseInt(dev[0]);
        int device = Integer.parseInt(dev[1]);
        Path outFile = a.containsKey("out") ? Path.of(a.get("out")) : null;
        List<Integer> queries = new ArrayList<>();
        for (String q : a.getOrDefault("queries", a.get("query")).split(",")) {
            queries.add(Integer.parseInt(q.trim()));
        }
        if (!shared && queries.size() != 1) {
            throw new IllegalArgumentException("several queries need --mode shared");
        }

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        long l0 = System.nanoTime();
        List<Resident> plans = new ArrayList<>();
        for (int q : queries) {
            Resident r = new Resident(q, rpt, profile, resident, graph);
            if (!plans.isEmpty()) {
                r.shareTablesOf(plans.get(0));
            }
            r.listTables(data);
            r.allocateColumns();
            plans.add(r);
        }
        long decode0 = 0;
        for (Resident r : plans) {
            decode0 += r.decodeAll(pool, true);
        }
        TornadoExecutionPlan producer = null;
        long uploadNs = 0;
        if (shared) {
            ImmutableTaskGraph[] snap = new ImmutableTaskGraph[1];
            producer = producerPlan(plans.get(0).arrays, backend, device, snap);
            long u0 = System.nanoTime();
            producer.execute();
            uploadNs = System.nanoTime() - u0;
            for (Resident r : plans) {
                r.producer = snap[0];
            }
        }
        for (Resident r : plans) {
            r.buildPlan(backend, device);
        }
        long setupNs = System.nanoTime() - l0;
        if (shared) {
            long tableBytes = 0;
            for (Object o : plans.get(0).arrays.values()) {
                tableBytes += ((uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray) o).getNumBytesOfSegment();
            }
            System.out.printf(Locale.ROOT, "  shared tables: %d columns, %.2f GB, uploaded once in %.0f ms%n", plans.get(0).arrays.size(), tableBytes / 1e9,
                    uploadNs / 1e6);
        }
        // Rounds: every query once per round, so drift hits all of them.
        for (int run = 0; run < warmups + runs; run++) {
            for (Resident r : plans) {
                long decodeNs = 0;
                if (!resident && run > 0) {
                    decodeNs = r.decodeAll(pool);
                }
                r.runQuery(a, mode, run, run < warmups, decodeNs, setupNs, decode0, answer(a, r.query), outFile, run == 0);
            }
        }
        pool.shutdown();
        System.exit(0);
    }
}
