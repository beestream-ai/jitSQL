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
import ai.beestream.jitsql.kernels.Params;
import ai.beestream.jitsql.parquet.ParquetTable;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/**
 * A join plan on the host's cores: the same generated kernels as on the GPU, compiled for the host
 * ({@link ai.beestream.jitsql.expr.CpuKernel}) and run on the engine's thread pool. The tables are decoded
 * into host memory once ({@code CPU_RESIDENT}) or on every run ({@code CPU}).
 */
final class CpuJoin implements Query {
    private final JoinPlan p;
    private final Engine engine;
    private final boolean resident;
    private final Map<ParquetTable, Batch> batches = new LinkedHashMap<>();
    private final Map<ParquetTable, List<Column>> need = new LinkedHashMap<>();
    private final CpuTasks tasks;
    private final Runnable sink;
    private Timings last;

    // DENSE
    private LongArray partials;
    private int denseThreads;
    // DISTINCT
    private LongArray dcnt;
    private IntArray dflags;
    // KEYED
    private IntArray cand;
    private LongArray vals;

    CpuJoin(JoinPlan p, Engine engine, boolean resident) {
        this.p = p;
        this.engine = engine;
        this.resident = resident;
        int workers = engine.options().decodeThreads();
        this.tasks = new CpuTasks(engine.pool(), workers);

        Map<ParquetTable, Set<Column>> cols = new LinkedHashMap<>();
        List<JoinPlan.Pipeline> pipes = new ArrayList<>();
        p.stages.forEach(s -> pipes.add(s.pipe));
        pipes.add(p.probe);
        for (JoinPlan.Pipeline pp : pipes) {
            cols.computeIfAbsent(pp.table, t -> new LinkedHashSet<>()).addAll(pp.rowColumns);
        }
        cols.forEach((t, c) -> {
            need.put(t, new ArrayList<>(c));
            batches.put(t, new Batch(new ArrayList<>(c), Math.toIntExact(t.rows())));
        });
        if (resident) {
            decode();
        }

        Map<JoinPlan.Stage, Map<String, TornadoNativeArray>> stageArrays = new HashMap<>();
        for (JoinPlan.Stage s : p.stages) {
            Map<String, TornadoNativeArray> m = s.allocate();
            m.putAll(s.borrowed(batches.get(s.pipe.table)));
            stageArrays.put(s, m);
        }
        int task = 0;
        for (JoinPlan.Stage s : p.stages) {
            s.addBuild(tasks, "build" + task++, ResidentJoin.inputArrays(s.pipe, batches.get(s.pipe.table), stageArrays), stageArrays.get(s));
        }
        Object[] probeIn = ResidentJoin.inputArrays(p.probe, batches.get(p.probe.table), stageArrays);
        int rows = Math.toIntExact(p.probe.table.rows());
        if (p.sink == JoinPlan.Sink.DENSE) {
            var k = p.denseKernel;
            // Enough threads that no thread's sums can overflow.
            long perThread = Math.max(1, k.safeRows);
            denseThreads = (int) Math.max(tasks.grid, (rows + perThread - 1) / perThread);
            partials = new LongArray((long) k.slots * denseThreads);
            IntArray params = CpuTasks.params(rows, denseThreads);
            var kernel = k.cpu();
            sink = () -> kernel.run(tasks.pool, tasks.workers, denseThreads, append(probeIn, partials, params));
        } else if (p.sink == JoinPlan.Sink.DISTINCT) {
            LongArray set = new LongArray(1 << p.distinct.bits);
            dcnt = new LongArray(p.distinct.groupCount);
            tasks.fill("dset", set, WireType.I64, 1 << p.distinct.bits, DistinctKernel.EMPTY);
            tasks.fill("dzero", dcnt, WireType.I64, p.distinct.groupCount, 0);
            dflags = p.addDistinctProbe(tasks, probeIn, set, dcnt, rows, tasks.params(rows));
            p.addDistinctCount(tasks, set, dcnt);
            sink = () -> { };
        } else {
            var k = p.keyed;
            LongArray[] slots = new LongArray[k.slots];
            for (int s = 0; s < k.slots; s++) {
                slots[s] = new LongArray(k.keys);
                tasks.fill("zero" + s, slots[s], WireType.I64, k.keys, 0);
            }
            List<Object> args = new ArrayList<>(Arrays.asList(probeIn));
            args.addAll(Arrays.asList(slots));
            args.add(tasks.params(rows));
            tasks.kernel("aggregate", k.kernel, args.toArray());

            int cands = ResidentJoin.TOP_THREADS * p.top.limit;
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
            targs.add(CpuTasks.params(k.keys, ResidentJoin.TOP_THREADS));
            Object[] ta = targs.toArray();
            var top = p.top.kernel.cpu();
            sink = () -> top.run(tasks.pool, tasks.workers, ResidentJoin.TOP_THREADS, ta);
        }
    }

    private static Object[] append(Object[] a, Object... more) {
        Object[] r = Arrays.copyOf(a, a.length + more.length);
        System.arraycopy(more, 0, r, a.length, more.length);
        return r;
    }

    private long decode() {
        long t0 = System.nanoTime();
        need.forEach((t, c) -> engine.decode(t, t.rowGroups(), c, batches.get(t)));
        return System.nanoTime() - t0;
    }

    @Override
    public Result execute() {
        long t0 = System.nanoTime();
        long decodeNs = resident ? 0 : decode();
        long k0 = System.nanoTime();
        tasks.run();
        p.stages.forEach(JoinPlan.Stage::check);
        sink.run();
        Result res;
        if (p.sink == JoinPlan.Sink.DENSE) {
            int slots = p.denseKernel.slots;
            long[] a = partials.getSegment().toArray(ValueLayout.JAVA_LONG);
            BigInteger[] totals = new BigInteger[slots];
            for (int s = 0; s < slots; s++) {
                BigInteger sum = BigInteger.ZERO;
                long acc = 0;
                for (int t = 0; t < denseThreads; t++) {
                    long v = a[s * denseThreads + t];
                    long r = acc + v;
                    if (((acc ^ r) & (v ^ r)) < 0) {
                        sum = sum.add(BigInteger.valueOf(acc));
                        r = v;
                    }
                    acc = r;
                }
                totals[s] = sum.add(BigInteger.valueOf(acc));
            }
            res = p.dense.finish(totals);
        } else if (p.sink == JoinPlan.Sink.DISTINCT) {
            p.checkDistinct(dflags);
            res = p.finishDistinct(dcnt.getSegment().toArray(ValueLayout.JAVA_LONG));
        } else {
            res = p.finishKeyed(cand.getSegment().toArray(ValueLayout.JAVA_INT), vals.getSegment().toArray(ValueLayout.JAVA_LONG));
        }
        long end = System.nanoTime();
        last = new Timings(end - t0, decodeNs, end - k0, 0, end - k0, 0);
        return res;
    }

    @Override
    public Timings timings() {
        return last;
    }
}
