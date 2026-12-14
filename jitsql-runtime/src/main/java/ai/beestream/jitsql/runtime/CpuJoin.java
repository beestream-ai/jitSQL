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
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.expr.Inputs;
import ai.beestream.jitsql.expr.RowSelection;
import ai.beestream.jitsql.kernels.Params;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.Table;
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
    private final Map<Table, Batch> batches = new LinkedHashMap<>();
    private final Map<Table, List<Column>> need = new LinkedHashMap<>();
    /** Tables read filter first ({@code CPU} only): their filter's columns, then the others for the rows that may pass. */
    private final Map<Table, Filtered> filtered = new LinkedHashMap<>();
    private final CpuTasks tasks;
    private final Runnable sink;
    private Timings last;

    // DENSE
    private LongArray partials;
    private int denseThreads;
    // DISTINCT
    private LongArray dcnt;
    /** Minima and maxima over many groups ({@link JoinPlan#newExtremes}), or null. */
    private int[] ext;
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

        Map<Table, Set<Column>> cols = new LinkedHashMap<>();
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
        } else {
            Map<Table, Integer> uses = new HashMap<>();
            pipes.forEach(pp -> uses.merge(pp.table, 1, Integer::sum));
            for (JoinPlan.Pipeline pp : pipes) {
                if (uses.get(pp.table) == 1 && pp.predicate != null) {
                    Filtered f = Filtered.of(pp, need.get(pp.table));
                    if (f != null) {
                        filtered.put(pp.table, f);
                    }
                }
            }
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
            ext = p.newExtremes();
            dflags = p.addDistinctProbe(tasks, probeIn, set, dcnt, ext, rows, tasks.params(rows));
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
            ext = p.newExtremes();
            if (ext != null) {
                tasks.zeroInts("zext", ext, ext.length);
                args.add(ext);
            }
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
        need.forEach((t, c) -> {
            Filtered f = filtered.get(t);
            Batch b = batches.get(t);
            if (f == null) {
                engine.decode(t, t.rowGroups(), c, b);
            } else {
                f.decode(engine, t, b, tasks);
            }
        });
        return System.nanoTime() - t0;
    }

    /**
     * A table read filter first. Row groups whose column statistics show that no row can pass a row-local
     * test of the filter are not read: one column of that test is filled with a value that fails it, so the
     * kernels drop those rows. Of the other row groups, {@link #first} (the columns of the filter and the join
     * keys) is read for every row, then {@link #rest} only for the rows the filter's vector tests ({@link #sel},
     * if any) say may pass. Rows not read keep whatever they held; the kernels test them and never read further.
     */
    private static final class Filtered {
        /** The share of rows, estimated from the statistics, at most this many of which may pass for {@link #sel}. */
        static final double MAX_PASSING = 0.3;
        /** Rows per selection task: a multiple of 64, so no two tasks share a word of the selection. */
        static final int CHUNK = 1 << 16;

        /** A row group not read: {@code column} is filled with {@code value} for its rows, which fails the filter. */
        record Skip(Table.RowGroup rg, int off, Column column, long value) {
        }

        final List<Column> first;
        final List<Column> rest;
        final RowSelection sel;
        final List<String> selColumns;
        final List<Skip> skips;
        /** A bit per row of the row groups read, or null when every row group is read. */
        final long[] kept;
        long[] bits;
        /** The skipped row groups' filter column is filled once: no later read writes those rows. */
        private boolean filled;

        private Filtered(List<Column> first, List<Column> rest, RowSelection sel, List<String> selColumns, List<Skip> skips, long[] kept) {
            this.first = first;
            this.rest = rest;
            this.sel = sel;
            this.selColumns = selColumns;
            this.skips = skips;
            this.kept = kept;
        }

        static Filtered of(JoinPlan.Pipeline pp, List<Column> cols) {
            Inputs in = pp.inputs;
            RowSelection sel = RowSelection.of(in, pp.predicate, MAX_PASSING);
            List<Skip> skips = skips(pp);
            Set<String> early = new LinkedHashSet<>(Expr.columns(pp.predicate));
            for (Inputs.Probe pr : in.probes()) {
                early.addAll(pr.keys());
                if (pr.key() != null) {
                    early.add(pr.key());
                }
            }
            List<String> selColumns = sel == null ? List.of() : sel.columns.stream().map(i -> in.columns().get(i).name()).toList();
            early.addAll(selColumns);
            List<Column> first = new ArrayList<>();
            List<Column> rest = new ArrayList<>();
            for (Column c : cols) {
                (early.contains(c.name()) ? first : rest).add(c);
            }
            if (skips.isEmpty() && (sel == null || rest.isEmpty())) {
                return null;
            }
            long[] kept = null;
            if (!skips.isEmpty()) {
                int rows = Math.toIntExact(pp.table.rows());
                kept = new long[(rows + 63) >>> 6];
                set(kept, 0, rows);
                for (Skip k : skips) {
                    clear(kept, k.off(), k.off() + k.rg().rows());
                }
            }
            return new Filtered(first, rest, sel, selColumns, skips, kept);
        }

        /** The row groups of {@code pp}'s table that no row of can pass a row-local comparison of its filter. */
        private static List<Skip> skips(JoinPlan.Pipeline pp) {
            List<Expr> conj = new ArrayList<>();
            flatten(pp.predicate, conj);
            List<Skip> out = new ArrayList<>();
            int off = 0;
            for (Table.RowGroup rg : pp.table.rowGroups()) {
                for (Expr e : conj) {
                    Skip k = refuted(pp, rg, off, e);
                    if (k != null) {
                        out.add(k);
                        break;
                    }
                }
                off += rg.rows();
            }
            return out;
        }

        private static void flatten(Expr e, List<Expr> out) {
            if (e instanceof Expr.And a) {
                flatten(a.left(), out);
                flatten(a.right(), out);
            } else {
                out.add(e);
            }
        }

        /**
         * A skip of {@code rg} if its statistics show that no row passes {@code e}: a comparison of an integer or
         * date column read at the row with a constant, or such a column {@code IN} constants. Else null.
         */
        private static Skip refuted(JoinPlan.Pipeline pp, Table.RowGroup rg, int off, Expr e) {
            Expr col;
            String op;
            List<Expr> lits;
            if (e instanceof Expr.Cmp c && c.left() instanceof Expr.Col && constant(c.right())) {
                col = c.left();
                op = c.op();
                lits = List.of(c.right());
            } else if (e instanceof Expr.Cmp c && c.right() instanceof Expr.Col && constant(c.left())) {
                col = c.right();
                op = switch (c.op()) {
                    case "<" -> ">";
                    case "<=" -> ">=";
                    case ">" -> "<";
                    case ">=" -> "<=";
                    default -> c.op();
                };
                lits = List.of(c.left());
            } else if (e instanceof Expr.In i && i.value() instanceof Expr.Col && i.list().stream().allMatch(Filtered::constant)) {
                col = i.value();
                op = "in";
                lits = i.list();
            } else {
                return null;
            }
            String name = ((Expr.Col) col).name();
            int at = pp.inputs.indexOf(name);
            if (at < 0 || !pp.inputs.index().get(at).equals("row")) {
                return null;
            }
            long[] range = pp.table.range(rg, name);
            Column c = pp.table.column(name);
            if (range == null || c.type().scale() != 0
                    || (c.type().kind() != ai.beestream.jitsql.columnar.SqlType.Kind.INTEGER && c.type().kind() != ai.beestream.jitsql.columnar.SqlType.Kind.DATE)) {
                return null;
            }
            BigInteger lo = BigInteger.valueOf(range[0]);
            BigInteger hi = BigInteger.valueOf(range[1]);
            boolean none = true;
            for (Expr l : lits) {
                java.math.BigDecimal v = value(l);
                boolean may = switch (op) {
                    case "==", "in" -> v.compareTo(new java.math.BigDecimal(lo)) >= 0 && v.compareTo(new java.math.BigDecimal(hi)) <= 0;
                    case "!=" -> !(lo.equals(hi) && v.compareTo(new java.math.BigDecimal(lo)) == 0);
                    case "<" -> new java.math.BigDecimal(lo).compareTo(v) < 0;
                    case "<=" -> new java.math.BigDecimal(lo).compareTo(v) <= 0;
                    case ">" -> new java.math.BigDecimal(hi).compareTo(v) > 0;
                    case ">=" -> new java.math.BigDecimal(hi).compareTo(v) >= 0;
                    default -> true;
                };
                if (may) {
                    none = false;
                    break;
                }
            }
            return none && range[0] >= c.lo() && range[0] <= c.hi() ? new Skip(rg, off, c, range[0]) : null;
        }

        private static boolean constant(Expr e) {
            return e instanceof Expr.Num || e instanceof Expr.DateLit;
        }

        private static java.math.BigDecimal value(Expr e) {
            return e instanceof Expr.Num n ? n.value() : java.math.BigDecimal.valueOf(((Expr.DateLit) e).value().toEpochDay());
        }

        void decode(Engine engine, Table t, Batch b, CpuTasks tasks) {
            int rows = Math.toIntExact(t.rows());
            engine.decode(t, t.rowGroups(), first, b, kept);
            if (!filled) {
                for (Skip k : skips) {
                    java.lang.foreign.MemorySegment seg = b.array(k.column().name()).getSegment();
                    for (int r = k.off(), end = k.off() + k.rg().rows(); r < end; r++) {
                        k.column().wire().set(seg, r, k.value());
                    }
                }
                filled = true;
            }
            if (rest.isEmpty()) {
                return;
            }
            long[] use = kept;
            if (sel != null) {
                select(b, rows, tasks);
                if (kept != null) {
                    for (int i = 0; i < kept.length; i++) {
                        bits[i] &= kept[i];
                    }
                }
                use = bits;
            }
            engine.decode(t, t.rowGroups(), rest, b, use);
        }

        private static void set(long[] bits, int from, int to) {
            for (int r = from; r < to; r++) {
                bits[r >>> 6] |= 1L << (r & 63);
            }
        }

        private static void clear(long[] bits, int from, int to) {
            for (int r = from; r < to; r++) {
                bits[r >>> 6] &= ~(1L << (r & 63));
            }
        }

        void select(Batch b, int rows, CpuTasks tasks) {
            int words = (rows + 63) >>> 6;
            if (bits == null || bits.length < words) {
                bits = new long[words];
            } else {
                Arrays.fill(bits, 0L);
            }
            java.lang.foreign.MemorySegment[] segs = new java.lang.foreign.MemorySegment[selColumns.size()];
            for (int i = 0; i < segs.length; i++) {
                segs[i] = b.array(selColumns.get(i)).getSegment();
            }
            List<java.util.concurrent.Callable<Void>> jobs = new ArrayList<>();
            for (int from = 0; from < rows; from += CHUNK) {
                int f = from;
                int to = Math.min(rows, from + CHUNK);
                jobs.add(() -> {
                    sel.select(f, to, bits, segs);
                    return null;
                });
            }
            try {
                for (var fut : tasks.pool.invokeAll(jobs)) {
                    fut.get();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (java.util.concurrent.ExecutionException e) {
                throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
            }
        }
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
            int w = p.denseKernel.width;
            int sw = p.denseKernel.sumWidth;
            for (int s = 0; s < slots; s++) {
                if (s % w >= sw) {
                    // A minimum or maximum: the largest of the threads' encodings (0: none).
                    long m = 0;
                    for (int t = 0; t < denseThreads; t++) {
                        m = Math.max(m, a[s * denseThreads + t]);
                    }
                    totals[s] = BigInteger.valueOf(m);
                    continue;
                }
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
            res = p.finishDistinct(dcnt.getSegment().toArray(ValueLayout.JAVA_LONG), ext);
        } else {
            res = p.finishKeyed(cand.getSegment().toArray(ValueLayout.JAVA_INT), vals.getSegment().toArray(ValueLayout.JAVA_LONG), ext);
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
