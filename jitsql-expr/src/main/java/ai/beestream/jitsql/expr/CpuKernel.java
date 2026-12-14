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
package ai.beestream.jitsql.expr;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * A generated kernel compiled for the host. The GPU source is rewritten: its {@code KernelContext} becomes a
 * {@link CpuContext}, and each grid-stride loop ({@code for (i = t; i < n; i += threads)}) a loop over the
 * thread's contiguous range, so a thread streams through its own rows instead of interleaving with the others.
 * {@link #run} calls the kernel once per virtual thread, spreading the virtual threads over a pool's workers.
 *
 * <p>With a {@link VectorCodegen.Prefilter}, the loop over a thread's rows goes by blocks: the prefilter tests
 * the block's rows with vector instructions, and the loop body runs only for the rows that pass.
 *
 * <p>An array the kernel only adds to atomically ({@code ctx.atomicAdd}) is not added to atomically on the
 * host: each worker sums into its own copy of it, merged into the array after the kernel, when merging costs
 * less than the atomics would (at most {@link #MAX_COPIES_PER_ADD} copied elements per add the kernel made in
 * its previous run, and at most {@link #MAX_COPY_BYTES} of copies in all); otherwise each worker combines its
 * adds to one index and makes one atomic add per run of them, or adds atomically when its adds seldom repeat
 * an index.
 */
public final class CpuKernel {
    private static final Pattern GRID_LOOP = Pattern.compile("for \\(int (\\w+) = \\w+; \\1 < (\\w+); \\1 \\+= threads\\)");
    private static final Pattern ADD = Pattern.compile("\\n    public static void add\\(TaskGraph.*?\\n    }\\n", Pattern.DOTALL);

    private final MethodHandle kernel;
    /**
     * Elements of the workers' copies, all arrays together, per add the kernel made in its previous run, at
     * most. Adds, not input rows: a selective kernel (Q17's build adds for 1% of the parts) makes few adds
     * into large arrays, and merging the copies would cost more than the atomics.
     */
    static final long MAX_COPIES_PER_ADD = 8;
    /** Adds the kernel made in its last run, all workers together; -1 before its first run. */
    private volatile long lastAdds = -1;
    /** Whether the kernel's adds repeat their index often enough for runs: 1, 0, or -1 before a run has shown it. */
    private volatile int repeats = -1;
    /**
     * Bytes of the workers' copies, all arrays together, at most. Each run zeroes and merges every copy, so with
     * many workers and many keys (Q10's 15M customers, 128 workers: 15 GB) the merge streams more memory than the
     * atomics it saves; and copies this large no longer stay in cache while the kernel adds into them.
     */
    static final long MAX_COPY_BYTES = 256L << 20;
    static final String SUMS = System.getProperty("jitsql.cpuSums", "auto");
    /** Kernel arguments (after the context) that the kernel only adds to atomically. */
    private final int[] summed;
    private final java.util.concurrent.ConcurrentLinkedQueue<Object[][]> spare = new java.util.concurrent.ConcurrentLinkedQueue<>();
    /** The host source the kernel was compiled from. */
    public final String source;

    CpuKernel(String gpuClass, String gpuSource, String method) {
        this(gpuClass, gpuSource, method, null);
    }

    CpuKernel(String gpuClass, String gpuSource, String method, VectorCodegen.Prefilter prefilter) {
        String cls = gpuClass + "Cpu";
        String src = ADD.matcher(gpuSource.replace(gpuClass, cls)).replaceAll("\n")
                .replace("import uk.ac.manchester.tornado.api.KernelContext;\n", "")
                .replace("import uk.ac.manchester.tornado.api.TaskGraph;\n", "")
                .replace("KernelContext ctx", "ai.beestream.jitsql.expr.CpuContext ctx");
        src = segments(src, method);
        if (prefilter != null) {
            src = prefiltered(src, prefilter);
        }
        Matcher m = GRID_LOOP.matcher(src);
        src = m.replaceAll(r -> "for (int " + r.group(1) + " = ctx.lo(" + r.group(2) + "), " + r.group(1) + "End = ctx.hi(" + r.group(2) + "); "
                + r.group(1) + " < " + r.group(1) + "End; " + r.group(1) + "++)");
        if (src.contains("+= threads")) {
            throw new IllegalStateException("a grid-stride loop the host rewrite does not know:\n" + src);
        }
        this.source = src;
        this.summed = summed(src, method);
        try {
            Class<?> k = KernelCompiler.compile(AggregateKernel.PACKAGE + "." + cls, src);
            Method found = null;
            for (Method x : k.getMethods()) {
                if (x.getName().equals(method)) {
                    found = x;
                }
            }
            MethodHandle h = MethodHandles.publicLookup().unreflect(found);
            this.kernel = h.asSpreader(Object[].class, h.type().parameterCount());
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static final Pattern ATOMIC_ADD = Pattern.compile("ctx\\.atomicAdd\\((\\w+), ");

    /** The parameters (counted after the context) that the kernel adds to atomically and reads or writes nowhere else. */
    static int[] summed(String src, String method) {
        int sig = src.indexOf("public static void " + method + "(");
        String[] params = src.substring(src.indexOf('(', sig) + 1, src.indexOf(')', sig)).split(", ");
        List<String> names = new ArrayList<>();
        for (int i = 1; i < params.length; i++) {
            names.add(params[i].substring(params[i].lastIndexOf(' ') + 1));
        }
        java.util.TreeSet<Integer> out = new java.util.TreeSet<>();
        Matcher m = ATOMIC_ADD.matcher(src);
        while (m.find()) {
            String n = m.group(1);
            int i = names.indexOf(n);
            if (i >= 0 && !src.contains("ctx.atomicMax(" + n + ",") && !src.contains(n + "$.getAtIndex") && !src.contains(n + "$.setAtIndex") && !src.contains(n + ".get(") && !src.contains(n + ".set(")) {
                out.add(i);
            }
        }
        return out.stream().mapToInt(Integer::intValue).toArray();
    }

    private static final Pattern ROW_LOOP = Pattern.compile("for \\(int row = \\w+; row < rows; row \\+= threads\\) \\{\n");

    /**
     * The kernel with its loop over rows split into blocks tested by {@code pre}: the body runs for each row
     * whose bit is set, and for every row of a last, partial block (it tests them itself). Unchanged when the kernel has no such loop,
     * or its body could leave the loop early.
     */
    static String prefiltered(String src, VectorCodegen.Prefilter pre) {
        Matcher m = ROW_LOOP.matcher(src);
        if (!m.find()) {
            return src;
        }
        int start = m.start();
        int open = m.end() - 2;
        int depth = 0;
        int close = -1;
        for (int i = open; i < src.length(); i++) {
            char c = src.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}' && --depth == 0) {
                close = i;
                break;
            }
        }
        if (close < 0) {
            return src;
        }
        String body = src.substring(open + 1, close);
        if (body.contains("continue") || body.contains("break") || body.contains("return") || m.find()) {
            return src;
        }
        // One copy of the body: the last, partial block passes all its rows to it.
        String loop = "for (int row$ = ctx.lo(rows), rowEnd$ = ctx.hi(rows); row$ < rowEnd$; row$ += R$) {\n"
                + "long bits$ = row$ + R$ <= rowEnd$ ? " + pre.call("row$") + " : -1L >>> (64 - (rowEnd$ - row$));\n"
                + "while (bits$ != 0L) {\n"
                + "int row = row$ + Long.numberOfTrailingZeros(bits$);\n"
                + "bits$ &= bits$ - 1;\n"
                + body
                + "}\n}";
        String out = src.substring(0, start) + loop + src.substring(close + 1);
        int pkg = out.indexOf(";\n") + 2;
        out = out.substring(0, pkg) + "\n" + VectorCodegen.IMPORTS + out.substring(pkg);
        int end = out.lastIndexOf('}');
        return out.substring(0, end) + VectorCodegen.FIELDS + "\n" + pre.method() + out.substring(end);
    }

    private static final Pattern ARRAY_PARAM = Pattern.compile("\\b(ByteArray|ShortArray|IntArray|LongArray) (\\w+)");

    /**
     * Reads and writes the kernel's arrays through their memory segments, held in locals: {@code a.get(i)} becomes
     * {@code a$.getAtIndex(JAVA_INT_UNALIGNED, i)}, which C2 compiles to a plain load with its bounds check hoisted
     * out of the loop. Atomics still take the array itself.
     */
    static String segments(String src, String method) {
        int sig = src.indexOf("public static void " + method + "(");
        int open = src.indexOf('{', sig);
        String params = src.substring(sig, open);
        StringBuilder locals = new StringBuilder();
        String body = src.substring(open + 1);
        Matcher m = ARRAY_PARAM.matcher(params);
        while (m.find()) {
            String layout = switch (m.group(1)) {
                case "ByteArray" -> "JAVA_BYTE";
                case "ShortArray" -> "JAVA_SHORT_UNALIGNED";
                case "IntArray" -> "JAVA_INT_UNALIGNED";
                default -> "JAVA_LONG_UNALIGNED";
            };
            String n = m.group(2);
            locals.append("\n        final java.lang.foreign.MemorySegment ").append(n).append("$ = ").append(n).append(".getSegment();");
            String l = "java.lang.foreign.ValueLayout." + layout;
            body = body.replaceAll("\\b" + n + "\\.get\\(", n + "\\$.getAtIndex(" + l + ", ")
                    .replaceAll("\\b" + n + "\\.set\\(", n + "\\$.setAtIndex(" + l + ", ");
        }
        return src.substring(0, open + 1) + locals + body;
    }

    /**
     * Runs the kernel as {@code virtualThreads} threads (the grid size its parameters name) on {@code workers}
     * tasks of {@code pool}, and waits for all of them.
     */
    public void run(ExecutorService pool, int workers, int virtualThreads, Object... args) {
        int w = Math.max(1, Math.min(workers, virtualThreads));
        Object[][] parts = parts(w, args);
        List<Future<?>> fs = new ArrayList<>(w);
        java.util.concurrent.atomic.LongAdder adds = new java.util.concurrent.atomic.LongAdder();
        java.util.concurrent.atomic.LongAdder hits = new java.util.concurrent.atomic.LongAdder();
        java.util.concurrent.atomic.LongAdder runAdds = new java.util.concurrent.atomic.LongAdder();
        // Runs pay only where adds repeat their index. Until a run has shown whether they do, one worker
        // combines runs to find out and the others add atomically: a first run of runs everywhere leaves the
        // JIT's code shaped for runs even where every later run is atomic.
        boolean auto = SUMS.equals("auto");
        int repeats = this.repeats;
        boolean allRuns = SUMS.equals("runs") || auto && repeats > 0;
        boolean sample = auto && repeats < 0;
        for (int i = 0; i < w; i++) {
            int from = (int) ((long) virtualThreads * i / w);
            int to = (int) ((long) virtualThreads * (i + 1) / w);
            int worker = i;
            fs.add(pool.submit(() -> {
                CpuContext ctx = new CpuContext(virtualThreads);
                for (int s = 0; s < summed.length; s++) {
                    Object a = args[summed[s]];
                    if (parts == null) {
                        if (allRuns || sample && worker == 0) {
                            ctx.combine(a);
                        }
                        continue;
                    }
                    if (a instanceof LongArray l) {
                        ctx.partial(l, (long[]) parts[s][worker]);
                    } else {
                        ctx.partial((IntArray) a, (int[]) parts[s][worker]);
                    }
                }
                Object[] a = new Object[args.length + 1];
                a[0] = ctx;
                System.arraycopy(args, 0, a, 1, args.length);
                for (int t = from; t < to; t++) {
                    ctx.globalIdx = t;
                    try {
                        kernel.invoke(a);
                    } catch (RuntimeException | Error e) {
                        throw e;
                    } catch (Throwable e) {
                        throw new IllegalStateException(e);
                    }
                }
                ctx.flush();
                adds.add(ctx.adds);
                if (parts == null && (allRuns || sample && worker == 0)) {
                    runAdds.add(ctx.adds);
                    hits.add(ctx.hits);
                }
                return null;
            }));
        }
        for (Future<?> f : fs) {
            try {
                f.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (ExecutionException e) {
                throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
            }
        }
        if (parts != null) {
            merge(pool, w, parts, args);
            spare.add(parts);
        }
        lastAdds = adds.sum();
        if (auto && parts == null && summed.length > 0) {
            if (runAdds.sum() > 0) {
                this.repeats = 4 * hits.sum() >= runAdds.sum() ? 1 : 0;
            } else if (adds.sum() > 0) {
                // The sampling worker's rows made no adds, the others did: decide for atomics rather than sample forever.
                this.repeats = 0;
            }
        }
    }

    /**
     * Per summed array, per worker, a zeroed copy of it; or null where the copies would cost more than the
     * atomics: more elements than {@link #MAX_COPIES_PER_ADD} per add of its last run (before
     * its first, per input row), or more than {@link #MAX_COPY_BYTES}.
     */
    private Object[][] parts(int w, Object[] args) {
        if (summed.length == 0 || !SUMS.equals("auto") && !SUMS.equals("copies")) {
            return null;
        }
        long elements = 0;
        long bytes = 0;
        for (int i : summed) {
            int n = ((uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray) args[i]).getSize();
            elements += n;
            bytes += (long) n * (args[i] instanceof LongArray ? Long.BYTES : Integer.BYTES);
        }
        // Before the first run, every input row is taken to add: starting without copies where the later runs
        // use them leaves the JIT's code tuned for the other path (Q13 1.5× slower).
        long adds = lastAdds >= 0 ? lastAdds
                : args[args.length - 1] instanceof IntArray p ? p.get(ai.beestream.jitsql.kernels.Params.ROWS) : 0;
        if (SUMS.equals("auto") && (long) w * elements > MAX_COPIES_PER_ADD * adds || (long) w * bytes > Math.min(MAX_COPY_BYTES, Runtime.getRuntime().maxMemory() / 8)) {
            return null;
        }
        Object[][] parts = spare.poll();
        if (parts != null && fits(parts, w, args)) {
            return parts;
        }
        parts = new Object[summed.length][w];
        for (int s = 0; s < summed.length; s++) {
            Object a = args[summed[s]];
            for (int i = 0; i < w; i++) {
                parts[s][i] = a instanceof LongArray l ? new long[l.getSize()] : new int[((IntArray) a).getSize()];
            }
        }
        return parts;
    }

    private boolean fits(Object[][] parts, int w, Object[] args) {
        for (int s = 0; s < summed.length; s++) {
            Object a = args[summed[s]];
            int n = a instanceof LongArray l ? l.getSize() : ((IntArray) a).getSize();
            if (parts[s].length != w || (parts[s][0] instanceof long[] x ? x.length : ((int[]) parts[s][0]).length) != n
                    || (parts[s][0] instanceof long[]) != (a instanceof LongArray)) {
                return false;
            }
        }
        return true;
    }

    /** Adds the workers' copies into their arrays, in stretches of the arrays on the pool, and zeroes the copies. */
    private void merge(ExecutorService pool, int w, Object[][] parts, Object[] args) {
        List<Future<?>> fs = new ArrayList<>();
        for (int s = 0; s < summed.length; s++) {
            Object a = args[summed[s]];
            Object[] copies = parts[s];
            java.lang.foreign.MemorySegment seg = ((uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray) a).getSegment();
            int n = a instanceof LongArray l ? l.getSize() : ((IntArray) a).getSize();
            int chunks = n < (1 << 14) ? 1 : w;
            for (int c = 0; c < chunks; c++) {
                int from = (int) ((long) n * c / chunks);
                int to = (int) ((long) n * (c + 1) / chunks);
                Runnable r = copies[0] instanceof long[] ? () -> mergeLongs(seg, copies, from, to) : () -> mergeInts(seg, copies, from, to);
                if (chunks == 1) {
                    r.run();
                } else {
                    fs.add(pool.submit(r));
                }
            }
        }
        for (Future<?> f : fs) {
            try {
                f.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            } catch (ExecutionException e) {
                throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
            }
        }
    }

    private static void mergeLongs(java.lang.foreign.MemorySegment seg, Object[] copies, int from, int to) {
        for (int k = from; k < to; k++) {
            long sum = 0;
            for (Object c : copies) {
                long[] x = (long[]) c;
                sum += x[k];
                x[k] = 0;
            }
            if (sum != 0) {
                seg.setAtIndex(java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED, k, seg.getAtIndex(java.lang.foreign.ValueLayout.JAVA_LONG_UNALIGNED, k) + sum);
            }
        }
    }

    private static void mergeInts(java.lang.foreign.MemorySegment seg, Object[] copies, int from, int to) {
        for (int k = from; k < to; k++) {
            int sum = 0;
            for (Object c : copies) {
                int[] x = (int[]) c;
                sum += x[k];
                x[k] = 0;
            }
            if (sum != 0) {
                seg.setAtIndex(java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED, k, seg.getAtIndex(java.lang.foreign.ValueLayout.JAVA_INT_UNALIGNED, k) + sum);
            }
        }
    }
}
