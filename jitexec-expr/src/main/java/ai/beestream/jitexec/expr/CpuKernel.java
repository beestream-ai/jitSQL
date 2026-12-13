package ai.beestream.jitexec.expr;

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

/**
 * A generated kernel compiled for the host. The GPU source is rewritten: its {@code KernelContext} becomes a
 * {@link CpuContext}, and each grid-stride loop ({@code for (i = t; i < n; i += threads)}) a loop over the
 * thread's contiguous range, so a thread streams through its own rows instead of interleaving with the others.
 * {@link #run} calls the kernel once per virtual thread, spreading the virtual threads over a pool's workers.
 *
 * <p>With a {@link VectorCodegen.Prefilter}, the loop over a thread's rows goes by blocks: the prefilter tests
 * the block's rows with vector instructions, and the loop body runs only for the rows that pass.
 */
public final class CpuKernel {
    private static final Pattern GRID_LOOP = Pattern.compile("for \\(int (\\w+) = \\w+; \\1 < (\\w+); \\1 \\+= threads\\)");
    private static final Pattern ADD = Pattern.compile("\\n    public static void add\\(TaskGraph.*?\\n    }\\n", Pattern.DOTALL);

    private final MethodHandle kernel;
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
                .replace("KernelContext ctx", "ai.beestream.jitexec.expr.CpuContext ctx");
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
        List<Future<?>> fs = new ArrayList<>(w);
        for (int i = 0; i < w; i++) {
            int from = (int) ((long) virtualThreads * i / w);
            int to = (int) ((long) virtualThreads * (i + 1) / w);
            fs.add(pool.submit(() -> {
                CpuContext ctx = new CpuContext(virtualThreads);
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
    }
}
