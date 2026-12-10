package ai.beestream.jitexec.expr;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.kernels.Params;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * A generated kernel that filters rows and sums values per group: one fused pass of {@code WHERE},
 * {@code GROUP BY} and {@code SUM}/{@code COUNT}.
 *
 * <p>Thread {@code t} reads rows {@code t, t + threads, ...} and keeps, per group, a count and one 64-bit sum
 * per aggregate input: {@link #width} slots per group, {@link #slots} in all. It writes slot {@code s} to
 * {@code partials[s * threads + t]}, the layout {@code Reduce.chunks} sums. The group of a row is a dense
 * number computed from its key columns (dictionary codes or small integers).
 *
 * <p>Where the sums live depends on the group count: in registers for one group, in local memory for up to
 * {@link #MAX_SHARED_SLOTS} slots, else in the partials array itself.
 */
public final class AggregateKernel {
    public enum Variant {
        REGISTERS, SHARED, GLOBAL
    }

    /** Slots a kernel keeps in local memory: 48 slots of 128 threads use 48 KB. */
    public static final int MAX_SHARED_SLOTS = 48;
    static final int SHARED_LOCAL = 128;
    static final int DEFAULT_LOCAL = 256;
    static final String PACKAGE = "ai.beestream.jitexec.gen";

    /** What to generate: input columns (kernel parameters in this order), filter, group keys and sum inputs. */
    public record Spec(List<Column> columns, Expr predicate, List<Column> keys, List<Expr> sums) {
        public Spec {
            columns = List.copyOf(columns);
            keys = List.copyOf(keys);
            sums = List.copyOf(sums);
        }
    }

    public final Spec spec;
    public final String className;
    public final String source;
    public final Variant variant;
    /** Work-group size the kernel must run with. */
    public final int local;
    public final int groups;
    /** Slots per group: the count, then one per sum. */
    public final int width;
    public final int slots;
    /** Per key: its lowest value and its number of values; group = horner over (value - lo). */
    public final long[] keyLo;
    public final int[] keyCard;
    /** Decimal scale of each sum. */
    public final int[] sumScales;
    /** Rows whose sums still fit 64 bits whatever their values: bounds the rows one partial or chunk may add. */
    public final long safeRows;
    private Method add;
    private final String loads;

    private static int count(String s, String sub) {
        int n = 0;
        for (int i = s.indexOf(sub); i >= 0; i = s.indexOf(sub, i + sub.length())) {
            n++;
        }
        return n;
    }

    private String loadsAt(String indent) {
        StringBuilder b = new StringBuilder();
        for (String l : loads.split("\n")) {
            if (!l.isEmpty()) {
                b.append(indent).append(l).append('\n');
            }
        }
        return b.toString();
    }

    private AggregateKernel(Spec spec) {
        this.spec = spec;
        Codegen cg = new Codegen(spec.columns());
        String pred = spec.predicate() == null ? "true" : cg.condition(spec.predicate()).src();
        List<Codegen.Code> sums = new ArrayList<>();
        for (Expr e : spec.sums()) {
            sums.add(cg.number(e));
        }
        keyLo = new long[spec.keys().size()];
        keyCard = new int[spec.keys().size()];
        long g = 1;
        StringBuilder gid = new StringBuilder();
        for (int k = 0; k < spec.keys().size(); k++) {
            Column c = spec.keys().get(k);
            if (!Codegen.groupable(c)) {
                throw new UnsupportedOperationException("group key " + c.name() + " is not a string or a small integer range");
            }
            keyLo[k] = c.lo();
            keyCard[k] = Math.toIntExact(c.hi() - c.lo() + 1);
            g *= keyCard[k];
            int idx = spec.columns().indexOf(c);
            if (idx < 0) {
                throw new IllegalArgumentException("group key " + c.name() + " is not an input column");
            }
            String v = "(c" + idx + ".get(row)" + (c.lo() == 0 ? "" : " - " + c.lo()) + ")";
            gid = k == 0 ? new StringBuilder(v) : new StringBuilder("(" + gid + " * " + keyCard[k] + " + " + v + ")");
        }
        if (g > (1 << 20)) {
            throw new UnsupportedOperationException(g + " groups: dense grouping is limited to 2^20");
        }
        groups = (int) g;
        width = 1 + sums.size();
        slots = groups * width;
        sumScales = sums.stream().mapToInt(Codegen.Code::scale).toArray();
        BigInteger maxAbs = BigInteger.ONE;
        for (Codegen.Code c : sums) {
            maxAbs = maxAbs.max(c.maxAbs());
        }
        safeRows = Math.min(1L << 30, Codegen.LONG_MAX.divide(maxAbs).longValue());
        if (safeRows < 1) {
            throw new ArithmeticException("a single value may overflow 64 bits");
        }
        variant = groups == 1 ? Variant.REGISTERS : slots <= MAX_SHARED_SLOTS ? Variant.SHARED : Variant.GLOBAL;
        local = variant == Variant.SHARED ? SHARED_LOCAL : DEFAULT_LOCAL;
        // A column the filter reads more than once is loaded once per row, before the filter.
        StringBuilder loads = new StringBuilder();
        for (int i = 0; i < spec.columns().size(); i++) {
            String read = "c" + i + ".get(row)";
            if (count(pred, read) > 1) {
                String v = "r" + i;
                loads.append(spec.columns().get(i).wire() == ai.beestream.jitexec.columnar.WireType.I64 ? "long " : "int ").append(v).append(" = ").append(read).append(";\n");
                pred = pred.replace(read, v);
                gid = new StringBuilder(gid.toString().replace(read, v));
                for (int k = 0; k < sums.size(); k++) {
                    Codegen.Code c = sums.get(k);
                    sums.set(k, c.withSrc(c.src().replace(read, v)));
                }
            }
        }
        this.loads = loads.toString();
        String body = body(pred, gid.toString(), sums);
        String placeholder = "__CLASS__";
        String src = source(placeholder, body);
        className = "Agg" + hash(src);
        source = src.replace(placeholder, className);
    }

    /** Generates the kernel for {@code spec}; javac compiles it on first {@link #addTo}. */
    public static AggregateKernel generate(Spec spec) {
        return new AggregateKernel(spec);
    }

    private String body(String pred, String gid, List<Codegen.Code> sums) {
        String rowsP = "p.get(" + Params.ROWS + ")";
        String threadsP = "p.get(" + Params.THREADS + ")";
        StringBuilder b = new StringBuilder();
        switch (variant) {
            case REGISTERS -> {
                b.append("        int t = ctx.globalIdx;\n");
                b.append("        int threads = ").append(threadsP).append(";\n");
                b.append("        if (t < threads) {\n");
                b.append("            int rows = ").append(rowsP).append(";\n");
                for (int s = 0; s < width; s++) {
                    b.append("            long a").append(s).append(" = 0L;\n");
                }
                b.append("            for (int row = t; row < rows; row += threads) {\n");
                b.append(loadsAt("                "));
                b.append("                if (").append(pred).append(") {\n");
                b.append("                    a0 += 1L;\n");
                for (int s = 1; s < width; s++) {
                    b.append("                    a").append(s).append(" += ").append(sums.get(s - 1).src()).append(";\n");
                }
                b.append("                }\n            }\n");
                for (int s = 0; s < width; s++) {
                    b.append("            lp.set(").append(s == 0 ? "" : s + " * threads + ").append("t, a").append(s).append(");\n");
                }
                b.append("        }\n");
            }
            case SHARED -> {
                int l = SHARED_LOCAL;
                b.append("        long[] acc = ctx.allocateLongLocalArray(").append(slots * l).append(");\n");
                b.append("        int lid = ctx.localIdx;\n");
                b.append("        int t = ctx.globalIdx;\n");
                b.append("        int threads = ").append(threadsP).append(";\n");
                b.append("        for (int s = 0; s < ").append(slots).append("; s++) {\n");
                b.append("            acc[s * ").append(l).append(" + lid] = 0L;\n        }\n");
                b.append("        if (t < threads) {\n");
                b.append("            int rows = ").append(rowsP).append(";\n");
                b.append("            for (int row = t; row < rows; row += threads) {\n");
                b.append(loadsAt("                "));
                b.append("                if (").append(pred).append(") {\n");
                b.append("                    int b = ").append(gid).append(" * ").append(width * l).append(" + lid;\n");
                b.append("                    acc[b] += 1L;\n");
                for (int s = 1; s < width; s++) {
                    b.append("                    acc[b + ").append(s * l).append("] += ").append(sums.get(s - 1).src()).append(";\n");
                }
                b.append("                }\n            }\n");
                b.append("            for (int s = 0; s < ").append(slots).append("; s++) {\n");
                b.append("                lp.set(s * threads + t, acc[s * ").append(l).append(" + lid]);\n            }\n");
                b.append("        }\n");
            }
            case GLOBAL -> {
                b.append("        int t = ctx.globalIdx;\n");
                b.append("        int threads = ").append(threadsP).append(";\n");
                b.append("        if (t < threads) {\n");
                b.append("            int rows = ").append(rowsP).append(";\n");
                b.append("            for (int s = 0; s < ").append(slots).append("; s++) {\n");
                b.append("                lp.set(s * threads + t, 0L);\n            }\n");
                b.append("            for (int row = t; row < rows; row += threads) {\n");
                b.append(loadsAt("                "));
                b.append("                if (").append(pred).append(") {\n");
                b.append("                    int b = ").append(gid).append(" * ").append(width).append(" * threads + t;\n");
                b.append("                    lp.set(b, lp.get(b) + 1L);\n");
                for (int s = 1; s < width; s++) {
                    String i = "b + " + s + " * threads";
                    b.append("                    lp.set(").append(i).append(", lp.get(").append(i).append(") + ").append(sums.get(s - 1).src()).append(");\n");
                }
                b.append("                }\n            }\n");
                b.append("        }\n");
            }
        }
        return b.toString();
    }

    private String source(String cls, String body) {
        StringBuilder params = new StringBuilder();
        StringBuilder casts = new StringBuilder();
        for (int i = 0; i < spec.columns().size(); i++) {
            String type = spec.columns().get(i).wire().arrayClass;
            params.append(type).append(" c").append(i).append(", ");
            casts.append("(").append(type).append(") c[").append(i).append("], ");
        }
        return "package " + PACKAGE + ";\n\n"
                + "import uk.ac.manchester.tornado.api.KernelContext;\n"
                + "import uk.ac.manchester.tornado.api.TaskGraph;\n"
                + "import uk.ac.manchester.tornado.api.types.arrays.*;\n\n"
                + "public final class " + cls + " {\n"
                + "    public static void partial(KernelContext ctx, " + params + "LongArray lp, IntArray p) {\n"
                + body
                + "    }\n\n"
                + "    public static void add(TaskGraph g, String name, KernelContext ctx, Object[] c, LongArray lp, IntArray p) {\n"
                + "        g.task(name, " + cls + "::partial, ctx, " + casts + "lp, p);\n"
                + "    }\n"
                + "}\n";
    }

    private static String hash(String s) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-1").digest(s.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Compiles the kernel if needed and adds it to {@code g} as task {@code name}, over {@code arrays} in column order. */
    public void addTo(TaskGraph g, String name, KernelContext ctx, Object[] arrays, LongArray partials, IntArray params) {
        if (arrays.length != spec.columns().size()) {
            throw new IllegalArgumentException(arrays.length + " arrays for " + spec.columns().size() + " columns");
        }
        try {
            if (add == null) {
                Class<?> k = KernelCompiler.compile(PACKAGE + "." + className, source);
                add = k.getMethod("add", TaskGraph.class, String.class, KernelContext.class, Object[].class, LongArray.class, IntArray.class);
            }
            add.invoke(null, g, name, ctx, arrays, partials, params);
        } catch (NoSuchMethodException | IllegalAccessException e) {
            throw new IllegalStateException(e);
        } catch (InvocationTargetException e) {
            throw new IllegalStateException(e.getCause());
        }
    }

    /** The key values of group {@code group}, in key order (codes for string keys). */
    public long[] keyValues(int group) {
        long[] v = new long[keyCard.length];
        int g = group;
        for (int k = keyCard.length - 1; k >= 0; k--) {
            v[k] = keyLo[k] + g % keyCard[k];
            g /= keyCard[k];
        }
        return v;
    }
}
