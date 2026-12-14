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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.WireType;
import ai.beestream.jitsql.kernels.Params;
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
 * {@link #MAX_SHARED_SLOTS} slots, else in the partials array itself. In local memory, each work-group holds
 * every thread's slots, so its size is the largest that fits the device's local memory: 128 threads on a device
 * with 48 KB or more, fewer on one with less (64 for most slot counts on an Apple GPU's 32 KB).
 */
public final class AggregateKernel {
    public enum Variant {
        REGISTERS, SHARED, GLOBAL
    }

    /** Slots a kernel keeps in registers, branching on the group. */
    public static final int MAX_REGISTER_SLOTS = 16;
    /** Slots a kernel keeps in local memory: 48 slots of 128 threads use 48 KB. */
    public static final int MAX_SHARED_SLOTS = 48;
    /** Local memory per work-group assumed when no device says otherwise: what CUDA gives a block. */
    public static final long DEFAULT_LOCAL_MEMORY = 48 * 1024;
    static final int SHARED_LOCAL = 128;
    /** The smallest work-group the local-memory variant runs with; below it the sums stay in global memory. */
    static final int MIN_SHARED_LOCAL = 32;
    static final int DEFAULT_LOCAL = 256;
    static final String PACKAGE = "ai.beestream.jitsql.gen";

    /** What to generate: inputs (kernel parameters in this order), filter, group keys, sum inputs and minima or maxima. */
    public record Spec(Inputs inputs, Expr predicate, List<Column> keys, List<Expr> sums, List<Extreme.Want> extremes) {
        public Spec {
            keys = List.copyOf(keys);
            sums = List.copyOf(sums);
            extremes = List.copyOf(extremes);
        }

        public Spec(Inputs inputs, Expr predicate, List<Column> keys, List<Expr> sums) {
            this(inputs, predicate, keys, sums, List.of());
        }

        /** Over the scanned table's columns only. */
        public Spec(List<Column> columns, Expr predicate, List<Column> keys, List<Expr> sums) {
            this(Inputs.rows(columns), predicate, keys, sums);
        }

        public List<Column> columns() {
            return inputs.columns();
        }
    }

    public final Spec spec;
    public final String className;
    public final String source;
    public final Variant variant;
    /** Work-group size the kernel must run with. */
    public final int local;
    public final int groups;
    /** Slots per group: the count, then one per sum, then one per minimum or maximum. */
    public final int width;
    /** Slots per group that are added: the count and the sums; the rest are minima or maxima ({@link Extreme}). */
    public final int sumWidth;
    public final List<Extreme> extremes;
    public final int slots;
    /** Per key: its lowest value and its number of values; group = horner over (value - lo). */
    public final long[] keyLo;
    public final int[] keyCard;
    /**
     * Per key, the values the filter allows when it restricts the key to a list ({@code key IN (...)} or
     * {@code key = ...} at the top level), else null: the key's group index is then its position in the list.
     */
    public final long[][] keyDomain;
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

    /** The largest power-of-two work-group, at most {@link #SHARED_LOCAL}, whose slots fit {@code localMemory}; 0 if none does. */
    static int sharedLocal(int slots, long localMemory) {
        for (int l = SHARED_LOCAL; l >= MIN_SHARED_LOCAL; l >>= 1) {
            if ((long) slots * l * Long.BYTES <= localMemory) {
                return l;
            }
        }
        return 0;
    }

    private AggregateKernel(Spec spec, long localMemory) {
        this.spec = spec;
        Codegen cg = spec.inputs().codegen();
        Inputs.Gate gate = spec.inputs().gate(cg, spec.predicate());
        String pred = gate.local();
        String open = gate.open();
        List<Codegen.Code> sums = new ArrayList<>();
        for (Expr e : spec.sums()) {
            sums.add(cg.number(e));
        }
        keyLo = new long[spec.keys().size()];
        keyCard = new int[spec.keys().size()];
        keyDomain = new long[spec.keys().size()][];
        long g = 1;
        StringBuilder gid = new StringBuilder();
        for (int k = 0; k < spec.keys().size(); k++) {
            Column c = spec.keys().get(k);
            if (!Codegen.groupable(c)) {
                throw new UnsupportedOperationException("group key " + c.name() + " is not a string or a small integer range");
            }
            keyLo[k] = c.lo();
            keyCard[k] = Math.toIntExact(c.hi() - c.lo() + 1);
            keyDomain[k] = domain(cg, c, spec.predicate());
            String v;
            if (keyDomain[k] != null) {
                long[] d = keyDomain[k];
                keyCard[k] = d.length;
                String read = spec.inputs().read(c.name());
                StringBuilder t = new StringBuilder(String.valueOf(d.length - 1));
                for (int i = d.length - 2; i >= 0; i--) {
                    t = new StringBuilder("(" + read + " == " + d[i] + " ? " + i + " : " + t + ")");
                }
                v = "(" + t + ")";
            } else {
                v = "(" + spec.inputs().read(c.name()) + (c.lo() == 0 ? "" : " - " + c.lo()) + ")";
                if (c.wire() == WireType.I64) {
                    v = "((int) " + v + ")";
                }
            }
            g *= keyCard[k];
            gid = k == 0 ? new StringBuilder(v) : new StringBuilder("(" + gid + " * " + keyCard[k] + " + " + v + ")");
        }
        if (g > (1 << 20)) {
            throw new UnsupportedOperationException(g + " groups: dense grouping is limited to 2^20");
        }
        groups = (int) g;
        extremes = spec.extremes().stream().map(w -> new Extreme(cg, w)).toList();
        sumWidth = 1 + sums.size();
        width = sumWidth + extremes.size();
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
        int shared = sharedLocal(slots, localMemory);
        variant = slots <= MAX_REGISTER_SLOTS ? Variant.REGISTERS : slots <= MAX_SHARED_SLOTS && shared > 0 ? Variant.SHARED : Variant.GLOBAL;
        local = variant == Variant.SHARED ? shared : DEFAULT_LOCAL;
        // A column the filter reads more than once is loaded once per row, before the filter.
        StringBuilder loads = new StringBuilder();
        for (int i = 0; i < spec.columns().size(); i++) {
            String read = "c" + i + ".get(row)";
            if (count(pred, read) > 1) {
                String v = "r" + i;
                loads.append(spec.columns().get(i).wire() == ai.beestream.jitsql.columnar.WireType.I64 ? "long " : "int ").append(v).append(" = ").append(read).append(";\n");
                pred = pred.replace(read, v);
                open = open.replace(read, v);
                gid = new StringBuilder(gid.toString().replace(read, v));
                for (int k = 0; k < sums.size(); k++) {
                    Codegen.Code c = sums.get(k);
                    sums.set(k, c.withSrc(c.src().replace(read, v)));
                }
                for (Extreme x : extremes) {
                    x.value = x.value.replace(read, v);
                    x.nul = x.nul == null ? null : x.nul.replace(read, v);
                }
            }
        }
        this.loads = loads.toString();
        String body = body(open, gate.close(), gid.toString(), sums);
        String placeholder = "__CLASS__";
        String src = source(placeholder, body);
        className = "Agg" + hash(src);
        source = src.replace(placeholder, className);
    }

    private CpuKernel cpu;

    /** The kernel compiled for the host, on first use; its parameters are the columns, the partials, the parameters. */
    public synchronized CpuKernel cpu() {
        if (cpu == null) {
            cpu = new CpuKernel(className, source, "partial", VectorCodegen.prefilter(spec.inputs(), spec.predicate()));
        }
        return cpu;
    }

    /** Generates the kernel for {@code spec}, for a device with {@link #DEFAULT_LOCAL_MEMORY} of local memory. */
    public static AggregateKernel generate(Spec spec) {
        return generate(spec, DEFAULT_LOCAL_MEMORY);
    }

    /**
     * Generates the kernel for {@code spec}, for a device whose work-groups may use {@code localMemory} bytes of
     * local memory; javac compiles it on first {@link #addTo}.
     */
    public static AggregateKernel generate(Spec spec, long localMemory) {
        return new AggregateKernel(spec, localMemory);
    }

    private String body(String open, String close, String gid, List<Codegen.Code> sums) {
        String rowsP = "p.get(" + Params.ROWS + ")";
        String threadsP = "p.get(" + Params.THREADS + ")";
        StringBuilder b = new StringBuilder();
        switch (variant) {
            case REGISTERS -> {
                b.append("        int t = ctx.globalIdx;\n");
                b.append("        int threads = ").append(threadsP).append(";\n");
                b.append("        if (t < threads) {\n");
                b.append("            int rows = ").append(rowsP).append(";\n");
                for (int s = 0; s < slots; s++) {
                    b.append("            long a").append(s).append(" = 0L;\n");
                }
                b.append("            for (int row = t; row < rows; row += threads) {\n");
                b.append(loadsAt("                "));
                b.append(open);
                if (groups > 1) {
                    b.append("                    int g = ").append(gid).append(";\n");
                }
                for (int grp = 0; grp < groups; grp++) {
                    String ind = "                    ";
                    if (groups > 1) {
                        b.append(ind).append(grp == 0 ? "" : "} else ").append(grp == groups - 1 ? "{\n" : "if (g == " + grp + ") {\n");
                        ind += "    ";
                    }
                    int o = grp * width;
                    b.append(ind).append("a").append(o).append(" += 1L;\n");
                    for (int s = 1; s < sumWidth; s++) {
                        b.append(ind).append("a").append(o + s).append(" += ").append(sums.get(s - 1).asLong()).append(";\n");
                    }
                    for (int s = sumWidth; s < width; s++) {
                        Extreme x = extremes.get(s - sumWidth);
                        String a = "a" + (o + s);
                        b.append(ind).append(x.guarded(a + " = Math.max(" + a + ", " + x.value + ");")).append("\n");
                    }
                }
                if (groups > 1) {
                    b.append("                    }\n");
                }
                b.append(close).append("            }\n");
                for (int s = 0; s < slots; s++) {
                    b.append("            lp.set(").append(s == 0 ? "" : s + " * threads + ").append("t, a").append(s).append(");\n");
                }
                b.append("        }\n");
            }
            case SHARED -> {
                int l = local;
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
                b.append(open);
                b.append("                    int b = ").append(gid.isEmpty() ? "0" : gid).append(" * ").append(width * l).append(" + lid;\n");
                b.append("                    acc[b] += 1L;\n");
                for (int s = 1; s < sumWidth; s++) {
                    b.append("                    acc[b + ").append(s * l).append("] += ").append(sums.get(s - 1).src()).append(";\n");
                }
                for (int s = sumWidth; s < width; s++) {
                    Extreme x = extremes.get(s - sumWidth);
                    String a = "acc[b + " + s * l + "]";
                    b.append("                    ").append(x.guarded(a + " = Math.max(" + a + ", " + x.value + ");")).append("\n");
                }
                b.append(close).append("            }\n");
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
                b.append(open);
                b.append("                    int b = ").append(gid.isEmpty() ? "0" : gid).append(" * ").append(width).append(" * threads + t;\n");
                b.append("                    lp.set(b, lp.get(b) + 1L);\n");
                for (int s = 1; s < sumWidth; s++) {
                    String i = "b + " + s + " * threads";
                    b.append("                    lp.set(").append(i).append(", lp.get(").append(i).append(") + ").append(sums.get(s - 1).src()).append(");\n");
                }
                for (int s = sumWidth; s < width; s++) {
                    Extreme x = extremes.get(s - sumWidth);
                    String i = "b + " + s + " * threads";
                    b.append("                    ").append(x.guarded("lp.set(" + i + ", Math.max(lp.get(" + i + "), " + x.value + "));")).append("\n");
                }
                b.append(close).append("            }\n");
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
            int i = g % keyCard[k];
            v[k] = keyDomain[k] != null ? keyDomain[k][i] : keyLo[k] + i;
            g /= keyCard[k];
        }
        return v;
    }

    /** The values a top-level {@code IN} or {@code =} conjunct of {@code predicate} restricts key {@code c} to, or null. */
    private static long[] domain(Codegen cg, Column c, Expr predicate) {
        List<Expr> conj = new ArrayList<>();
        flatten(predicate, conj);
        for (Expr e : conj) {
            List<Expr> lits = null;
            if (e instanceof Expr.In in && in.value() instanceof Expr.Col col && col.name().equals(c.name())) {
                lits = in.list();
            } else if (e instanceof Expr.Cmp cmp && cmp.op().equals("==") && cmp.left() instanceof Expr.Col col && col.name().equals(c.name())) {
                lits = List.of(cmp.right());
            }
            if (lits == null) {
                continue;
            }
            java.util.TreeSet<Long> vals = new java.util.TreeSet<>();
            for (Expr l : lits) {
                Codegen.Code code = cg.gen(l);
                long v;
                if (code.kind() == Codegen.Kind.TEXT && c.dictionary() != null) {
                    v = c.dictionary().codeOf(code.text());
                    if (v < 0) {
                        continue;
                    }
                } else if (code.kind() == Codegen.Kind.NUM && c.type().scale() == code.scale() && code.lo().equals(code.hi())) {
                    v = code.lo().longValueExact();
                } else {
                    return null;
                }
                vals.add(v);
            }
            if (vals.isEmpty()) {
                return new long[] { -1 };
            }
            return vals.stream().mapToLong(Long::longValue).toArray();
        }
        return null;
    }

    private static void flatten(Expr e, List<Expr> out) {
        if (e == null) {
            return;
        }
        if (e instanceof Expr.And a) {
            flatten(a.left(), out);
            flatten(a.right(), out);
        } else {
            out.add(e);
        }
    }
}
