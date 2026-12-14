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

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.WireType;

/**
 * Writes a kernel's row tests with the Vector API, for the host. The tests are the conjuncts of a kernel's
 * predicate that read only the current row (the first test of every kernel's {@link Inputs.Gate}). On the
 * host, a kernel evaluates them for a block of rows at once and runs its scalar body only for the rows that
 * pass (see {@link CpuKernel}): the body still tests every condition, so a conjunct this class cannot write is
 * simply left out of the vector test.
 *
 * <p>A block is as many rows as a preferred-size byte vector has lanes (16 with 128-bit vectors, 64 at most).
 * Byte and short columns load once per block; the tests run in int lanes, or in long lanes when a value or an
 * intermediate needs 64 bits, over parts of the block, converting each column's values to the lane width as
 * the scalar code widens them. Semantics are {@link Codegen}'s, whose typing this class reuses: values are
 * rescaled the same way, and a NULL makes a test UNKNOWN, which fails it.
 */
final class VectorCodegen {
    /** True when the Vector API is available and not turned off with {@code -Djitsql.cpuVector=false}. */
    static final boolean ENABLED = ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent()
            && !"false".equalsIgnoreCase(System.getProperty("jitsql.cpuVector"));

    /**
     * The prefilter is used only where the column statistics estimate that at most this share of the rows pass
     * it: where most rows pass, walking the passing rows costs more than the tests it saves.
     */
    static final double MAX_PASSING = 0.5;

    /** At most this many dictionary codes match a {@code LIKE} written as vector tests. */
    private static final int MAX_LIKE_CODES = 32;

    /**
     * A vector row test: {@code method} is a static method {@code pre$(int row, MemorySegment...)} returning a
     * bit per row of the block starting at {@code row}, set where the row passes; it takes the memory segments
     * of {@code columns} (kernel parameters {@code c<i>}), in that order.
     */
    record Prefilter(String method, List<Integer> columns) {
        /** The call for the block at {@code row}, with the kernel's segment locals {@code c<i>$}. */
        String call(String row) {
            StringBuilder b = new StringBuilder("pre$(").append(row);
            for (int i : columns) {
                b.append(", c").append(i).append('$');
            }
            return b.append(')').toString();
        }
    }

    /** Static fields the prefilter method uses, declared once in the kernel class. */
    static final String FIELDS = """
                private static final VectorSpecies<Byte> BS$ = ByteVector.SPECIES_PREFERRED;
                private static final VectorSpecies<Short> SS$ = ShortVector.SPECIES_PREFERRED;
                private static final VectorSpecies<Integer> IS$ = IntVector.SPECIES_PREFERRED;
                private static final VectorSpecies<Long> LS$ = LongVector.SPECIES_PREFERRED;
                private static final java.nio.ByteOrder LE$ = java.nio.ByteOrder.LITTLE_ENDIAN;
                static final int R$ = BS$.length();
                private static final int SL$ = SS$.length();
                private static final int IL$ = IS$.length();
                private static final int LL$ = LS$.length();
            """;

    /** Imports for a kernel class with a prefilter. */
    static final String IMPORTS = "import jdk.incubator.vector.*;\n";

    private VectorCodegen() {
    }

    /** The vector test of {@code predicate}'s row-local conjuncts over {@code inputs}, or null if there is none to write. */
    static Prefilter prefilter(Inputs inputs, Expr predicate) {
        return prefilter(inputs, predicate, MAX_PASSING);
    }

    /** As {@link #prefilter(Inputs, Expr)}, used where at most {@code maxPassing} of the rows are estimated to pass. */
    static Prefilter prefilter(Inputs inputs, Expr predicate, double maxPassing) {
        if (!ENABLED || predicate == null) {
            return null;
        }
        List<Expr> conj = new ArrayList<>();
        flatten(predicate, conj);
        List<Expr> local = new ArrayList<>();
        for (Expr e : conj) {
            List<String> cols = Expr.columns(e).stream().toList();
            if (!cols.isEmpty() && cols.stream().allMatch(inputs::local)) {
                local.add(e);
            }
        }
        // Int lanes unless some conjunct needs 64 bits; a conjunct the vector code cannot write is left to the body.
        boolean wide = false;
        List<Expr> written = new ArrayList<>();
        for (Expr e : local) {
            try {
                new Gen(inputs, false).cond(e);
                written.add(e);
            } catch (NeedLong x) {
                written.add(e);
                wide = true;
            } catch (UnsupportedOperationException | IllegalArgumentException | ArithmeticException x) {
                // The scalar body tests it.
            }
        }
        if (written.isEmpty()) {
            return null;
        }
        Codegen cg = inputs.codegen();
        double pass = 1;
        for (Expr e : written) {
            pass *= passing(cg, e);
        }
        if (pass > maxPassing) {
            return null;
        }
        Gen g = new Gen(inputs, wide);
        List<String> tests = new ArrayList<>();
        for (Expr e : written) {
            tests.add(g.cond(e).t());
        }
        return g.method(tests);
    }

    /**
     * The share of rows estimated to pass {@code e}, from its columns' value ranges and dictionaries, taking
     * values as spread evenly: a comparison with a constant passes the part of the range on its side.
     */
    static double passing(Codegen cg, Expr e) {
        try {
            return Math.max(0, Math.min(1, switch (e) {
                case Expr.And a -> passing(cg, a.left()) * passing(cg, a.right());
                case Expr.Or o -> passing(cg, o.left()) + passing(cg, o.right());
                case Expr.Not n -> 1 - passing(cg, n.child());
                case Expr.In i -> i.list().stream().mapToDouble(x -> passing(cg, new Expr.Cmp("==", i.value(), x))).sum();
                case Expr.Like l -> {
                    Codegen.Code v = cg.gen(l.value());
                    int n = 0;
                    for (int k = 0; k < v.dict().size(); k++) {
                        n += Expr.matches(v.dict().value(k), l.pattern()) ? 1 : 0;
                    }
                    yield (double) n / Math.max(1, v.dict().size());
                }
                case Expr.Cmp c -> compared(cg, c);
                default -> 0.5;
            }));
        } catch (RuntimeException x) {
            return 0.5;
        }
    }

    private static double compared(Codegen cg, Expr.Cmp c) {
        Codegen.Code a = cg.gen(c.left());
        Codegen.Code b = cg.gen(c.right());
        String op = c.op();
        if (a.lo().equals(a.hi()) && !b.lo().equals(b.hi())) {
            Codegen.Code t = a;
            a = b;
            b = t;
            op = switch (op) {
                case "<" -> ">";
                case "<=" -> ">=";
                case ">" -> "<";
                case ">=" -> "<=";
                default -> op;
            };
        }
        if (a.kind() == Codegen.Kind.CODE) {
            double one = 1.0 / Math.max(1, a.dict() == null ? 2 : a.dict().size());
            return op.equals("==") ? one : op.equals("!=") ? 1 - one : 0.5;
        }
        if (b.kind() == Codegen.Kind.TEXT || !b.lo().equals(b.hi())) {
            return 0.5;
        }
        int s = Math.max(a.scale(), b.scale());
        a = Codegen.rescale(a, s);
        b = Codegen.rescale(b, s);
        double lo = a.lo().doubleValue();
        double n = a.hi().doubleValue() - lo + 1;
        double k = b.lo().doubleValue();
        return switch (op) {
            case "==" -> 1 / n;
            case "!=" -> 1 - 1 / n;
            case "<" -> (k - lo) / n;
            case "<=" -> (k - lo + 1) / n;
            case ">" -> 1 - (k - lo + 1) / n;
            default -> 1 - (k - lo) / n;
        };
    }

    private static void flatten(Expr e, List<Expr> out) {
        if (e instanceof Expr.And a) {
            flatten(a.left(), out);
            flatten(a.right(), out);
        } else {
            out.add(e);
        }
    }

    /** Thrown in int-lane mode where a value needs 64 bits. */
    private static final class NeedLong extends RuntimeException {
        NeedLong() {
            super(null, null, false, false);
        }
    }

    /** A vector value: {@code src} (null for a constant, {@code k}), typed by {@code code}; {@code nul} is its NULL mask or null. */
    private record V(String src, BigInteger k, Codegen.Code code, String nul) {
    }

    /** A condition: masks of the lanes where it is TRUE and where it is FALSE (neither: UNKNOWN). */
    private record C(String t, String f) {
    }

    private static final class Gen {
        private final Inputs inputs;
        private final Codegen cg;
        private final boolean wide;
        private final TreeSet<Integer> used = new TreeSet<>();
        private final String vec;
        private final String sp;

        Gen(Inputs inputs, boolean wide) {
            this.inputs = inputs;
            this.cg = inputs.codegen();
            this.wide = wide;
            this.vec = wide ? "LongVector" : "IntVector";
            this.sp = wide ? "LS$" : "IS$";
        }

        private String all() {
            return sp + ".maskAll(true)";
        }

        private String none() {
            return sp + ".maskAll(false)";
        }

        private String lit(BigInteger k) {
            if (!wide && !Codegen.fitsInt(k, k)) {
                throw new NeedLong();
            }
            long v = k.longValueExact();
            String s = wide ? v + "L" : String.valueOf(v);
            return v < 0 ? "(" + s + ")" : s;
        }

        private String vec(V v) {
            return v.src() != null ? v.src() : vec + ".broadcast(" + sp + ", " + lit(v.k()) + ")";
        }

        private void narrow(Codegen.Code c) {
            if (!wide && c.wide()) {
                throw new NeedLong();
            }
        }

        V val(Expr e) {
            Codegen.Code code = cg.gen(e);
            return switch (e) {
                case Expr.Col c -> {
                    int i = inputs.indexOf(c.name());
                    Column col = inputs.columns().get(i);
                    if (!wide && col.wire() == WireType.I64) {
                        throw new NeedLong();
                    }
                    used.add(i);
                    String x = "x" + i;
                    String nul = col.nullable() ? "(" + x + ".compare(VectorOperators.EQ, " + lit(BigInteger.valueOf(col.nullValue())) + "))" : null;
                    yield new V(x, null, code, nul);
                }
                case Expr.Num n -> new V(null, code.lo(), code, null);
                case Expr.DateLit d -> new V(null, code.lo(), code, null);
                case Expr.Str s -> new V(null, null, code, null);
                case Expr.Arith a -> {
                    narrow(code);
                    V x = val(a.left());
                    V y = val(a.right());
                    if (a.op() == '*') {
                        yield arith('*', x, y, code);
                    }
                    if (code.kind() == Codegen.Kind.DATE) {
                        yield arith(a.op(), x, y, code);
                    }
                    int s = Math.max(x.code().scale(), y.code().scale());
                    yield arith(a.op(), rescale(x, s), rescale(y, s), code);
                }
                case Expr.Neg n -> {
                    narrow(code);
                    V x = val(n.child());
                    yield x.src() == null ? new V(null, x.k().negate(), code, null) : new V("(" + x.src() + ".neg())", null, code, x.nul());
                }
                case Expr.Year y -> {
                    V d = val(y.date());
                    if (d.src() == null) {
                        throw new UnsupportedOperationException("year of a constant");
                    }
                    long lo = d.code().lo().longValueExact();
                    long hi = d.code().hi().longValueExact();
                    int first = java.time.LocalDate.ofEpochDay(lo).getYear();
                    int last = java.time.LocalDate.ofEpochDay(hi).getYear();
                    if (last - first > 64) {
                        throw new UnsupportedOperationException("year() over " + (last - first) + " years");
                    }
                    String r = vec + ".broadcast(" + sp + ", " + first + ")";
                    for (int yr = first + 1; yr <= last; yr++) {
                        long start = java.time.LocalDate.of(yr, 1, 1).toEpochDay();
                        r = r + ".blend(" + yr + ", " + d.src() + ".compare(VectorOperators.GE, " + lit(BigInteger.valueOf(start)) + "))";
                    }
                    yield new V("(" + r + ")", null, code, d.nul());
                }
                case Expr.Coalesce c -> {
                    V a = val(c.value());
                    if (a.nul() == null) {
                        yield a;
                    }
                    V b = val(c.otherwise());
                    if (a.code().kind() == Codegen.Kind.NUM) {
                        int s = Math.max(a.code().scale(), b.code().scale());
                        a = rescale(a, s);
                        b = rescale(b, s);
                    }
                    narrow(code);
                    String nul = b.nul() == null ? null : "(" + a.nul() + ".and(" + b.nul() + "))";
                    yield new V("(" + vec(a) + ".blend(" + vec(b) + ", " + a.nul() + "))", null, code, nul);
                }
                case Expr.Case k -> {
                    C cond = cond(k.cond());
                    V a = val(k.then());
                    V b = val(k.otherwise());
                    if (a.nul() != null || b.nul() != null) {
                        throw new UnsupportedOperationException("CASE with NULL branches");
                    }
                    int s = Math.max(a.code().scale(), b.code().scale());
                    a = rescale(a, s);
                    b = rescale(b, s);
                    narrow(code);
                    yield new V("(" + vec(b) + ".blend(" + vec(a) + ", " + cond.t() + "))", null, code, null);
                }
                default -> throw new UnsupportedOperationException("not written as a vector: " + e);
            };
        }

        private V rescale(V v, int scale) {
            if (v.code().scale() == scale) {
                return v;
            }
            Codegen.Code c = Codegen.rescale(v.code(), scale);
            narrow(c);
            BigInteger f = BigInteger.TEN.pow(scale - v.code().scale());
            if (v.src() == null) {
                return new V(null, v.k().multiply(f), c, null);
            }
            return new V("(" + v.src() + ".mul(" + lit(f) + "))", null, c, v.nul());
        }

        private V arith(char op, V x, V y, Codegen.Code code) {
            String nul = either(x.nul(), y.nul());
            if (x.src() == null && y.src() == null) {
                BigInteger k = switch (op) {
                    case '+' -> x.k().add(y.k());
                    case '-' -> x.k().subtract(y.k());
                    default -> x.k().multiply(y.k());
                };
                return new V(null, k, code, null);
            }
            String m = switch (op) {
                case '+' -> "add";
                case '-' -> "sub";
                case '*' -> "mul";
                default -> throw new UnsupportedOperationException("operator " + op);
            };
            if (y.src() == null) {
                return new V("(" + x.src() + "." + m + "(" + lit(y.k()) + "))", null, code, nul);
            }
            if (x.src() == null) {
                String s = op == '-' ? "(" + y.src() + ".neg().add(" + lit(x.k()) + "))" : "(" + y.src() + "." + m + "(" + lit(x.k()) + "))";
                return new V(s, null, code, nul);
            }
            return new V("(" + x.src() + "." + m + "(" + y.src() + "))", null, code, nul);
        }

        private static String either(String a, String b) {
            if (a == null) {
                return b;
            }
            return b == null ? a : "(" + a + ".or(" + b + "))";
        }

        C cond(Expr e) {
            return switch (e) {
                case Expr.Cmp c -> compare(c.op(), val(c.left()), val(c.right()));
                case Expr.And a -> {
                    C x = cond(a.left());
                    C y = cond(a.right());
                    yield new C("(" + x.t() + ".and(" + y.t() + "))", "(" + x.f() + ".or(" + y.f() + "))");
                }
                case Expr.Or o -> {
                    C x = cond(o.left());
                    C y = cond(o.right());
                    yield new C("(" + x.t() + ".or(" + y.t() + "))", "(" + x.f() + ".and(" + y.f() + "))");
                }
                case Expr.Not n -> {
                    C x = cond(n.child());
                    yield new C(x.f(), x.t());
                }
                case Expr.IsNull n -> {
                    V v = val(n.value());
                    String t = v.nul() == null ? none() : v.nul();
                    yield new C(t, "(" + t + ".not())");
                }
                case Expr.In i -> {
                    V v = val(i.value());
                    V bare = new V(v.src(), v.k(), v.code(), null);
                    List<String> terms = new ArrayList<>();
                    for (Expr x : i.list()) {
                        Codegen.Code c = cg.gen(x);
                        if (v.code().kind() == Codegen.Kind.CODE && c.kind() == Codegen.Kind.TEXT && v.code().dict().codeOf(c.text()) < 0) {
                            continue;
                        }
                        terms.add(compare("==", bare, val(x)).t());
                    }
                    yield known(terms.isEmpty() ? none() : "(" + String.join(".or", wrap(terms)) + ")", v.nul());
                }
                case Expr.Like l -> {
                    V v = val(l.value());
                    if (v.code().kind() != Codegen.Kind.CODE || v.src() == null) {
                        throw new UnsupportedOperationException("LIKE on " + v.code().kind());
                    }
                    List<String> terms = new ArrayList<>();
                    for (int k = 0; k < v.code().dict().size(); k++) {
                        if (Expr.matches(v.code().dict().value(k), l.pattern())) {
                            terms.add(v.src() + ".compare(VectorOperators.EQ, " + lit(BigInteger.valueOf(k)) + ")");
                        }
                    }
                    if (terms.size() > MAX_LIKE_CODES) {
                        throw new UnsupportedOperationException(terms.size() + " codes match a LIKE");
                    }
                    yield known(terms.isEmpty() ? none() : "(" + String.join(".or", wrap(terms)) + ")", v.nul());
                }
                default -> throw new UnsupportedOperationException("not written as a vector condition: " + e);
            };
        }

        /** {@code a.or(b).or(c)} pieces: the first term, then each other in parentheses. */
        private static List<String> wrap(List<String> terms) {
            List<String> out = new ArrayList<>();
            for (int i = 0; i < terms.size(); i++) {
                out.add(i == 0 ? terms.get(i) : "(" + terms.get(i) + ")");
            }
            return out;
        }

        private C known(String test, String nul) {
            if (nul == null) {
                return new C(test, "(" + test + ".not())");
            }
            return new C("(" + test + ".andNot(" + nul + "))", "(" + test + ".not().andNot(" + nul + "))");
        }

        private static String op(String op) {
            return "VectorOperators." + switch (op) {
                case "==" -> "EQ";
                case "!=" -> "NE";
                case "<" -> "LT";
                case "<=" -> "LE";
                case ">" -> "GT";
                case ">=" -> "GE";
                default -> throw new UnsupportedOperationException("comparison " + op);
            };
        }

        private static String flip(String op) {
            return switch (op) {
                case "<" -> ">";
                case "<=" -> ">=";
                case ">" -> "<";
                case ">=" -> "<=";
                default -> op;
            };
        }

        private static boolean holds(String op, int c) {
            return switch (op) {
                case "==" -> c == 0;
                case "!=" -> c != 0;
                case "<" -> c < 0;
                case "<=" -> c <= 0;
                case ">" -> c > 0;
                default -> c >= 0;
            };
        }

        private C compare(String op, V a, V b) {
            Codegen.Kind ka = a.code().kind();
            Codegen.Kind kb = b.code().kind();
            if (ka == Codegen.Kind.TEXT && kb == Codegen.Kind.CODE) {
                return compare(flip(op), b, a);
            }
            String nul = either(a.nul(), b.nul());
            if (ka == Codegen.Kind.CODE) {
                if (kb == Codegen.Kind.TEXT) {
                    if (!op.equals("==") && !op.equals("!=")) {
                        int[] bound = Codegen.stringBound(op, a.code().dict(), b.code().text());
                        return known(a.src() + ".compare(" + op(bound[0] == 0 ? "<" : ">=") + ", " + lit(BigInteger.valueOf(bound[1])) + ")", nul);
                    }
                    return known(a.src() + ".compare(" + op(op) + ", " + lit(BigInteger.valueOf(a.code().dict().codeOf(b.code().text()))) + ")", nul);
                }
                if (kb == Codegen.Kind.CODE && a.code().dict() == b.code().dict()) {
                    return known(a.src() + ".compare(" + op(op) + ", " + b.src() + ")", nul);
                }
                throw new UnsupportedOperationException("string comparison of " + ka + " and " + kb);
            }
            if (!((ka == Codegen.Kind.DATE && kb == Codegen.Kind.DATE) || (ka == Codegen.Kind.NUM && kb == Codegen.Kind.NUM))) {
                throw new IllegalArgumentException("cannot compare " + ka + " with " + kb);
            }
            int s = Math.max(a.code().scale(), b.code().scale());
            V x = rescale(a, s);
            V y = rescale(b, s);
            if (x.src() == null && y.src() == null) {
                return known(holds(op, x.k().compareTo(y.k())) ? all() : none(), null);
            }
            if (y.src() == null) {
                return known(x.src() + ".compare(" + op(op) + ", " + lit(y.k()) + ")", nul);
            }
            if (x.src() == null) {
                return known(y.src() + ".compare(" + op(flip(op)) + ", " + lit(x.k()) + ")", nul);
            }
            return known(x.src() + ".compare(" + op(op) + ", " + y.src() + ")", nul);
        }

        /** The prefilter method: loads per block, then per part of the block the column values and the tests' mask bits. */
        Prefilter method(List<String> tests) {
            int parts = wide ? 8 : 4;
            String lanes = wide ? "LL$" : "IL$";
            StringBuilder b = new StringBuilder("    private static long pre$(int row");
            for (int i : used) {
                b.append(", java.lang.foreign.MemorySegment c").append(i).append('$');
            }
            b.append(") {\n");
            for (int i : used) {
                WireType w = inputs.columns().get(i).wire();
                String c = "c" + i + "$";
                switch (w) {
                    case I8 -> b.append("        ByteVector b").append(i).append(" = ByteVector.fromMemorySegment(BS$, ").append(c).append(", (long) row, LE$);\n");
                    case I16 -> {
                        for (int h = 0; h < 2; h++) {
                            b.append("        ShortVector s").append(i).append('_').append(h).append(" = ShortVector.fromMemorySegment(SS$, ").append(c)
                                    .append(", (long) (row + ").append(h).append(" * SL$) * 2, LE$);\n");
                        }
                    }
                    case I32 -> {
                        if (wide) {
                            for (int h = 0; h < 4; h++) {
                                b.append("        IntVector i").append(i).append('_').append(h).append(" = IntVector.fromMemorySegment(IS$, ").append(c)
                                        .append(", (long) (row + ").append(h).append(" * IL$) * 4, LE$);\n");
                            }
                        }
                    }
                    case I64 -> {
                    }
                }
            }
            String mask = "VectorMask<" + (wide ? "Long" : "Integer") + ">";
            // One loop over the block's parts keeps the method small, so that C2 compiles it soon.
            b.append("        long bits = 0L;\n");
            b.append("        for (int p = 0; p < ").append(parts).append("; p++) {\n");
            for (int i : used) {
                WireType w = inputs.columns().get(i).wire();
                String c = "c" + i + "$";
                String load = switch (w) {
                    case I8 -> "(" + vec + ") b" + i + ".convert(VectorOperators." + (wide ? "B2L" : "B2I") + ", p)";
                    case I16 -> wide ? "(LongVector) (p < 4 ? s" + i + "_0 : s" + i + "_1).convert(VectorOperators.S2L, p & 3)"
                            : "(IntVector) (p < 2 ? s" + i + "_0 : s" + i + "_1).convert(VectorOperators.S2I, p & 1)";
                    case I32 -> wide ? "(LongVector) (p < 4 ? (p < 2 ? i" + i + "_0 : i" + i + "_1) : (p < 6 ? i" + i + "_2 : i" + i + "_3)).convert(VectorOperators.I2L, p & 1)"
                            : "IntVector.fromMemorySegment(IS$, " + c + ", (long) (row + p * IL$) * 4, LE$)";
                    case I64 -> "LongVector.fromMemorySegment(LS$, " + c + ", (long) (row + p * LL$) * 8, LE$)";
                };
                b.append("            ").append(vec).append(" x").append(i).append(" = ").append(load).append(";\n");
            }
            b.append("            ").append(mask).append(" m = ").append(String.join(".and", wrap(tests))).append(";\n");
            b.append("            bits |= m.toLong() << (p * ").append(lanes).append(");\n");
            b.append("        }\n");
            b.append("        return bits;\n    }\n");
            return new Prefilter(b.toString(), List.copyOf(used));
        }
    }
}
