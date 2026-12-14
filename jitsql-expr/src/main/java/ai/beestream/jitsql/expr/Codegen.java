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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.Dictionary;
import ai.beestream.jitsql.columnar.SqlType;

/**
 * Types an expression against device columns and writes it as Java kernel source.
 *
 * <p>Numbers are exact 64-bit integers with a decimal scale: adding or comparing two values first rescales
 * the one with fewer digits, and a product's scale is the sum of its operands' scales. Every node carries
 * the range its values can take, computed from the columns' ranges; an expression that could leave the
 * 64-bit range is refused, so a kernel never overflows silently. Dates compare as days. A string column
 * compares to string literals through its dictionary codes.
 *
 * <p>SQL NULL: a nullable column stores NULL as a value above its range (see {@link Column}), and a code's
 * {@code nul} is the test that its value is NULL (null when it never is). Arithmetic on a NULL is NULL. A
 * condition has three values: its {@code src} is true only when it is TRUE, and its {@code nul} when it is
 * UNKNOWN, so a filter keeps a row only when its condition is TRUE, and {@code NOT} of UNKNOWN stays UNKNOWN.
 *
 * <p>Column {@code i} of the list passed in is the kernel parameter {@code c<i>}; its values are read as
 * {@code c<i>.get(<index i>)}: {@code row} for the scanned table's own columns, a key-indexed position for
 * columns a join brings in.
 */
public final class Codegen {
    public enum Kind {
        /** An exact number with a scale. */
        NUM,
        /** Days since 1970-01-01. */
        DATE,
        BOOL,
        /** A dictionary code of a string column. */
        CODE,
        /** A string literal, used against a {@link #CODE}. */
        TEXT
    }

    /**
     * Generated source of one expression, its kind, scale, value range and, for strings, dictionary or text.
     * A number's source is a Java {@code int} expression when its range and every intermediate fit 32 bits
     * ({@code wide} false), else a {@code long} one: GPUs compare and add 32-bit integers in one instruction.
     */
    public record Code(String src, Kind kind, int scale, BigInteger lo, BigInteger hi, Dictionary dict, String text, boolean wide, String nul) {
        Code(String src, Kind kind, int scale, BigInteger lo, BigInteger hi, Dictionary dict, String text, boolean wide) {
            this(src, kind, scale, lo, hi, dict, text, wide, null);
        }

        Code withNul(String n) {
            return new Code(src, kind, scale, lo, hi, dict, text, wide, n);
        }

        /** For a condition: the test that it is FALSE. */
        String falseSrc() {
            return nul == null ? "(!" + src + ")" : "(!" + src + " && !" + nul + ")";
        }

        BigInteger maxAbs() {
            return lo.abs().max(hi.abs());
        }

        /** The source as a {@code long} expression. */
        String asLong() {
            return wide ? src : "((long) " + src + ")";
        }

        Code withSrc(String s) {
            return new Code(s, kind, scale, lo, hi, dict, text, wide, nul);
        }
    }

    static final BigInteger INT_MAX = BigInteger.valueOf(Integer.MAX_VALUE);
    static final BigInteger INT_MIN = BigInteger.valueOf(Integer.MIN_VALUE);

    static boolean fitsInt(BigInteger lo, BigInteger hi) {
        return lo.compareTo(INT_MIN) >= 0 && hi.compareTo(INT_MAX) <= 0;
    }

    /** A number whose source is {@code intSrc} if it and its operands fit 32 bits, else {@code longSrc}. */
    private static Code numeric(Kind kind, int scale, BigInteger lo, BigInteger hi, boolean operandsNarrow, String intSrc, String longSrc) {
        boolean narrow = operandsNarrow && fitsInt(lo, hi);
        return checked(new Code(narrow ? intSrc : longSrc, kind, scale, lo, hi, null, null, !narrow));
    }

    static final BigInteger LONG_MAX = BigInteger.valueOf(Long.MAX_VALUE);
    static final BigInteger LONG_MIN = BigInteger.valueOf(Long.MIN_VALUE);

    private final Map<String, Column> columns = new HashMap<>();
    private final Map<String, String> reads = new HashMap<>();

    public Codegen(List<Column> cols) {
        this(cols, null);
    }

    /** Column {@code i}'s value is the source {@code reads.get(i)}. */
    public static Codegen withReads(List<Column> cols, List<String> reads) {
        Codegen cg = new Codegen(List.of());
        for (int i = 0; i < cols.size(); i++) {
            Column c = cols.get(i);
            if (cg.columns.put(c.name(), c) != null) {
                throw new IllegalArgumentException("column " + c.name() + " appears twice");
            }
            cg.reads.put(c.name(), reads.get(i));
        }
        return cg;
    }

    /** Column {@code i} is read at index expression {@code index.get(i)} ({@code row} where {@code index} is null). */
    public Codegen(List<Column> cols, List<String> index) {
        for (int i = 0; i < cols.size(); i++) {
            Column c = cols.get(i);
            if (columns.put(c.name(), c) != null) {
                throw new IllegalArgumentException("column " + c.name() + " appears twice");
            }
            reads.put(c.name(), "c" + i + ".get(" + (index == null ? "row" : index.get(i)) + ")");
        }
    }

    /** The Java source of {@code e}, which must be a condition. */
    public Code condition(Expr e) {
        Code c = gen(e);
        if (c.kind() != Kind.BOOL) {
            throw new IllegalArgumentException("not a condition: " + e);
        }
        return c;
    }

    /** The Java source of {@code e}, which must be a number that is never NULL (for a sum); its value is a {@code long}. */
    public Code number(Expr e) {
        Code c = gen(e);
        if (c.kind() != Kind.NUM) {
            throw new IllegalArgumentException("not a number: " + e + " is " + c.kind());
        }
        if (c.nul() != null) {
            throw new IllegalArgumentException("may be NULL where a value is needed (wrap it in coalesce): " + e);
        }
        return c;
    }

    /** {@code a || b} of two tests that may be absent (null: never true). */
    static String either(String a, String b) {
        if (a == null) {
            return b;
        }
        return b == null ? a : "(" + a + " || " + b + ")";
    }

    public Code gen(Expr e) {
        return switch (e) {
            case Expr.Col c -> column(c.name());
            case Expr.Num n -> number(n.value());
            case Expr.DateLit d -> {
                BigInteger v = BigInteger.valueOf(d.value().toEpochDay());
                yield new Code(String.valueOf(v.longValue()), Kind.DATE, 0, v, v, null, null, false);
            }
            case Expr.Str s -> new Code(null, Kind.TEXT, 0, BigInteger.ZERO, BigInteger.ZERO, null, s.value(), false);
            case Expr.Arith a when (a.op() == '+' || a.op() == '-') && gen(a.left()).kind() == Kind.DATE -> {
                // A date plus or minus whole days is a date.
                Code d = gen(a.left());
                Code n = num(a.right());
                if (n.scale() != 0) {
                    throw new IllegalArgumentException("days added to a date must be whole: " + e);
                }
                Code days = new Code(d.src(), Kind.NUM, 0, d.lo(), d.hi(), null, null, d.wide(), d.nul());
                Code r = arith(a.op(), days, n).withNul(either(d.nul(), n.nul()));
                yield new Code(r.src(), Kind.DATE, 0, r.lo(), r.hi(), null, null, r.wide(), r.nul());
            }
            case Expr.Arith a -> {
                Code x = num(a.left());
                Code y = num(a.right());
                yield arith(a.op(), x, y).withNul(either(x.nul(), y.nul()));
            }
            case Expr.Neg n -> {
                Code c = num(n.child());
                yield numeric(Kind.NUM, c.scale(), c.hi().negate(), c.lo().negate(), !c.wide(), "(-" + c.src() + ")", "(-" + c.asLong() + ")").withNul(c.nul());
            }
            case Expr.Cmp c -> compare(c.op(), gen(c.left()), gen(c.right()));
            case Expr.And a -> {
                Code x = condition(a.left());
                Code y = condition(a.right());
                String t = "(" + x.src() + " && " + y.src() + ")";
                if (x.nul() == null && y.nul() == null) {
                    yield bool(t);
                }
                String f = "(" + x.falseSrc() + " || " + y.falseSrc() + ")";
                yield bool(t).withNul("(!" + t + " && !" + f + ")");
            }
            case Expr.Or o -> {
                Code x = condition(o.left());
                Code y = condition(o.right());
                String t = "(" + x.src() + " || " + y.src() + ")";
                if (x.nul() == null && y.nul() == null) {
                    yield bool(t);
                }
                String f = "(" + x.falseSrc() + " && " + y.falseSrc() + ")";
                yield bool(t).withNul("(!" + t + " && !" + f + ")");
            }
            case Expr.Not n -> {
                Code x = condition(n.child());
                yield bool(x.falseSrc()).withNul(x.nul());
            }
            case Expr.IsNull n -> {
                Code x = gen(n.value());
                yield bool(x.nul() == null ? "false" : x.nul());
            }
            case Expr.Coalesce c -> coalesce(gen(c.value()), gen(c.otherwise()));
            case Expr.Null n -> new Code("0", Kind.NUM, 0, BigInteger.ZERO, BigInteger.ZERO, null, null, false, "true");
            case Expr.Substr s -> throw new UnsupportedOperationException("SUBSTRING on the device (derive it, or apply it to the result): " + e);
            case Expr.Round a -> throw new UnsupportedOperationException("ROUND on the device (apply it to the result): " + e);
            case Expr.Sqrt a -> throw new UnsupportedOperationException("SQRT on the device (apply it to the result): " + e);
            case Expr.Abs a -> throw new UnsupportedOperationException("ABS on the device (apply it to the result): " + e);
            case Expr.Upper u -> throw new UnsupportedOperationException("UPPER on the device (apply it to the result): " + e);
            case Expr.Lower l -> throw new UnsupportedOperationException("LOWER on the device (apply it to the result): " + e);
            case Expr.Concat c -> throw new UnsupportedOperationException("string concatenation on the device (apply it to the result): " + e);
            case Expr.In i -> in(gen(i.value()), i.list());
            case Expr.Like l -> like(gen(l.value()), l.pattern());
            case Expr.Digits d -> throw new UnsupportedOperationException("digits of a string in a kernel; derive them as a column: " + d);
            case Expr.Over o -> throw new UnsupportedOperationException("an aggregate over the result on the device: " + o);
            case Expr.Year y -> {
                Code d = gen(y.date());
                if (d.kind() != Kind.DATE) {
                    throw new IllegalArgumentException("year of a non-date: " + y.date());
                }
                long lo = java.time.LocalDate.ofEpochDay(d.lo().longValueExact()).getYear();
                long hi = java.time.LocalDate.ofEpochDay(d.hi().longValueExact()).getYear();
                yield new Code(yearOf(d.src(), d.lo().longValueExact(), d.hi().longValueExact()), Kind.NUM, 0, BigInteger.valueOf(lo),
                        BigInteger.valueOf(hi), null, null, false, d.nul());
            }
            case Expr.Case k -> {
                // An UNKNOWN condition takes the ELSE branch, as in SQL.
                String cond = cond(k.cond());
                Code a = num(k.then());
                Code b = num(k.otherwise());
                int s = Math.max(a.scale(), b.scale());
                a = rescale(a, s);
                b = rescale(b, s);
                String nul = a.nul() == null && b.nul() == null ? null
                        : "(" + cond + " ? " + (a.nul() == null ? "false" : a.nul()) + " : " + (b.nul() == null ? "false" : b.nul()) + ")";
                yield numeric(Kind.NUM, s, a.lo().min(b.lo()), a.hi().max(b.hi()), !a.wide() && !b.wide(), "(" + cond + " ? " + a.src() + " : " + b.src() + ")",
                        "(" + cond + " ? " + a.asLong() + " : " + b.asLong() + ")").withNul(nul);
            }
        };
    }

    private Code column(String name) {
        Column c = columns.get(name);
        if (c == null) {
            throw new IllegalArgumentException("column " + name + " is not an input of this kernel");
        }
        String read = reads.get(name);
        BigInteger lo = BigInteger.valueOf(c.lo());
        // The range of its values; a NULL is tested apart.
        BigInteger hi = BigInteger.valueOf(c.valueHi()).max(lo);
        boolean wide = c.wire() == ai.beestream.jitsql.columnar.WireType.I64;
        String nul = c.nullable() ? "(" + read + " == " + c.nullValue() + (wide ? "L" : "") + ")" : null;
        return switch (c.type().kind()) {
            case INTEGER, DECIMAL -> new Code(read, Kind.NUM, c.type().scale(), lo, hi, null, null, wide, nul);
            case DATE -> new Code(read, Kind.DATE, 0, lo, hi, null, null, wide, nul);
            case STRING -> new Code(read, Kind.CODE, 0, lo, hi, c.dictionary(), null, false, nul);
        };
    }

    private static Code number(BigDecimal v) {
        BigDecimal x = v.scale() < 0 ? v.setScale(0) : v;
        BigInteger u = x.unscaledValue();
        if (u.compareTo(LONG_MAX) > 0 || u.compareTo(LONG_MIN) < 0) {
            throw new ArithmeticException("literal " + v + " does not fit 64 bits");
        }
        boolean narrow = fitsInt(u, u);
        return new Code(literal(u.longValue(), narrow), Kind.NUM, x.scale(), u, u, null, null, !narrow);
    }

    private static String literal(long v, boolean narrow) {
        String s = narrow ? String.valueOf(v) : v + "L";
        return v < 0 ? "(" + s + ")" : s;
    }

    private Code num(Expr e) {
        Code c = gen(e);
        if (c.kind() != Kind.NUM) {
            throw new IllegalArgumentException("arithmetic on " + c.kind() + ": " + e);
        }
        return c;
    }

    private String cond(Expr e) {
        return condition(e).src();
    }

    private static Code bool(String src) {
        return new Code(src, Kind.BOOL, 0, BigInteger.ZERO, BigInteger.ONE, null, null, false);
    }

    /** A condition from a two-valued test over values that may be NULL ({@code nul}): UNKNOWN where one is. */
    private static Code known(String test, String nul) {
        return nul == null ? bool(test) : bool("(!" + nul + " && " + test + ")").withNul(nul);
    }

    /** {@code COALESCE(a, b)}: {@code a}, or {@code b} where {@code a} is NULL. */
    private static Code coalesce(Code a, Code b) {
        if (a.nul() == null) {
            return a;
        }
        if (a.kind() == Kind.NUM && b.kind() == Kind.NUM) {
            int s = Math.max(a.scale(), b.scale());
            Code x = rescale(a, s);
            Code y = rescale(b, s);
            String nul = y.nul() == null ? null : "(" + a.nul() + " && " + y.nul() + ")";
            return numeric(Kind.NUM, s, x.lo().min(y.lo()), x.hi().max(y.hi()), !x.wide() && !y.wide(), "(" + a.nul() + " ? " + y.src() + " : " + x.src() + ")",
                    "(" + a.nul() + " ? " + y.asLong() + " : " + x.asLong() + ")").withNul(nul);
        }
        if (a.kind() == b.kind() && (a.kind() == Kind.DATE || (a.kind() == Kind.CODE && a.dict() == b.dict()))) {
            boolean wide = a.wide() || b.wide();
            String src = "(" + a.nul() + " ? " + (wide ? b.asLong() : b.src()) + " : " + (wide ? a.asLong() : a.src()) + ")";
            return new Code(src, a.kind(), 0, a.lo().min(b.lo()), a.hi().max(b.hi()), a.dict(), null, wide, b.nul() == null ? null : "(" + a.nul() + " && " + b.nul() + ")");
        }
        throw new UnsupportedOperationException("coalesce of " + a.kind() + " and " + b.kind());
    }

    private static Code checked(Code c) {
        if (c.hi().compareTo(LONG_MAX) > 0 || c.lo().compareTo(LONG_MIN) < 0) {
            throw new ArithmeticException("may overflow 64 bits (range [" + c.lo() + ", " + c.hi() + "]): " + c.src());
        }
        return c;
    }

    /** {@code c} with {@code scale} digits after the point. */
    static Code rescale(Code c, int scale) {
        if (scale == c.scale()) {
            return c;
        }
        BigInteger f = BigInteger.TEN.pow(scale - c.scale());
        BigInteger lo = c.lo().multiply(f);
        BigInteger hi = c.hi().multiply(f);
        return numeric(c.kind(), scale, lo, hi, !c.wide(), "(" + c.src() + " * " + f + ")", "(" + c.asLong() + " * " + f + "L)").withNul(c.nul());
    }

    private static Code arith(char op, Code a, Code b) {
        if (op == '*') {
            List<BigInteger> p = List.of(a.lo().multiply(b.lo()), a.lo().multiply(b.hi()), a.hi().multiply(b.lo()), a.hi().multiply(b.hi()));
            BigInteger lo = p.stream().min(BigInteger::compareTo).orElseThrow();
            BigInteger hi = p.stream().max(BigInteger::compareTo).orElseThrow();
            return numeric(Kind.NUM, a.scale() + b.scale(), lo, hi, !a.wide() && !b.wide(), "(" + a.src() + " * " + b.src() + ")",
                    "(" + a.asLong() + " * " + b.asLong() + ")");
        }
        int s = Math.max(a.scale(), b.scale());
        a = rescale(a, s);
        b = rescale(b, s);
        return switch (op) {
            case '+' -> numeric(Kind.NUM, s, a.lo().add(b.lo()), a.hi().add(b.hi()), !a.wide() && !b.wide(), "(" + a.src() + " + " + b.src() + ")",
                    "(" + a.asLong() + " + " + b.asLong() + ")");
            case '-' -> numeric(Kind.NUM, s, a.lo().subtract(b.hi()), a.hi().subtract(b.lo()), !a.wide() && !b.wide(), "(" + a.src() + " - " + b.src() + ")",
                    "(" + a.asLong() + " - " + b.asLong() + ")");
            case '/' -> throw new UnsupportedOperationException("division on the device; divide in a projection of the result");
            default -> throw new IllegalArgumentException("operator " + op);
        };
    }

    private static Code compare(String op, Code a, Code b) {
        if (a.kind() == Kind.TEXT && b.kind() == Kind.CODE) {
            return compare(flip(op), b, a);
        }
        if (a.kind() == Kind.CODE) {
            if (b.kind() == Kind.TEXT) {
                if (!op.equals("==") && !op.equals("!=")) {
                    // Codes are in string order, so an ordering with a literal is one with a code bound.
                    int[] bound = stringBound(op, a.dict(), b.text());
                    return known("(" + a.src() + (bound[0] == 0 ? " < " : " >= ") + bound[1] + ")", a.nul());
                }
                // A literal missing from the dictionary gets code -1, which no row has.
                return known("(" + a.src() + " " + op + " " + a.dict().codeOf(b.text()) + ")", a.nul());
            }
            if (b.kind() == Kind.CODE && a.dict() == b.dict()) {
                return known("(" + a.src() + " " + op + " " + b.src() + ")", either(a.nul(), b.nul()));
            }
            throw new UnsupportedOperationException("string comparison of " + a.kind() + " and " + b.kind());
        }
        if ((a.kind() == Kind.DATE && b.kind() == Kind.DATE) || (a.kind() == Kind.NUM && b.kind() == Kind.NUM)) {
            int s = Math.max(a.scale(), b.scale());
            Code x = rescale(a, s);
            Code y = rescale(b, s);
            boolean narrow = !x.wide() && !y.wide();
            return known("(" + (narrow ? x.src() : x.asLong()) + " " + op + " " + (narrow ? y.src() : y.asLong()) + ")", either(a.nul(), b.nul()));
        }
        throw new IllegalArgumentException("cannot compare " + a.kind() + " with " + b.kind());
    }

    /**
     * {@code code op text} on a column whose codes are in string order, as {@code code < bound} ({0, bound})
     * or {@code code >= bound} ({1, bound}).
     */
    static int[] stringBound(String op, ai.beestream.jitsql.columnar.Dictionary dict, String text) {
        return switch (op) {
            case "<" -> new int[] {0, dict.rank(text, false)};
            case "<=" -> new int[] {0, dict.rank(text, true)};
            case ">" -> new int[] {1, dict.rank(text, true)};
            case ">=" -> new int[] {1, dict.rank(text, false)};
            default -> throw new IllegalArgumentException(op);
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

    /**
     * The year of the day number {@code days} (days since 1970-01-01), for days in {@code [lo, hi]}: a chain of
     * comparisons with the first day of each year in the range.
     */
    public static String yearOf(String days, long lo, long hi) {
        int first = java.time.LocalDate.ofEpochDay(lo).getYear();
        int last = java.time.LocalDate.ofEpochDay(hi).getYear();
        if (last - first > 400) {
            throw new UnsupportedOperationException("year() over " + (last - first) + " years");
        }
        String e = String.valueOf(first);
        for (int y = first + 1; y <= last; y++) {
            long start = java.time.LocalDate.of(y, 1, 1).toEpochDay();
            e = "(" + days + " >= " + start + " ? " + y + " : " + e + ")";
        }
        return e;
    }

    /** LIKE on a string column: the codes of the dictionary's matching values. */
    private static Code like(Code v, String pattern) {
        if (v.kind() != Kind.CODE) {
            throw new IllegalArgumentException("LIKE needs a string column");
        }
        List<String> terms = new ArrayList<>();
        for (int k = 0; k < v.dict().size(); k++) {
            if (Expr.matches(v.dict().value(k), pattern)) {
                terms.add("(" + v.src() + " == " + k + ")");
            }
        }
        return known(terms.isEmpty() ? "false" : "(" + String.join(" || ", terms) + ")", v.nul());
    }

    private Code in(Code v, List<Expr> list) {
        List<String> terms = new ArrayList<>();
        for (Expr x : list) {
            Code c = gen(x);
            if (v.kind() == Kind.CODE && c.kind() == Kind.TEXT && v.dict().codeOf(c.text()) < 0) {
                continue;
            }
            terms.add(compare("==", v.withNul(null), c).src());
        }
        return known(terms.isEmpty() ? "false" : "(" + String.join(" || ", terms) + ")", v.nul());
    }

    /** True if {@code type} can be a group key: a dictionary code or a small integer range. */
    public static boolean groupable(Column c) {
        return c.type().kind() == SqlType.Kind.STRING || (c.type().kind() == SqlType.Kind.INTEGER && c.hi() - c.lo() < (1 << 16));
    }
}
