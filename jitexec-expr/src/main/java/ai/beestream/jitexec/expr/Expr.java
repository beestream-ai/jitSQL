package ai.beestream.jitexec.expr;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * A scalar SQL expression over the columns of one row. Build them with the static methods of this interface:
 * {@code and(le(col("l_shipdate"), date("1998-09-02")), lt(col("l_quantity"), lit(24)))}.
 */
public sealed interface Expr {
    record Col(String name) implements Expr {
    }

    /** An exact number; its scale is the number of digits written after the point. */
    record Num(BigDecimal value) implements Expr {
    }

    record DateLit(LocalDate value) implements Expr {
    }

    record Str(String value) implements Expr {
    }

    /** {@code +}, {@code -}, {@code *} or {@code /}; division only in expressions over a result ({@code project}). */
    record Arith(char op, Expr left, Expr right) implements Expr {
    }

    record Neg(Expr child) implements Expr {
    }

    /** {@code ==}, {@code !=}, {@code <}, {@code <=}, {@code >} or {@code >=}. */
    record Cmp(String op, Expr left, Expr right) implements Expr {
    }

    record And(Expr left, Expr right) implements Expr {
    }

    record Or(Expr left, Expr right) implements Expr {
    }

    record Not(Expr child) implements Expr {
    }

    record In(Expr value, List<Expr> list) implements Expr {
        public In {
            list = List.copyOf(list);
        }
    }

    /** {@code value LIKE pattern}: {@code %} matches any run of characters, {@code _} any one. */
    record Like(Expr value, String pattern) implements Expr {
    }

    /** The calendar year of a date. */
    record Year(Expr date) implements Expr {
    }

    /** {@code CASE WHEN cond THEN then ELSE otherwise END}. */
    record Case(Expr cond, Expr then, Expr otherwise) implements Expr {
    }

    static Expr col(String name) {
        return new Col(name);
    }

    static Expr lit(long v) {
        return new Num(BigDecimal.valueOf(v));
    }

    /** A decimal literal as written, e.g. {@code dec("0.05")} has scale 2. */
    static Expr dec(String v) {
        return new Num(new BigDecimal(v));
    }

    static Expr date(String isoDate) {
        return new DateLit(LocalDate.parse(isoDate));
    }

    static Expr str(String v) {
        return new Str(v);
    }

    static Expr add(Expr a, Expr b) {
        return new Arith('+', a, b);
    }

    static Expr sub(Expr a, Expr b) {
        return new Arith('-', a, b);
    }

    static Expr mul(Expr a, Expr b) {
        return new Arith('*', a, b);
    }

    static Expr div(Expr a, Expr b) {
        return new Arith('/', a, b);
    }

    static Expr year(Expr date) {
        return new Year(date);
    }

    static Expr like(Expr a, String pattern) {
        return new Like(a, pattern);
    }

    /** True if {@code s} matches the SQL LIKE {@code pattern}. */
    static boolean matches(String s, String pattern) {
        return matches(s, 0, pattern, 0);
    }

    private static boolean matches(String s, int i, String p, int j) {
        while (j < p.length()) {
            char c = p.charAt(j);
            if (c == '%') {
                for (int k = i; k <= s.length(); k++) {
                    if (matches(s, k, p, j + 1)) {
                        return true;
                    }
                }
                return false;
            }
            if (i >= s.length() || (c != '_' && c != s.charAt(i))) {
                return false;
            }
            i++;
            j++;
        }
        return i == s.length();
    }

    static Expr neg(Expr a) {
        return new Neg(a);
    }

    static Expr eq(Expr a, Expr b) {
        return new Cmp("==", a, b);
    }

    static Expr ne(Expr a, Expr b) {
        return new Cmp("!=", a, b);
    }

    static Expr lt(Expr a, Expr b) {
        return new Cmp("<", a, b);
    }

    static Expr le(Expr a, Expr b) {
        return new Cmp("<=", a, b);
    }

    static Expr gt(Expr a, Expr b) {
        return new Cmp(">", a, b);
    }

    static Expr ge(Expr a, Expr b) {
        return new Cmp(">=", a, b);
    }

    /** {@code lo <= a AND a <= hi}. */
    static Expr between(Expr a, Expr lo, Expr hi) {
        return and(ge(a, lo), le(a, hi));
    }

    static Expr and(Expr a, Expr... more) {
        Expr e = a;
        for (Expr m : more) {
            e = new And(e, m);
        }
        return e;
    }

    static Expr or(Expr a, Expr... more) {
        Expr e = a;
        for (Expr m : more) {
            e = new Or(e, m);
        }
        return e;
    }

    static Expr not(Expr a) {
        return new Not(a);
    }

    static Expr in(Expr a, Expr... list) {
        return new In(a, List.of(list));
    }

    static Expr when(Expr cond, Expr then, Expr otherwise) {
        return new Case(cond, then, otherwise);
    }

    /** The columns {@code e} reads, in order of first use. */
    static Set<String> columns(Expr e) {
        Set<String> out = new LinkedHashSet<>();
        collect(e, out);
        return out;
    }

    private static void collect(Expr e, Set<String> out) {
        switch (e) {
            case Col c -> out.add(c.name());
            case Num n -> {
            }
            case DateLit d -> {
            }
            case Str s -> {
            }
            case Arith a -> {
                collect(a.left(), out);
                collect(a.right(), out);
            }
            case Neg n -> collect(n.child(), out);
            case Cmp c -> {
                collect(c.left(), out);
                collect(c.right(), out);
            }
            case And a -> {
                collect(a.left(), out);
                collect(a.right(), out);
            }
            case Or o -> {
                collect(o.left(), out);
                collect(o.right(), out);
            }
            case Not n -> collect(n.child(), out);
            case Like l -> collect(l.value(), out);
            case Year y -> collect(y.date(), out);
            case In i -> {
                collect(i.value(), out);
                i.list().forEach(x -> collect(x, out));
            }
            case Case c -> {
                collect(c.cond(), out);
                collect(c.then(), out);
                collect(c.otherwise(), out);
            }
        }
    }
}
