package ai.beestream.jitexec.runtime;

import java.time.LocalDate;
import java.util.List;
import java.util.Set;

import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.columnar.SqlType;
import ai.beestream.jitexec.expr.Expr;
import ai.beestream.jitexec.parquet.ParquetTable;

/**
 * Columns the decoders compute from one source column ({@link ParquetTable.Derivation}): the year of a date,
 * and the result (1 or 0) of a test of a wide string column, which has too many distinct values for a
 * dictionary. The derivation's {@code spec} is the expression, for the device decoder to generate.
 */
final class Derived {
    private Derived() {
    }

    static void flatten(Expr e, List<Expr> out) {
        if (e instanceof Expr.And a) {
            flatten(a.left(), out);
            flatten(a.right(), out);
        } else {
            out.add(e);
        }
    }

    /** The derived column {@code name} = {@code expr}, which reads one column of {@code t}. */
    static Column column(ParquetTable t, String name, Expr expr) {
        Set<String> src = Expr.columns(expr);
        if (src.size() != 1) {
            throw new UnsupportedOperationException("derived column " + name + " must read one column, not " + src);
        }
        String s = src.iterator().next();
        if (expr instanceof Expr.Col) {
            return t.alias(name, s);
        }
        if (expr instanceof Expr.Year y && y.date() instanceof Expr.Col) {
            Column d = t.column(s);
            if (d.type().kind() != SqlType.Kind.DATE) {
                throw new IllegalArgumentException("year of " + s + ", which is not a date");
            }
            long lo = LocalDate.ofEpochDay(d.lo()).getYear();
            long hi = LocalDate.ofEpochDay(d.hi()).getYear();
            return t.derive(name, new ParquetTable.Derivation(s, null, x -> LocalDate.ofEpochDay(x).getYear(), expr), lo, hi);
        }
        if (expr instanceof Expr.Digits g && g.value() instanceof Expr.Col && t.def().column(s).type().kind() == SqlType.Kind.STRING) {
            long hi = (long) Math.pow(10, g.length()) - 1;
            return t.derive(name, new ParquetTable.Derivation(s, v -> digits(v, g), null, expr), 0, hi);
        }
        if (t.def().column(s).type().kind() == SqlType.Kind.STRING) {
            return t.derive(name, new ParquetTable.Derivation(s, v -> test(expr, v) ? 1 : 0, null, expr), 0, 1);
        }
        throw new UnsupportedOperationException("derived column " + name + ": " + expr);
    }

    /** {@code e} with a test of one wide string column replaced by {@code $f... = 1}; otherwise {@code e} itself. */
    static Expr rewrite(ParquetTable t, Expr e) {
        Set<String> cols = Expr.columns(e);
        if (cols.size() != 1) {
            return e;
        }
        String c = cols.iterator().next();
        if (!t.def().has(c) || !t.wideString(c) || !stringTest(e)) {
            return e;
        }
        String name = "$f_" + Integer.toHexString(e.toString().hashCode() & 0x7fffffff) + "_" + c;
        column(t, name, e);
        return Expr.eq(Expr.col(name), Expr.lit(1));
    }

    private static boolean stringTest(Expr e) {
        return switch (e) {
            case Expr.Like l -> l.value() instanceof Expr.Col;
            case Expr.Cmp c -> (c.op().equals("==") || c.op().equals("!=")) && c.left() instanceof Expr.Col && c.right() instanceof Expr.Str;
            case Expr.In i -> i.value() instanceof Expr.Col && i.list().stream().allMatch(x -> x instanceof Expr.Str);
            case Expr.Not n -> stringTest(n.child());
            case Expr.And a -> stringTest(a.left()) && stringTest(a.right());
            case Expr.Or o -> stringTest(o.left()) && stringTest(o.right());
            default -> false;
        };
    }

    static long digits(String v, Expr.Digits g) {
        int end = g.from() - 1 + g.length();
        if (v.length() < end) {
            throw new IllegalStateException("'" + v + "' has no " + g.length() + " characters from " + g.from());
        }
        long x = 0;
        for (int i = g.from() - 1; i < end; i++) {
            char c = v.charAt(i);
            if (c < '0' || c > '9') {
                throw new IllegalStateException("'" + v + "' has no digits from " + g.from() + " for " + g.length());
            }
            x = x * 10 + (c - '0');
        }
        return x;
    }

    /** Evaluates a string test (see {@link #stringTest}) on value {@code v}. */
    static boolean test(Expr e, String v) {
        return switch (e) {
            case Expr.Like l -> Expr.matches(v, l.pattern());
            case Expr.Cmp c -> v.equals(((Expr.Str) c.right()).value()) == c.op().equals("==");
            case Expr.In i -> i.list().stream().anyMatch(x -> ((Expr.Str) x).value().equals(v));
            case Expr.Not n -> !test(n.child(), v);
            case Expr.And a -> test(a.left(), v) && test(a.right(), v);
            case Expr.Or o -> test(o.left(), v) || test(o.right(), v);
            default -> throw new IllegalArgumentException(e.toString());
        };
    }
}
