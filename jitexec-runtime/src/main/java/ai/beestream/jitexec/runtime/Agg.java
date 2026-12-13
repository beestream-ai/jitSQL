package ai.beestream.jitexec.runtime;

import ai.beestream.jitexec.expr.Expr;

/**
 * An aggregate output column. {@code SUM} is exact (a decimal at its input's scale), {@code COUNT} is a
 * {@code long}, and {@code AVG} is the exact sum divided by the count as a {@code double}. {@code MIXED} is 1
 * where a group's values of an integer column are not all the same, else 0; only an aggregate joined as a
 * build computes it (Q21: does an order have lines from more than one supplier?). {@code COUNT_DISTINCT}
 * counts a group's different values of an integer column. {@code MIN} is the smallest value of a 32-bit
 * column per key, again only in an aggregate joined as a build. {@code SINGLE} is a column's value that every
 * row of the group shares (checked: a group with two values fails the query). {@code MAX} and
 * {@code STDDEV_SAMP} (the sample standard deviation, as a {@code double}) run over results on the host. Every
 * aggregate but {@code COUNT(*)} skips NULLs.
 */
public record Agg(Func func, String name, Expr arg) {
    public enum Func {
        COUNT, SUM, AVG, MIXED, COUNT_DISTINCT, MIN, SINGLE, MAX, STDDEV_SAMP
    }

    public static Agg max(String name, Expr arg) {
        return new Agg(Func.MAX, name, arg);
    }

    public static Agg stddev(String name, Expr arg) {
        return new Agg(Func.STDDEV_SAMP, name, arg);
    }

    /** {@code COUNT(*)}: the rows of a group. */
    public static Agg count(String name) {
        return new Agg(Func.COUNT, name, null);
    }

    /** {@code COUNT(arg)}: the rows of a group where {@code arg} is not NULL. */
    public static Agg count(String name, Expr arg) {
        return new Agg(Func.COUNT, name, arg);
    }

    public static Agg sum(String name, Expr arg) {
        return new Agg(Func.SUM, name, arg);
    }

    public static Agg avg(String name, Expr arg) {
        return new Agg(Func.AVG, name, arg);
    }

    /** {@code COUNT(DISTINCT arg)} of an integer column, alone in an aggregate with few groups. */
    public static Agg countDistinct(String name, Expr arg) {
        return new Agg(Func.COUNT_DISTINCT, name, arg);
    }

    public static Agg min(String name, Expr arg) {
        return new Agg(Func.MIN, name, arg);
    }

    public static Agg single(String name, Expr arg) {
        return new Agg(Func.SINGLE, name, arg);
    }

    public static Agg mixed(String name, Expr arg) {
        return new Agg(Func.MIXED, name, arg);
    }
}
