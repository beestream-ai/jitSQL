package ai.beestream.jitexec.runtime;

import ai.beestream.jitexec.expr.Expr;

/**
 * An aggregate output column. {@code SUM} is exact (a decimal at its input's scale), {@code COUNT} is a
 * {@code long}, and {@code AVG} is the exact sum divided by the count as a {@code double}. {@code MIXED} is 1
 * where a group's values of an integer column are not all the same, else 0; only an aggregate joined as a
 * build computes it (Q21: does an order have lines from more than one supplier?). {@code COUNT_DISTINCT}
 * counts a group's different values of an integer column. {@code MIN} is the smallest value of a 32-bit
 * column per key, again only in an aggregate joined as a build. {@code SINGLE} is a column's value that every
 * row of the group shares (checked: a group with two values fails the query).
 */
public record Agg(Func func, String name, Expr arg) {
    public enum Func {
        COUNT, SUM, AVG, MIXED, COUNT_DISTINCT, MIN, SINGLE
    }

    public static Agg count(String name) {
        return new Agg(Func.COUNT, name, null);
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
