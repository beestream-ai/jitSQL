package ai.beestream.jitexec.runtime;

import ai.beestream.jitexec.expr.Expr;

/**
 * An aggregate output column. {@code SUM} is exact (a decimal at its input's scale), {@code COUNT} is a
 * {@code long}, and {@code AVG} is the exact sum divided by the count as a {@code double}.
 */
public record Agg(Func func, String name, Expr arg) {
    public enum Func {
        COUNT, SUM, AVG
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
}
