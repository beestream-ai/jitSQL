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

    /**
     * An aggregate of {@code value} over every row of a query's result ({@code "sum"} or {@code "max"}), such as a
     * scalar subquery over the same rows: {@code total_revenue = (SELECT max(total_revenue) ...)}. Only filters
     * and projections of a result, on the host, evaluate it.
     */
    record Over(String func, Expr value) implements Expr {
    }

    /** The calendar year of a date. */
    record Year(Expr date) implements Expr {
    }

    /**
     * The number spelled by {@code length} digits of a string from character {@code from} (counted from 1), as
     * {@code CAST(substring(s FROM from FOR length) AS INTEGER)}; a value without those digits is an error.
     */
    record Digits(Expr value, int from, int length) implements Expr {
    }

    /** {@code CASE WHEN cond THEN then ELSE otherwise END}. */
    record Case(Expr cond, Expr then, Expr otherwise) implements Expr {
    }

    /** The SQL {@code NULL} literal, as a number. */
    record Null() implements Expr {
    }

    /** {@code SUBSTRING(value, from, length)}, counting from 1; evaluated on the host. */
    record Substr(Expr value, int from, int length) implements Expr {
    }

    /** {@code ROUND(value, digits)}, halves away from zero; evaluated on the host. */
    record Round(Expr value, int digits) implements Expr {
    }

    /** {@code SQRT(value)}; evaluated on the host. */
    record Sqrt(Expr value) implements Expr {
    }

    /** {@code ABS(value)}; evaluated on the host. */
    record Abs(Expr value) implements Expr {
    }

    /** {@code UPPER(value)}; evaluated on the host. */
    record Upper(Expr value) implements Expr {
    }

    /** {@code LOWER(value)}; evaluated on the host. */
    record Lower(Expr value) implements Expr {
    }

    /** {@code a || b} of strings; evaluated on the host. NULL if either is. */
    record Concat(Expr a, Expr b) implements Expr {
    }

    /** {@code value IS NULL}: true or false, never unknown. */
    record IsNull(Expr value) implements Expr {
    }

    /** {@code COALESCE(value, otherwise)}: {@code value}, or {@code otherwise} where it is null. */
    record Coalesce(Expr value, Expr otherwise) implements Expr {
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

    /** {@code value}'s largest value over the result's rows. */
    static Expr maxOver(Expr value) {
        return new Over("max", value);
    }

    /** {@code value}'s sum over the result's rows. */
    static Expr sumOver(Expr value) {
        return new Over("sum", value);
    }

    /** True if {@code e} reads an aggregate over the result's rows ({@link Over}). */
    static boolean overResult(Expr e) {
        return switch (e) {
            case Over o -> true;
            case And a -> overResult(a.left()) || overResult(a.right());
            case Or o -> overResult(o.left()) || overResult(o.right());
            case Not n -> overResult(n.child());
            case Cmp c -> overResult(c.left()) || overResult(c.right());
            case Arith a -> overResult(a.left()) || overResult(a.right());
            case Neg n -> overResult(n.child());
            default -> false;
        };
    }

    static Expr digits(Expr value, int from, int length) {
        if (from < 1 || length < 1 || length > 9) {
            throw new IllegalArgumentException("digits " + from + " for " + length);
        }
        return new Digits(value, from, length);
    }

    static Expr nullValue() {
        return new Null();
    }

    static Expr substr(Expr value, int from, int length) {
        return new Substr(value, from, length);
    }

    static Expr round(Expr value, int digits) {
        return new Round(value, digits);
    }

    static Expr sqrt(Expr value) {
        return new Sqrt(value);
    }

    static Expr abs(Expr value) {
        return new Abs(value);
    }

    static Expr upper(Expr value) {
        return new Upper(value);
    }

    static Expr lower(Expr value) {
        return new Lower(value);
    }

    static Expr concat(Expr a, Expr... more) {
        Expr e = a;
        for (Expr m : more) {
            e = new Concat(e, m);
        }
        return e;
    }

    static Expr isNull(Expr value) {
        return new IsNull(value);
    }

    static Expr isNotNull(Expr value) {
        return new Not(new IsNull(value));
    }

    /** {@code COALESCE(first, rest...)}. */
    static Expr coalesce(Expr first, Expr... rest) {
        Expr e = rest.length == 0 ? first : null;
        for (int i = rest.length - 1; i >= 0; i--) {
            e = e == null ? rest[i] : new Coalesce(rest[i], e);
        }
        return rest.length == 0 ? first : new Coalesce(first, e);
    }

    static Expr year(Expr date) {
        return new Year(date);
    }

    static Expr like(Expr a, String pattern) {
        return new Like(a, pattern);
    }

    /** True if {@code s} matches the SQL LIKE {@code pattern}. */
    static boolean matches(String s, String pattern) {
        if (pattern.indexOf('_') < 0) {
            return matchesPercent(s, pattern);
        }
        return matches(s, 0, pattern, 0);
    }

    /**
     * LIKE with {@code %} as the only wildcard: the first piece must be a prefix, the last a suffix, and those
     * between are found leftmost-first in order, which is enough because each may match anywhere.
     */
    private static boolean matchesPercent(String s, String p) {
        int first = p.indexOf('%');
        if (first < 0) {
            return s.equals(p);
        }
        int last = p.lastIndexOf('%');
        String head = p.substring(0, first);
        String tail = p.substring(last + 1);
        if (s.length() < head.length() + tail.length() || !s.startsWith(head) || !s.endsWith(tail)) {
            return false;
        }
        int at = head.length();
        int limit = s.length() - tail.length();
        int j = first + 1;
        while (j < last) {
            int k = p.indexOf('%', j);
            if (k > j) {
                int f = s.indexOf(p.substring(j, k), at);
                if (f < 0 || f + (k - j) > limit) {
                    return false;
                }
                at = f + (k - j);
            }
            j = k + 1;
        }
        return true;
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
    public static Set<String> columns(Expr e) {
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
            case Digits d -> collect(d.value(), out);
            case Over o -> collect(o.value(), out);
            case In i -> {
                collect(i.value(), out);
                i.list().forEach(x -> collect(x, out));
            }
            case Case c -> {
                collect(c.cond(), out);
                collect(c.then(), out);
                collect(c.otherwise(), out);
            }
            case IsNull n -> collect(n.value(), out);
            case Null n -> {
            }
            case Substr s -> collect(s.value(), out);
            case Lower l -> collect(l.value(), out);
            case Upper u -> collect(u.value(), out);
            case Abs a -> collect(a.value(), out);
            case Sqrt a -> collect(a.value(), out);
            case Round a -> collect(a.value(), out);
            case Concat c -> {
                collect(c.a(), out);
                collect(c.b(), out);
            }
            case Coalesce c -> {
                collect(c.value(), out);
                collect(c.otherwise(), out);
            }
        }
    }
}
