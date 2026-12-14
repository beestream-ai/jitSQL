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
package ai.beestream.jitsql.runtime;

import java.time.LocalDate;
import java.util.List;
import java.util.Set;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.Table;

/**
 * Columns the decoders compute from one source column ({@link Table.Derivation}): the year of a date,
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
    static Column column(Table t, String name, Expr expr) {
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
            return t.derive(name, new Table.Derivation(s, null, x -> LocalDate.ofEpochDay(x).getYear(), expr), lo, hi);
        }
        if (expr instanceof Expr.Digits g && g.value() instanceof Expr.Col && t.def().column(s).type().kind() == SqlType.Kind.STRING) {
            long hi = (long) Math.pow(10, g.length()) - 1;
            return t.derive(name, new Table.Derivation(s, v -> digits(v, g), null, expr), 0, hi);
        }
        if (t.def().column(s).type().kind() == SqlType.Kind.STRING) {
            return t.derive(name, new Table.Derivation(s, v -> test(expr, v) ? 1 : 0, null, expr), 0, 1);
        }
        throw new UnsupportedOperationException("derived column " + name + ": " + expr);
    }

    /** {@code e} with a test of one wide string column replaced by {@code $f... = 1}; otherwise {@code e} itself. */
    static Expr rewrite(Table t, Expr e) {
        Set<String> cols = Expr.columns(e);
        if (cols.size() != 1) {
            return e;
        }
        String c = cols.iterator().next();
        String src = t.sourceOf(c);
        if (!t.def().has(src) || t.def().column(src).type().kind() != SqlType.Kind.STRING || !stringTest(e)
                || !t.wideString(src) && !substr(e)) {
            return e;
        }
        Expr on = c.equals(src) ? e : renamed(e, src);
        String name = "$f_" + Integer.toHexString(on.toString().hashCode() & 0x7fffffff) + "_" + src;
        column(t, name, on);
        return Expr.eq(Expr.col(name), Expr.lit(1));
    }

    /** True if the string test {@code e} reads a {@code SUBSTRING}, which the kernels cannot compute. */
    private static boolean substr(Expr e) {
        return switch (e) {
            case Expr.Substr x -> true;
            case Expr.Like l -> substr(l.value());
            case Expr.Cmp c -> substr(c.left());
            case Expr.In i -> substr(i.value());
            case Expr.Not n -> substr(n.child());
            case Expr.And a -> substr(a.left()) || substr(a.right());
            case Expr.Or o -> substr(o.left()) || substr(o.right());
            default -> false;
        };
    }

    /** The string test {@code e} reading column {@code src} in place of its one column. */
    private static Expr renamed(Expr e, String src) {
        return switch (e) {
            case Expr.Col c -> Expr.col(src);
            case Expr.Substr x -> new Expr.Substr(renamed(x.value(), src), x.from(), x.length());
            case Expr.Like l -> new Expr.Like(renamed(l.value(), src), l.pattern());
            case Expr.Cmp c -> new Expr.Cmp(c.op(), renamed(c.left(), src), c.right());
            case Expr.In i -> new Expr.In(renamed(i.value(), src), i.list());
            case Expr.Not n -> new Expr.Not(renamed(n.child(), src));
            case Expr.And a -> new Expr.And(renamed(a.left(), src), renamed(a.right(), src));
            case Expr.Or o -> new Expr.Or(renamed(o.left(), src), renamed(o.right(), src));
            default -> throw new IllegalArgumentException(e.toString());
        };
    }

    /** A string test's value: a column, or a {@code SUBSTRING} of one. */
    private static boolean value(Expr x) {
        return x instanceof Expr.Col || x instanceof Expr.Substr s && s.value() instanceof Expr.Col;
    }

    private static String value(Expr x, String v) {
        if (x instanceof Expr.Substr s) {
            int from = Math.max(s.from() - 1, 0);
            return from >= v.length() ? "" : v.substring(from, Math.min(v.length(), from + s.length()));
        }
        return v;
    }

    private static boolean stringTest(Expr e) {
        return switch (e) {
            case Expr.Like l -> value(l.value());
            case Expr.Cmp c -> (c.op().equals("==") || c.op().equals("!=")) && value(c.left()) && c.right() instanceof Expr.Str;
            case Expr.In i -> value(i.value()) && i.list().stream().allMatch(x -> x instanceof Expr.Str);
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
            case Expr.Like l -> Expr.matches(value(l.value(), v), l.pattern());
            case Expr.Cmp c -> value(c.left(), v).equals(((Expr.Str) c.right()).value()) == c.op().equals("==");
            case Expr.In i -> {
                String x = value(i.value(), v);
                yield i.list().stream().anyMatch(y -> ((Expr.Str) y).value().equals(x));
            }
            case Expr.Not n -> !test(n.child(), v);
            case Expr.And a -> test(a.left(), v) && test(a.right(), v);
            case Expr.Or o -> test(o.left(), v) || test(o.right(), v);
            default -> throw new IllegalArgumentException(e.toString());
        };
    }
}
