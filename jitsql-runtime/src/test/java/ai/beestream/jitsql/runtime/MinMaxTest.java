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

import static ai.beestream.jitsql.expr.Expr.col;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Function;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.Dictionary;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.parquet.MemorySource;

/**
 * {@code MIN} and {@code MAX} beside {@code SUM} and {@code COUNT} in one group-by, over integers with
 * negatives, decimals, dates, strings and NULLs, with few groups, many groups on one integer key, and many groups
 * on two keys (hashed); checked against the same aggregates computed in Java. The GPU cases run with
 * {@code -Djitsql.gpuTests=true} on a JVM set up for TornadoVM.
 */
class MinMaxTest {
    static final int ROWS = 200_000;
    static final String[] NAMES = {"delta", "alpha", "Écru", "bravo", "charlie", "zulu", "echo"};

    record Rows(long[] small, long[] wide, long[] other, long[] v, boolean[] vNull, long[] amt, long[] day, String[] name, long[] big) {
    }

    static Rows rows() {
        long[] small = new long[ROWS], wide = new long[ROWS], other = new long[ROWS], v = new long[ROWS], amt = new long[ROWS], day = new long[ROWS];
        boolean[] vNull = new boolean[ROWS];
        String[] name = new String[ROWS];
        long[] big = new long[ROWS];
        long base = LocalDate.of(2020, 1, 1).toEpochDay();
        for (int i = 0; i < ROWS; i++) {
            small[i] = i % 6;
            wide[i] = (i * 7919L) % 90_000;
            other[i] = (i * 31L) % 5;
            v[i] = ((i * 104729L) % 2001) - 1000;
            // Every row of group 5 is NULL, so its MIN and MAX are NULL.
            vNull[i] = i % 7 == 3 || small[i] == 5;
            amt[i] = (i * 13L) % 100_000;
            day[i] = base + (i * 17L) % 1500;
            name[i] = NAMES[(int) ((i * 3L) % NAMES.length)];
            // A range of 2^41: kept in 64-bit slots, on the host only.
            big[i] = ((i * 2654435761L) % (1L << 41)) - (1L << 40);
        }
        return new Rows(small, wide, other, v, vNull, amt, day, name, big);
    }

    static final TableDef T = TableDef.table("m").col("small", SqlType.INTEGER).col("wide", SqlType.INTEGER).col("other", SqlType.INTEGER)
            .col("v", SqlType.INTEGER).col("amt", SqlType.decimal(2)).col("day", SqlType.DATE).col("name", SqlType.STRING).col("big", SqlType.INTEGER).build();

    /** Per group: count, sum(amt), min/max v (null if none), min/max amt, min/max day, min/max name. */
    static Map<List<Long>, Object[]> expected(Rows r, Function<Integer, List<Long>> key) {
        Map<List<Long>, Object[]> m = new TreeMap<>(Comparator.comparing(Object::toString));
        for (int i = 0; i < ROWS; i++) {
            Object[] g = m.computeIfAbsent(key.apply(i), k -> new Object[] {0L, 0L, null, null, null, null, null, null, null, null});
            g[0] = (Long) g[0] + 1;
            g[1] = (Long) g[1] + r.amt[i];
            if (!r.vNull[i]) {
                g[2] = g[2] == null ? r.v[i] : Math.min((Long) g[2], r.v[i]);
                g[3] = g[3] == null ? r.v[i] : Math.max((Long) g[3], r.v[i]);
            }
            g[4] = g[4] == null ? r.amt[i] : Math.min((Long) g[4], r.amt[i]);
            g[5] = g[5] == null ? r.amt[i] : Math.max((Long) g[5], r.amt[i]);
            g[6] = g[6] == null ? r.day[i] : Math.min((Long) g[6], r.day[i]);
            g[7] = g[7] == null ? r.day[i] : Math.max((Long) g[7], r.day[i]);
            g[8] = g[8] == null || Dictionary.compare(r.name[i], (String) g[8]) < 0 ? r.name[i] : g[8];
            g[9] = g[9] == null || Dictionary.compare(r.name[i], (String) g[9]) > 0 ? r.name[i] : g[9];
        }
        return m;
    }

    static Agg[] aggs() {
        return new Agg[] {Agg.count("n"), Agg.sum("s", col("amt")), Agg.min("vlo", col("v")), Agg.max("vhi", col("v")), Agg.min("alo", col("amt")),
                Agg.max("ahi", col("amt")), Agg.min("dlo", col("day")), Agg.max("dhi", col("day")), Agg.min("nlo", col("name")), Agg.max("nhi", col("name"))};
    }

    static Object[] want(Object[] g) {
        Object[] w = g.clone();
        w[1] = BigDecimal.valueOf((Long) g[1], 2);
        w[4] = BigDecimal.valueOf((Long) g[4], 2);
        w[5] = BigDecimal.valueOf((Long) g[5], 2);
        w[6] = LocalDate.ofEpochDay((Long) g[6]);
        w[7] = LocalDate.ofEpochDay((Long) g[7]);
        return w;
    }

    static void check(Map<List<Long>, Object[]> want, Result r, int keys) {
        assertEquals(want.size(), r.size(), "groups");
        for (Object[] row : r.rows()) {
            List<Long> k = new ArrayList<>();
            for (int i = 0; i < keys; i++) {
                k.add((Long) row[i]);
            }
            Object[] w = want(want.get(k));
            for (int a = 0; a < w.length; a++) {
                Object got = row[keys + a];
                Object exp = w[a];
                boolean same = exp instanceof BigDecimal x && got instanceof BigDecimal y ? x.compareTo(y) == 0 : Objects.equals(exp, got);
                assertEquals(true, same, "group " + k + " aggregate " + a + ": want " + exp + ", got " + got);
            }
        }
    }

    static MemorySource source(Rows r) {
        return new MemorySource(T, 1 << 15).longs("small", r.small, null).longs("wide", r.wide, null).longs("other", r.other, null)
                .longs("v", r.v, r.vNull).longs("amt", r.amt, null).longs("day", r.day, null).strings("name", r.name).longs("big", r.big, null);
    }

    /** Per group of {@code key}: MIN and MAX of {@code big}, whose range needs 64 bits. */
    static void checkBig(Rows r, Result res, Function<Integer, List<Long>> key, int keys) {
        Map<List<Long>, long[]> m = new java.util.HashMap<>();
        for (int i = 0; i < ROWS; i++) {
            long[] g = m.computeIfAbsent(key.apply(i), k -> new long[] {Long.MAX_VALUE, Long.MIN_VALUE});
            g[0] = Math.min(g[0], r.big[i]);
            g[1] = Math.max(g[1], r.big[i]);
        }
        assertEquals(m.size(), res.size());
        for (Object[] row : res.rows()) {
            List<Long> k = new ArrayList<>();
            for (int i = 0; i < keys; i++) {
                k.add((Long) row[i]);
            }
            assertEquals(m.get(k)[0], row[keys], "min " + k);
            assertEquals(m.get(k)[1], row[keys + 1], "max " + k);
        }
    }

    static PlanNode bigPlan(List<String> keys) {
        return PlanNode.scan("m").aggregate(keys, Agg.min("lo", col("big")), Agg.max("hi", col("big")), Agg.count("n"));
    }

    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"CPU", "CPU_RESIDENT"})
    void allThreeGroupings(Engine.Mode mode) {
        Rows r = rows();
        try (Engine engine = new Engine(new Catalog().add(T), null, Options.defaults())) {
            engine.register(source(r));
            // Values whose range needs 64 bits: 64-bit slots by compare-and-swap.
            checkBig(r, engine.prepare(bigPlan(List.of("small")), mode).execute(), i -> List.of(r.small[i]), 1);
            checkBig(r, engine.prepare(bigPlan(List.of("wide")), mode).execute(), i -> List.of(r.wide[i]), 1);
            checkBig(r, engine.prepare(bigPlan(List.of("wide", "other")), mode).execute(), i -> List.of(r.wide[i], r.other[i]), 2);
            // Few groups: per-thread slots.
            check(expected(r, i -> List.of(r.small[i])), engine.prepare(PlanNode.scan("m").aggregate(List.of("small"), aggs()), mode).execute(), 1);
            // No groups.
            check(expected(r, i -> List.of()), engine.prepare(PlanNode.scan("m").aggregate(List.of(), aggs()), mode).execute(), 0);
            // Many groups on one integer key: slots per key.
            check(expected(r, i -> List.of(r.wide[i])), engine.prepare(PlanNode.scan("m").aggregate(List.of("wide"), aggs()), mode).execute(), 1);
            // Many groups on two keys: hashed.
            check(expected(r, i -> List.of(r.wide[i], r.other[i])), engine.prepare(PlanNode.scan("m").aggregate(List.of("wide", "other"), aggs()), mode).execute(), 2);

            // ORDER BY a maximum with a limit, and HAVING on a minimum: ordered and filtered on the host.
            Map<List<Long>, Object[]> byWide = expected(r, i -> List.of(r.wide[i]));
            List<Map.Entry<List<Long>, Object[]>> top = new ArrayList<>(byWide.entrySet());
            top.sort(Comparator.<Map.Entry<List<Long>, Object[]>>comparingLong(e -> -(Long) e.getValue()[5]).thenComparingLong(e -> e.getKey().get(0)));
            Result t = engine.prepare(PlanNode.scan("m").aggregate(List.of("wide"), aggs()).orderBy("-ahi", "wide").limit(15), mode).execute();
            assertEquals(15, t.size());
            for (int i = 0; i < 15; i++) {
                assertEquals(top.get(i).getKey().get(0), t.rows().get(i)[0], "row " + i);
            }
            long having = byWide.values().stream().filter(g -> g[2] != null && (Long) g[2] < -995).count();
            Result h = engine.prepare(PlanNode.scan("m").aggregate(List.of("wide"), aggs()).filter(Expr.lt(col("vlo"), Expr.lit(-995))), mode).execute();
            assertEquals(having, h.size());
        }
    }

    /**
     * On the GPU: few groups everywhere; many groups (one key, or two keys hashed) by the 32-bit atomic maximum in
     * resident mode; values whose range needs 64 bits over many groups, and many groups in streamed mode, refused.
     */
    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"RESIDENT", "STREAMED"})
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "jitsql.gpuTests", matches = "true")
    void gpu(Engine.Mode mode) {
        Rows r = rows();
        try (Engine engine = new Engine(new Catalog().add(T), null, Options.defaults())) {
            engine.register(source(r));
            check(expected(r, i -> List.of(r.small[i])), engine.prepare(PlanNode.scan("m").aggregate(List.of("small"), aggs()), mode).execute(), 1);
            check(expected(r, i -> List.of()), engine.prepare(PlanNode.scan("m").aggregate(List.of(), aggs()), mode).execute(), 0);
            checkBig(r, engine.prepare(bigPlan(List.of("small")), mode).execute(), i -> List.of(r.small[i]), 1);
            assertThrows(UnsupportedOperationException.class, () -> engine.prepare(bigPlan(List.of("wide")), mode));
            if (mode == Engine.Mode.RESIDENT) {
                check(expected(r, i -> List.of(r.wide[i])), engine.prepare(PlanNode.scan("m").aggregate(List.of("wide"), aggs()), mode).execute(), 1);
                check(expected(r, i -> List.of(r.wide[i], r.other[i])), engine.prepare(PlanNode.scan("m").aggregate(List.of("wide", "other"), aggs()), mode).execute(), 2);
            } else {
                assertThrows(UnsupportedOperationException.class, () -> engine.prepare(PlanNode.scan("m").aggregate(List.of("wide", "other"), aggs()), mode));
            }
        }
    }
}
