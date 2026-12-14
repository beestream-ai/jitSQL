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
package ai.beestream.jitsql.arrow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.math.MathContext;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.parquet.MemorySource;
import ai.beestream.jitsql.runtime.Agg;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;
import ai.beestream.jitsql.runtime.PlanNode;
import ai.beestream.jitsql.runtime.Result;

/**
 * Group-bys with many groups return their result as columns: the rows built from them, a sort and limit over
 * them, and Arrow vectors copied from them all match the same values computed in Java.
 */
class ColumnarResultTest {
    static final int ROWS = 300_000;
    static final int KEYS = 60_000;
    static final String[] TAGS = {"a", "bb", "ccc", "dddd", "eeeee"};

    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"CPU", "CPU_RESIDENT"})
    void manyGroups(Engine.Mode mode) {
        long[] k = new long[ROWS];
        long[] day = new long[ROWS];
        long[] amt = new long[ROWS];
        String[] tag = new String[ROWS];
        long base = LocalDate.of(2024, 1, 1).toEpochDay();
        for (int i = 0; i < ROWS; i++) {
            k[i] = (i * 7919L) % KEYS;
            day[i] = base + (k[i] % 30);
            amt[i] = (i * 31L) % 10_000;
            tag[i] = TAGS[(int) (k[i] % TAGS.length)];
        }
        TableDef t = TableDef.table("t").col("k", SqlType.INTEGER).col("day", SqlType.DATE).col("amt", SqlType.decimal(2)).col("tag", SqlType.STRING).build();
        Catalog catalog = new Catalog().add(t);
        Map<Long, long[]> want = new HashMap<>();
        for (int i = 0; i < ROWS; i++) {
            long[] w = want.computeIfAbsent(k[i], x -> new long[2]);
            w[0]++;
            w[1] += amt[i];
        }
        try (Engine engine = new Engine(catalog, null, Options.defaults()); BufferAllocator alloc = new RootAllocator()) {
            engine.register(new MemorySource(t, 1 << 16).longs("k", k, null).longs("day", day, null).longs("amt", amt, null).strings("tag", tag));
            List<Agg> aggs = List.of(Agg.count("n"), Agg.sum("s", Expr.col("amt")), Agg.avg("a", Expr.col("amt")));
            for (List<String> by : List.of(List.of("k"), List.of("k", "tag", "day"))) {
                Result r = engine.prepare(PlanNode.scan("t").aggregate(by, aggs.toArray(Agg[]::new)), mode).execute();
                assertTrue(r.columnar(), "held as columns: " + r);
                assertEquals(KEYS, r.size());
                for (Object[] row : r.rows()) {
                    long key = (Long) row[0];
                    long[] w = want.get(key);
                    int a = by.size();
                    if (by.size() > 1) {
                        assertEquals(TAGS[(int) (key % TAGS.length)], row[1]);
                        assertEquals(LocalDate.ofEpochDay(base + key % 30), row[2]);
                    }
                    assertEquals(w[0], row[a]);
                    assertEquals(BigDecimal.valueOf(w[1], 2), row[a + 1]);
                    assertEquals(BigDecimal.valueOf(w[1], 2).divide(BigDecimal.valueOf(w[0]), MathContext.DECIMAL64).doubleValue(), row[a + 2]);
                }
                try (VectorSchemaRoot root = ArrowResults.toArrow(r, alloc)) {
                    assertEquals(KEYS, root.getRowCount());
                    for (int i = 0; i < KEYS; i += 997) {
                        Object[] row = r.rows().get(i);
                        assertEquals(row[0], root.getVector(0).getObject(i));
                        assertEquals(row[by.size() + 1], root.getVector(by.size() + 1).getObject(i));
                        if (by.size() > 1) {
                            assertEquals(row[1], root.getVector(1).getObject(i).toString());
                            assertEquals(((LocalDate) row[2]).toEpochDay(), ((Integer) root.getVector(2).getObject(i)).longValue());
                        }
                    }
                }
                // Top 25 by sum, then key: sorted over the columns, checked against the same order in Java.
                List<String> order = List.of("-s", "k");
                Result top = engine.prepare(PlanNode.scan("t").aggregate(by, aggs.toArray(Agg[]::new)).orderBy(order.toArray(String[]::new)).limit(25), mode).execute();
                List<Long> keys = new ArrayList<>(want.keySet());
                keys.sort(Comparator.<Long>comparingLong(x -> -want.get(x)[1]).thenComparingLong(x -> x));
                assertEquals(25, top.size());
                for (int i = 0; i < 25; i++) {
                    assertEquals(keys.get(i), top.rows().get(i)[0], "row " + i);
                }
            }
        }
    }

    /** Sums beyond 64 bits: the column keeps them exact, as {@code BigDecimal}s, in the rows and in Arrow. */
    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"CPU", "CPU_RESIDENT"})
    void sumsBeyond64Bits(Engine.Mode mode) {
        int rows = 4000;
        long[] k = new long[rows];
        long[] amt = new long[rows];
        for (int i = 0; i < rows; i++) {
            k[i] = i % 10;
            amt[i] = 4_000_000_000_000_000_000L + i;
        }
        TableDef t = TableDef.table("big").col("k", SqlType.INTEGER).col("amt", SqlType.decimal(2)).build();
        try (Engine engine = new Engine(new Catalog().add(t), null, Options.defaults()); BufferAllocator alloc = new RootAllocator()) {
            engine.register(new MemorySource(t, 1 << 16).longs("k", k, null).longs("amt", amt, null));
            Result r = engine.prepare(PlanNode.scan("big").aggregate(List.of("k"), Agg.sum("s", Expr.col("amt"))).orderBy("k"), mode).execute();
            assertEquals(10, r.size());
            try (VectorSchemaRoot root = ArrowResults.toArrow(r, alloc)) {
                for (int g = 0; g < 10; g++) {
                    java.math.BigInteger want = java.math.BigInteger.ZERO;
                    for (int i = g; i < rows; i += 10) {
                        want = want.add(java.math.BigInteger.valueOf(amt[i]));
                    }
                    assertTrue(want.bitLength() > 63);
                    assertEquals(new BigDecimal(want, 2), r.rows().get(g)[1], "group " + g);
                    assertEquals(new BigDecimal(want, 2), root.getVector(1).getObject(g), "arrow group " + g);
                }
            }
        }
    }
}
