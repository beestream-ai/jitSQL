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

import static ai.beestream.jitsql.expr.Expr.col;
import static ai.beestream.jitsql.expr.Expr.date;
import static ai.beestream.jitsql.expr.Expr.ge;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.runtime.Agg;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;
import ai.beestream.jitsql.runtime.PlanNode;
import ai.beestream.jitsql.runtime.Result;

/** A table read from Arrow batches: a filtered group-by, checked against the same sums computed in Java. */
class ArrowSourceTest {
    static final TableDef T = TableDef.table("sales").col("id", SqlType.INTEGER).col("store", SqlType.INTEGER).col("day", SqlType.DATE)
            .col("amount", SqlType.decimal(2)).col("region", SqlType.STRING).build();
    static final String[] REGIONS = {"north", "south", "east", "west"};

    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"CPU", "CPU_RESIDENT"})
    void filteredGroupByMatchesJava(Engine.Mode mode) {
        LocalDate from = LocalDate.of(2024, 3, 1);
        Map<String, long[]> want = new TreeMap<>();
        try (BufferAllocator a = new RootAllocator()) {
            List<VectorSchemaRoot> batches = new ArrayList<>();
            int id = 0;
            for (int b = 0; b < 3; b++) {
                int n = 1000 + 317 * b;
                VectorSchemaRoot root = VectorSchemaRoot.of(new BigIntVector("id", a), new IntVector("store", a), new DateDayVector("day", a),
                        new DecimalVector("amount", a, 10, 2), new VarCharVector("region", a));
                root.allocateNew();
                for (int i = 0; i < n; i++, id++) {
                    LocalDate day = LocalDate.of(2024, 1, 1).plusDays(id % 120);
                    long cents = (id * 7919L) % 100000 - 20000;
                    String region = id % 13 == 0 ? null : REGIONS[id % 4];
                    ((BigIntVector) root.getVector("id")).set(i, id);
                    ((IntVector) root.getVector("store")).set(i, id % 9);
                    ((DateDayVector) root.getVector("day")).set(i, (int) day.toEpochDay());
                    DecimalVector amount = (DecimalVector) root.getVector("amount");
                    if (id % 11 == 0) {
                        amount.setNull(i);
                    } else {
                        amount.set(i, BigDecimal.valueOf(cents, 2));
                    }
                    VarCharVector r = (VarCharVector) root.getVector("region");
                    if (region == null) {
                        r.setNull(i);
                    } else {
                        r.setSafe(i, region.getBytes());
                    }
                    if (!day.isBefore(from)) {
                        long[] w = want.computeIfAbsent(region == null ? "" : region, k -> new long[2]);
                        w[0]++;
                        if (id % 11 != 0) {
                            w[1] += cents;
                        }
                    }
                }
                root.setRowCount(n);
                batches.add(root);
            }
            try (Engine engine = new Engine(new Catalog().add(T), null, Options.defaults())) {
                engine.register(new ArrowSource(T, batches));
                PlanNode p = PlanNode.scan("sales").filter(ge(col("day"), date("2024-03-01")))
                        .aggregate(List.of("region"), Agg.count("n"), Agg.sum("total", col("amount")));
                Result r = engine.prepare(p, mode).execute();
                Map<String, long[]> got = new TreeMap<>();
                for (Object[] row : r.rows()) {
                    BigDecimal total = (BigDecimal) row[2];
                    got.put(row[0] == null ? "" : (String) row[0], new long[] {((Number) row[1]).longValue(), total.movePointRight(2).longValueExact()});
                }
                assertEquals(want.keySet(), got.keySet());
                want.forEach((k, v) -> assertEquals(List.of(v[0], v[1]), List.of(got.get(k)[0], got.get(k)[1]), k));
            } finally {
                batches.forEach(VectorSchemaRoot::close);
            }
        }
    }
}
