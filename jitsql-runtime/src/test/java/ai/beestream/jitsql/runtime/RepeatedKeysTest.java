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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.parquet.MemorySource;

/** An inner join whose build key repeats fails each time it runs: a run that went on would leave rows out. */
class RepeatedKeysTest {
    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"CPU", "CPU_RESIDENT"})
    void everyRunFails(Engine.Mode mode) {
        long[] item = new long[1000];
        for (int i = 0; i < item.length; i++) {
            item[i] = i % 40;
        }
        long[] key = new long[60];
        long[] weight = new long[60];
        for (int i = 0; i < key.length; i++) {
            key[i] = i % 20;
            weight[i] = i;
        }
        Catalog catalog = new Catalog().add(TableDef.table("a").col("item", SqlType.INTEGER).build())
                .add(TableDef.table("b").col("k", SqlType.INTEGER).col("w", SqlType.INTEGER).build());
        try (Engine engine = new Engine(catalog, null, Options.defaults())) {
            engine.register(new MemorySource(catalog.table("a"), 1 << 20).longs("item", item, null));
            engine.register(new MemorySource(catalog.table("b"), 1 << 20).longs("k", key, null).longs("w", weight, null));
            Query q = engine.prepare(PlanNode.scan("a").join(PlanNode.scan("b"), "item", "k").aggregate(List.of(), Agg.count("n"), Agg.sum("s", Expr.col("w"))), mode);
            for (int run = 0; run < 3; run++) {
                IllegalStateException e = assertThrows(IllegalStateException.class, q::execute, "run " + run);
                assertEquals("b: the join key k repeats (60 rows for 20 keys); an inner join needs it unique", e.getMessage());
            }
        }
    }
}
