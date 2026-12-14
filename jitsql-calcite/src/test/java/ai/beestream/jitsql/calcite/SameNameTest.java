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
package ai.beestream.jitsql.calcite;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;
import ai.beestream.jitsql.runtime.Result;

/**
 * Two tables with a column of the same name: {@code a(item, x)} and {@code b(k, x)}, where {@code a.x} is
 * {@code item % 10} and {@code b.x} is 5. Each column must be read from its own table.
 */
class SameNameTest {
    private static final Path DATA = Path.of("src/test/resources/samename");

    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"CPU", "CPU_RESIDENT"})
    void eachColumnFromItsOwnTable(Engine.Mode mode) throws Exception {
        Catalog catalog = new Catalog().add(TableDef.table("a").col("item", SqlType.INTEGER).col("x", SqlType.INTEGER).build())
                .add(TableDef.table("b").col("k", SqlType.INTEGER).col("x", SqlType.INTEGER).build());
        try (Engine engine = new Engine(catalog, DATA, Options.defaults())) {
            JitsqlCalcite sql = new JitsqlCalcite(engine, DATA, mode);
            assertEquals(500L, count(sql.query("SELECT COUNT(*) FROM a JOIN b ON a.item = b.k WHERE a.x < b.x")));
            assertTrue(sql.report().whole(), "ran whole on jitSQL: " + sql.report());
            assertEquals(500L, count(sql.query("SELECT COUNT(*) FROM a JOIN b ON a.item = b.k WHERE b.x > a.x")));
            assertEquals(1000L, count(sql.query("SELECT COUNT(*) FROM a JOIN b ON a.item = b.k WHERE a.x < 10 AND b.x = 5")));
            assertEquals(2500L, count(sql.query("SELECT SUM(b.x) FROM a JOIN b ON a.item = b.k WHERE a.x < 5")));
        }
    }

    private static long count(Result r) {
        return ((Number) r.rows().get(0)[0]).longValue();
    }
}
