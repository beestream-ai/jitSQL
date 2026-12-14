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
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.parquet.MemorySource;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;
import ai.beestream.jitsql.runtime.Result;

/** Tables that have columns of the same name, in one query or only in the catalog. */
class SameNamesTest {
    static Engine engine;
    static JitsqlCalcite sql;

    /**
     * {@code a}: 1000 rows, item i % 50, x 1 or (every second row) NULL, day 2020-01-01 or 2021-01-01.
     * {@code b}: 50 rows, k 0 to 49, x k + 1, day 2022-01-01. {@code c}: x and x_2, which no query reads.
     */
    @BeforeAll
    static void open() throws Exception {
        Catalog catalog = new Catalog()
                .add(TableDef.table("a").col("item", SqlType.INTEGER).col("x", SqlType.INTEGER).col("day", SqlType.DATE).build())
                .add(TableDef.table("b").col("k", SqlType.INTEGER).col("x", SqlType.INTEGER).col("day", SqlType.DATE).build())
                .add(TableDef.table("c").col("x", SqlType.INTEGER).col("x_2", SqlType.INTEGER).build());
        int n = 1000;
        long[] item = new long[n];
        long[] ones = new long[n];
        boolean[] isNull = new boolean[n];
        long[] day = new long[n];
        Arrays.fill(ones, 1);
        for (int i = 0; i < n; i++) {
            item[i] = i % 50;
            isNull[i] = i % 2 == 0;
            day[i] = i < 600 ? 18262 : 18628;
        }
        long[] k = new long[50];
        long[] x = new long[50];
        long[] later = new long[50];
        Arrays.fill(later, 18993);
        for (int i = 0; i < 50; i++) {
            k[i] = i;
            x[i] = i + 1;
        }
        engine = new Engine(catalog, null, Options.defaults());
        engine.register(new MemorySource(catalog.table("a"), 300).longs("item", item, null).longs("x", ones, isNull).longs("day", day, null));
        engine.register(new MemorySource(catalog.table("b"), 300).longs("k", k, null).longs("x", x, null).longs("day", later, null));
        engine.register(new MemorySource(catalog.table("c"), 300).longs("x", x, null).longs("x_2", x, null));
        sql = new JitsqlCalcite(engine, Path.of("no-files"), Engine.Mode.CPU_RESIDENT);
    }

    @AfterAll
    static void close() throws Exception {
        sql.close();
        engine.close();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            // one table, with NULLs in a column whose name others have too
            "SELECT COUNT(x) AS n FROM a                                                             | [[500]]",
            "SELECT SUM(x) AS s, COUNT(*) AS n FROM a                                                | [[500, 1000]]",
            "SELECT SUM(x) AS s FROM a WHERE x IS NULL                                               | [[null]]",
            // two, joined
            "SELECT COUNT(*) AS n FROM a JOIN b ON a.item = b.k WHERE a.x + 10 < b.x                 | [[400]]",
            "SELECT SUM(a.x) AS s, COUNT(a.x) AS n, SUM(b.x) AS t FROM a JOIN b ON a.item = b.k      | [[500, 500, 25500]]",
            "SELECT SUM(b.x) AS t, SUM(a.x) AS s FROM b JOIN a ON a.item = b.k WHERE b.x > 48        | [[1980, 20]]",
            // a key computed from such a column, of either
            "SELECT EXTRACT(YEAR FROM a.day) AS y, SUM(b.x) AS t FROM a JOIN b ON a.item = b.k GROUP BY EXTRACT(YEAR FROM a.day) ORDER BY y | [[2020, 15300], [2021, 10200]]",
            "SELECT EXTRACT(YEAR FROM b.day) AS y, SUM(a.x) AS t FROM a JOIN b ON a.item = b.k GROUP BY EXTRACT(YEAR FROM b.day) ORDER BY y | [[2022, 500]]",
            // the same table twice, and another: three columns called x
            "SELECT SUM(p.x) AS p, SUM(q.x) AS q, COUNT(a.x) AS n FROM a JOIN b p ON a.item = p.k JOIN b q ON a.item = q.k WHERE q.x > 10 | [[24400, 24400, 400]]"})
    void everyColumnIsItsOwnTables(String query, String rows) throws Exception {
        Result r = sql.query(query);
        assertTrue(sql.report().whole(), () -> "jitSQL did not run it: " + sql.report().refused());
        assertEquals(rows, Arrays.deepToString(r.rows().toArray()), query);
    }
}
