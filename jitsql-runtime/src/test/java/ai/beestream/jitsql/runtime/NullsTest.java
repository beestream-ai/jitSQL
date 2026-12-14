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

import static ai.beestream.jitsql.expr.Expr.and;
import static ai.beestream.jitsql.expr.Expr.coalesce;
import static ai.beestream.jitsql.expr.Expr.col;
import static ai.beestream.jitsql.expr.Expr.date;
import static ai.beestream.jitsql.expr.Expr.eq;
import static ai.beestream.jitsql.expr.Expr.gt;
import static ai.beestream.jitsql.expr.Expr.in;
import static ai.beestream.jitsql.expr.Expr.isNotNull;
import static ai.beestream.jitsql.expr.Expr.isNull;
import static ai.beestream.jitsql.expr.Expr.lit;
import static ai.beestream.jitsql.expr.Expr.lt;
import static ai.beestream.jitsql.expr.Expr.ne;
import static ai.beestream.jitsql.expr.Expr.not;
import static ai.beestream.jitsql.expr.Expr.or;
import static ai.beestream.jitsql.expr.Expr.str;
import static ai.beestream.jitsql.expr.Expr.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.parquet.MemorySource;
import ai.beestream.jitsql.parquet.ParquetTable;

/**
 * Queries over Parquet files with NULLs (written by {@code resources/nulls/generate.py}), checked against
 * DuckDB's answers on the CPU.
 */
class NullsTest {
    static Path dir;
    static Engine engine;
    /** The same tables copied into memory and read through a {@link ai.beestream.jitsql.parquet.TableSource}, in splits of 7 rows. */
    static Engine memory;

    @BeforeAll
    static void open() throws URISyntaxException {
        dir = Path.of(NullsTest.class.getResource("/nulls").toURI());
        Catalog catalog = new Catalog()
                .add(TableDef.table("t").col("k", SqlType.INTEGER).col("g", SqlType.INTEGER).col("x", SqlType.decimal(2)).col("s", SqlType.STRING)
                        .col("d", SqlType.DATE).col("fk", SqlType.INTEGER).build())
                .add(TableDef.table("t2").col("k2", SqlType.INTEGER).col("g2", SqlType.INTEGER).col("x2", SqlType.decimal(2)).col("s2", SqlType.STRING)
                        .col("d2", SqlType.DATE).col("fk2", SqlType.INTEGER).build())
                .add(TableDef.table("u").col("uk", SqlType.INTEGER).col("uv", SqlType.decimal(2)).col("un", SqlType.STRING).build())
                .add(TableDef.table("w").col("wk", SqlType.INTEGER).col("wg", SqlType.INTEGER).col("wb", SqlType.INTEGER).build());
        engine = new Engine(catalog, dir, Options.defaults());
        memory = new Engine(catalog, null, Options.defaults());
        for (TableDef t : catalog.tables()) {
            if (t.name().equals("t2")) {
                // Parquet v2 pages with DELTA encodings, which only the scans read: V2 is about the files.
                continue;
            }
            memory.register(MemorySource.copyOf(ParquetTable.open(t, dir.resolve(t.name())), 7));
        }
    }

    @AfterAll
    static void close() {
        engine.close();
        memory.close();
    }

    enum Q {
        GROUPS, FILTER, NOT, ISNULL, JOIN, ANTI, SEMI, COALESCE, IN, STRINGS, V2,
        /** An integer column with NULLs whose values reach the 32-bit maximum, so NULL is 2^31. */
        BIG, BIGFILTER
    }

    static PlanNode plan(Q q) {
        PlanNode t = PlanNode.scan("t");
        PlanNode u = PlanNode.scan("u");
        return switch (q) {
            case GROUPS -> t.aggregate(List.of("g"), Agg.count("n"), Agg.count("nx", col("x")), Agg.sum("sx", col("x")), Agg.avg("ax", col("x"))).orderBy("g");
            case FILTER -> t.filter(and(gt(col("x"), lit(50)), eq(col("s"), str("a")))).aggregate(List.of(), Agg.count("n"), Agg.sum("sx", col("x")));
            case NOT -> t.filter(not(gt(col("x"), lit(50)))).aggregate(List.of(), Agg.count("n"));
            case ISNULL -> t.filter(or(isNull(col("s")), and(isNotNull(col("d")), lt(col("d"), date("2020-06-01"))))).aggregate(List.of(), Agg.count("n"));
            case JOIN -> t.join(u, "fk", "uk").aggregate(List.of(), Agg.count("n"), Agg.sum("sx", col("x")), Agg.sum("su", col("uv")));
            case ANTI -> t.antiJoin(u, "fk", "uk").aggregate(List.of(), Agg.count("n"));
            case SEMI -> t.semiJoin(u, "fk", "uk").aggregate(List.of(), Agg.count("n"));
            case COALESCE -> t.aggregate(List.of(), Agg.sum("sx", coalesce(col("x"), lit(0))), Agg.sum("nulls", when(isNull(col("x")), lit(1), lit(0))));
            case IN -> t.filter(or(in(col("s"), str("a"), str("b")), isNull(col("x")))).aggregate(List.of(), Agg.count("n"));
            case STRINGS -> t.aggregate(List.of("s"), Agg.count("n"), Agg.sum("sx", col("x"))).orderBy("s");
            case BIG -> PlanNode.scan("w").aggregate(List.of("wg"), Agg.count("n"), Agg.count("nb", col("wb")), Agg.sum("sb", col("wb"))).orderBy("wg");
            case BIGFILTER -> PlanNode.scan("w").filter(or(isNull(col("wb")), eq(col("wb"), lit(2147483647))))
                    .aggregate(List.of(), Agg.count("n"), Agg.sum("nulls", when(isNull(col("wb")), lit(1), lit(0))));
            case V2 -> PlanNode.scan("t2").filter(ne(col("s2"), str("c"))).aggregate(List.of("g2"), Agg.count("n"), Agg.sum("sx", col("x2"))).orderBy("g2");
        };
    }

    @ParameterizedTest
    @EnumSource(Q.class)
    void matchesDuckDb(Q q) throws IOException {
        check(q, Engine.Mode.CPU_RESIDENT);
    }

    /** Every query over the tables in memory, in both CPU modes. */
    @ParameterizedTest
    @EnumSource(value = Q.class, mode = EnumSource.Mode.EXCLUDE, names = "V2")
    void matchesDuckDbFromMemory(Q q) throws IOException {
        check(memory, q, Engine.Mode.CPU_RESIDENT);
        check(memory, q, Engine.Mode.CPU);
    }

    /** The NULL of 2^31 on the path that reads the files on every run, filter columns first. */
    @ParameterizedTest
    @EnumSource(value = Q.class, names = {"BIG", "BIGFILTER"})
    void matchesDuckDbFromFiles(Q q) throws IOException {
        check(q, Engine.Mode.CPU);
    }

    /** Each execution of a prepared plan runs it again, rather than return an earlier result. */
    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"CPU", "CPU_RESIDENT"})
    void executingAgainRunsAgain(Engine.Mode mode) {
        PlanNode once = PlanNode.scan("t").aggregate(List.of("g"), Agg.count("n"), Agg.sum("sx", col("x")));
        PlanNode twice = PlanNode.unionAll(once, once);
        for (PlanNode p : List.of(once, twice)) {
            Query query = engine.prepare(p, mode);
            Result a = query.execute();
            Result b = query.execute();
            assertNotSame(a, b, p == once ? "plan without a repeated part" : "plan with a repeated part");
            assertEquals(a.rows().size(), b.rows().size());
        }
    }

    private static void check(Q q, Engine.Mode mode) throws IOException {
        check(engine, q, mode);
    }

    private static void check(Engine engine, Q q, Engine.Mode mode) throws IOException {
        Result r = engine.prepare(plan(q), mode).execute();
        List<String> lines = Files.readAllLines(dir.resolve("answers/" + q.name().toLowerCase() + ".csv"));
        assertEquals(lines.size() - 1, r.rows().size(), "rows");
        for (int i = 0; i < r.rows().size(); i++) {
            String[] want = lines.get(i + 1).split(",", -1);
            Object[] got = r.rows().get(i);
            assertEquals(want.length, got.length, "columns");
            for (int k = 0; k < got.length; k++) {
                String where = q + " row " + i + " column " + r.columns().get(k);
                if (want[k].isEmpty()) {
                    assertNull(got[k], where);
                } else if (got[k] == null) {
                    fail(where + ": NULL, want " + want[k]);
                } else if (got[k] instanceof Number n) {
                    double g = n instanceof BigDecimal b ? b.doubleValue() : n.doubleValue();
                    assertEquals(Double.parseDouble(want[k]), g, 1e-9 * Math.max(1, Math.abs(g)), where);
                } else {
                    assertEquals(want[k], String.valueOf(got[k]), where);
                }
            }
        }
    }
}
