package ai.beestream.jitexec.runtime;

import static ai.beestream.jitexec.expr.Expr.and;
import static ai.beestream.jitexec.expr.Expr.coalesce;
import static ai.beestream.jitexec.expr.Expr.col;
import static ai.beestream.jitexec.expr.Expr.date;
import static ai.beestream.jitexec.expr.Expr.eq;
import static ai.beestream.jitexec.expr.Expr.gt;
import static ai.beestream.jitexec.expr.Expr.in;
import static ai.beestream.jitexec.expr.Expr.isNotNull;
import static ai.beestream.jitexec.expr.Expr.isNull;
import static ai.beestream.jitexec.expr.Expr.lit;
import static ai.beestream.jitexec.expr.Expr.lt;
import static ai.beestream.jitexec.expr.Expr.ne;
import static ai.beestream.jitexec.expr.Expr.not;
import static ai.beestream.jitexec.expr.Expr.or;
import static ai.beestream.jitexec.expr.Expr.str;
import static ai.beestream.jitexec.expr.Expr.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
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

import ai.beestream.jitexec.columnar.Catalog;
import ai.beestream.jitexec.columnar.SqlType;
import ai.beestream.jitexec.columnar.TableDef;

/**
 * Queries over Parquet files with NULLs (written by {@code resources/nulls/generate.py}), checked against
 * DuckDB's answers on the CPU.
 */
class NullsTest {
    static Path dir;
    static Engine engine;

    @BeforeAll
    static void open() throws URISyntaxException {
        dir = Path.of(NullsTest.class.getResource("/nulls").toURI());
        Catalog catalog = new Catalog()
                .add(TableDef.table("t").col("k", SqlType.INTEGER).col("g", SqlType.INTEGER).col("x", SqlType.decimal(2)).col("s", SqlType.STRING)
                        .col("d", SqlType.DATE).col("fk", SqlType.INTEGER).build())
                .add(TableDef.table("t2").col("k2", SqlType.INTEGER).col("g2", SqlType.INTEGER).col("x2", SqlType.decimal(2)).col("s2", SqlType.STRING)
                        .col("d2", SqlType.DATE).col("fk2", SqlType.INTEGER).build())
                .add(TableDef.table("u").col("uk", SqlType.INTEGER).col("uv", SqlType.decimal(2)).col("un", SqlType.STRING).build());
        engine = new Engine(catalog, dir, Options.defaults());
    }

    @AfterAll
    static void close() {
        engine.close();
    }

    enum Q {
        GROUPS, FILTER, NOT, ISNULL, JOIN, ANTI, SEMI, COALESCE, IN, STRINGS, V2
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
            case V2 -> PlanNode.scan("t2").filter(ne(col("s2"), str("c"))).aggregate(List.of("g2"), Agg.count("n"), Agg.sum("sx", col("x2"))).orderBy("g2");
        };
    }

    @ParameterizedTest
    @EnumSource(Q.class)
    void matchesDuckDb(Q q) throws IOException {
        Result r = engine.prepare(plan(q), Engine.Mode.CPU_RESIDENT).execute();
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
