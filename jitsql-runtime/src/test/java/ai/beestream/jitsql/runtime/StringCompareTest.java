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
import static ai.beestream.jitsql.expr.Expr.ge;
import static ai.beestream.jitsql.expr.Expr.gt;
import static ai.beestream.jitsql.expr.Expr.le;
import static ai.beestream.jitsql.expr.Expr.lt;
import static ai.beestream.jitsql.expr.Expr.str;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import java.util.function.BiFunction;
import java.util.function.IntPredicate;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.Dictionary;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.parquet.MemorySource;

/**
 * {@code <}, {@code <=}, {@code >} and {@code >=} between a string column and a literal, including literals the
 * column does not hold, non-ASCII strings and NULLs, counted against the same tests in Java.
 */
class StringCompareTest {
    static final String[] WORDS = {"apple", "Apple", "banana", "band", "ban", "", "zebra", "émigré", "zoë", "😀 smile", "�"};
    static final int ROWS = 20_000;

    @ParameterizedTest
    @EnumSource(value = Engine.Mode.class, names = {"CPU", "CPU_RESIDENT"})
    void comparesAsStrings(Engine.Mode mode) {
        String[] s = new String[ROWS];
        long[] id = new long[ROWS];
        for (int i = 0; i < ROWS; i++) {
            id[i] = i;
            s[i] = i % 13 == 0 ? null : WORDS[(i * 7) % WORDS.length];
        }
        TableDef t = TableDef.table("w").col("id", SqlType.INTEGER).col("s", SqlType.STRING).build();
        List<String> literals = List.of("apple", "b", "ban", "bana", "zz", "", "A", "é", "😀", "￿");
        List<String> ops = List.of("<", "<=", ">", ">=");
        try (Engine engine = new Engine(new Catalog().add(t), null, Options.defaults())) {
            engine.register(new MemorySource(t, 4096).longs("id", id, null).strings("s", s));
            for (String lit : literals) {
                for (String op : ops) {
                    BiFunction<Expr, Expr, Expr> f = switch (op) {
                        case "<" -> Expr::lt;
                        case "<=" -> Expr::le;
                        case ">" -> Expr::gt;
                        default -> Expr::ge;
                    };
                    IntPredicate want = c -> switch (op) {
                        case "<" -> c < 0;
                        case "<=" -> c <= 0;
                        case ">" -> c > 0;
                        default -> c >= 0;
                    };
                    long expected = 0;
                    for (String v : s) {
                        if (v != null && want.test(Dictionary.compare(v, lit))) {
                            expected++;
                        }
                    }
                    Result r = engine.prepare(PlanNode.scan("w").filter(f.apply(col("s"), str(lit))).aggregate(List.of(), Agg.count("n")), mode).execute();
                    assertEquals(expected, ((Number) r.rows().get(0)[0]).longValue(), "s " + op + " '" + lit + "'");
                    // The literal first: 'x' > s is s < 'x'.
                    Result flipped = engine.prepare(PlanNode.scan("w").filter(f.apply(str(lit), col("s"))).aggregate(List.of(), Agg.count("n")), mode).execute();
                    long flippedWant = 0;
                    for (String v : s) {
                        if (v != null && want.test(Dictionary.compare(lit, v))) {
                            flippedWant++;
                        }
                    }
                    assertEquals(flippedWant, ((Number) flipped.rows().get(0)[0]).longValue(), "'" + lit + "' " + op + " s");
                }
            }
        }
    }
}
