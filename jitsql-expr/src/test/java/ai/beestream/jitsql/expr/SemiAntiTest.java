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
package ai.beestream.jitsql.expr;

import static ai.beestream.jitsql.expr.Expr.col;
import static ai.beestream.jitsql.expr.Expr.lt;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.junit.jupiter.api.Test;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.WireType;

class SemiAntiTest {
    final Column key = AggregateKernelTest.num("o_custkey", SqlType.INTEGER, 1, 1000);
    final Column date = AggregateKernelTest.num("o_orderdate", SqlType.DATE, 8000, 10000);
    final Column present = new Column("customer", "$present_c_custkey", SqlType.INTEGER, WireType.I8, 0, 1, null);

    @Test
    void antiPassesRowsOutOfRangeOrNotStored() {
        // The build's keys span [10, 500]: keys outside it have no match and pass.
        Inputs in = Inputs.builder().row(key).row(date).probe("o_custkey", 10, 500, present, 0, List.of(), true).build();
        Inputs.Gate g = in.gate(in.codegen(), lt(col("o_orderdate"), Expr.date("1995-01-01")));
        assertEquals("if (((c1.get(row) < 9131))) {\n"
                + "if (!(((c0.get(row) >= 10) && (c0.get(row) <= 500)) && (c2.get((c0.get(row) - 10)) != 0))) {\n", g.open());
        assertEquals("}\n}\n", g.close());
    }

    @Test
    void antiBringsInNoColumns() {
        assertThrows(IllegalArgumentException.class,
                () -> Inputs.builder().row(key).probe("o_custkey", 1, 1000, present, 0, List.of(date), true));
    }
}
