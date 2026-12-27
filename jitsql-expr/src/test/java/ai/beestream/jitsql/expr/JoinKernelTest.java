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

import static ai.beestream.jitsql.expr.AggregateKernelTest.num;
import static ai.beestream.jitsql.expr.AggregateKernelTest.strCol;
import static ai.beestream.jitsql.expr.Expr.col;
import static ai.beestream.jitsql.expr.Expr.date;
import static ai.beestream.jitsql.expr.Expr.eq;
import static ai.beestream.jitsql.expr.Expr.gt;
import static ai.beestream.jitsql.expr.Expr.lit;
import static ai.beestream.jitsql.expr.Expr.lt;
import static ai.beestream.jitsql.expr.Expr.mul;
import static ai.beestream.jitsql.expr.Expr.or;
import static ai.beestream.jitsql.expr.Expr.str;
import static ai.beestream.jitsql.expr.Expr.sub;
import static ai.beestream.jitsql.expr.Expr.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.WireType;

class JoinKernelTest {
    final Column orderKey = num("l_orderkey", SqlType.INTEGER, 1, 60_000_000);
    final Column shipdate = num("l_shipdate", SqlType.DATE, 8000, 10600);
    final Column price = num("l_extendedprice", SqlType.decimal(2), 90000, 10494950);
    final Column disc = num("l_discount", SqlType.decimal(2), 0, 10);
    final Column oKey = num("o_orderkey", SqlType.INTEGER, 1, 60_000_000);
    final Column oCust = num("o_custkey", SqlType.INTEGER, 1, 1_500_000);
    final Column oDate = num("o_orderdate", SqlType.DATE, 8000, 10600);
    final Column oPrio = num("o_shippriority", SqlType.INTEGER, 0, 0);
    final Column cKey = num("c_custkey", SqlType.INTEGER, 1, 1_500_000);
    final Column segment = strCol("c_mktsegment", "AUTOMOBILE", "BUILDING", "MACHINERY");

    static void compiles(Generated g) {
        assertNotNull(KernelCompiler.compile(AggregateKernel.PACKAGE + "." + g.className, g.source), g.source);
    }

    @Test
    void q3Pipelines() {
        // customer: presence only, so a byte array of its own.
        BuildKernel cust = new BuildKernel(Inputs.rows(List.of(cKey, segment)), eq(col("c_mktsegment"), str("BUILDING")), "c_custkey", 1, 1_500_000, List.of());
        assertEquals(-1, cust.sentinelColumn);
        compiles(cust.kernel);
        Column present = new Column("customer", "$present_c_custkey", SqlType.INTEGER, WireType.I8, 0, 1, null);

        // orders: probes customer; the order date marks stored keys.
        Inputs oin = Inputs.builder().row(oKey).row(oCust).row(oDate).row(oPrio).probe("o_custkey", 1, 1_500_000, present, 0, List.of()).build();
        BuildKernel ord = new BuildKernel(oin, lt(col("o_orderdate"), date("1995-03-15")), "o_orderkey", 1, 60_000_000, List.of(oDate, oPrio));
        assertEquals(0, ord.sentinelColumn);
        assertEquals(Short.MIN_VALUE, ord.absent());
        assertTrue(ord.kernel.source.contains("int j0 = (c1.get(row) - 1);") && ord.kernel.source.contains("int v4 = c4.get(j0);")
                && ord.kernel.source.contains("(v4 != 0)"), ord.kernel.source);
        compiles(ord.kernel);

        // lineitem: the date filter before the join lookup, then sums per order key.
        Inputs lin = Inputs.builder().row(orderKey).row(shipdate).row(price).row(disc)
                .probe("l_orderkey", 1, 60_000_000, oDate, Short.MIN_VALUE, List.of(oDate, oPrio)).build();
        KeyedAggregateKernel k = new KeyedAggregateKernel(lin, gt(col("l_shipdate"), date("1995-03-15")), "l_orderkey",
                List.of(mul(col("l_extendedprice"), sub(lit(1), col("l_discount")))), false);
        assertEquals(0, k.presenceSlot());
        String s = k.kernel.source;
        assertTrue(s.indexOf("c1.get(row) > 9204") < s.indexOf("int v4 = c4.get(j0);") && s.contains("(v4 != -32768)"), s);
        // The other joined column is read only for rows that find a match.
        assertTrue(s.indexOf("(v4 != -32768)") < s.indexOf("int v5 = c5.get(j0);"), s);
        compiles(k.kernel);

        TopNKernel top = new TopNKernel(1, 1, 0, List.of(oDate, oPrio), List.of(0L, 0L),
                List.of(new TopNKernel.Order(3, true), new TopNKernel.Order(1, false)), 10);
        assertEquals(4, top.values);
        compiles(top.kernel);
    }

    @Test
    void q12Probe() {
        Column mode = strCol("l_shipmode", "MAIL", "SHIP", "AIR", "RAIL");
        Column prio = new Column("orders", "o_orderpriority", SqlType.STRING, WireType.I8, 0, 4, strCol("x", "1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW").dictionary());
        Inputs lin = Inputs.builder().row(orderKey).row(mode).probe("l_orderkey", 1, 60_000_000, prio, -128, List.of(prio)).build();
        Expr high = or(eq(col("o_orderpriority"), str("1-URGENT")), eq(col("o_orderpriority"), str("2-HIGH")));
        AggregateKernel k = AggregateKernel.generate(new AggregateKernel.Spec(lin, Expr.in(col("l_shipmode"), str("MAIL"), str("SHIP")), List.of(mode),
                List.of(when(high, lit(1), lit(0)))));
        // The IN list leaves two of the four modes: two groups of three slots, kept in registers.
        assertEquals(AggregateKernel.Variant.REGISTERS, k.variant);
        assertEquals(2, k.groups);
        // Codes are in string order (AIR, MAIL, RAIL, SHIP), so SHIP is 3.
        assertEquals(3, k.keyValues(1)[0]);
        assertNotNull(KernelCompiler.compile(AggregateKernel.PACKAGE + "." + k.className, k.source), k.source);
    }
}
