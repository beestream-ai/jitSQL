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

import static ai.beestream.jitsql.expr.Expr.and;
import static ai.beestream.jitsql.expr.Expr.between;
import static ai.beestream.jitsql.expr.Expr.col;
import static ai.beestream.jitsql.expr.Expr.date;
import static ai.beestream.jitsql.expr.Expr.dec;
import static ai.beestream.jitsql.expr.Expr.eq;
import static ai.beestream.jitsql.expr.Expr.ge;
import static ai.beestream.jitsql.expr.Expr.in;
import static ai.beestream.jitsql.expr.Expr.le;
import static ai.beestream.jitsql.expr.Expr.lit;
import static ai.beestream.jitsql.expr.Expr.lt;
import static ai.beestream.jitsql.expr.Expr.mul;
import static ai.beestream.jitsql.expr.Expr.str;
import static ai.beestream.jitsql.expr.Expr.sub;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.Dictionary;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.WireType;

class AggregateKernelTest {
    static Column num(String name, SqlType t, long lo, long hi) {
        return new Column("lineitem", name, t, WireType.narrowest(lo, hi), lo, hi, null);
    }

    static Column strCol(String name, String... values) {
        Dictionary d = new Dictionary();
        for (String v : values) {
            d.add(v);
        }
        d.freeze();
        return new Column("lineitem", name, SqlType.STRING, WireType.narrowest(0, values.length - 1), 0, values.length - 1, d);
    }

    final Column shipdate = num("l_shipdate", SqlType.DATE, 8000, 10600);
    final Column qty = num("l_quantity", SqlType.decimal(0), 1, 50);
    final Column price = num("l_extendedprice", SqlType.decimal(2), 90000, 10494950);
    final Column disc = num("l_discount", SqlType.decimal(2), 0, 10);
    final Column tax = num("l_tax", SqlType.decimal(2), 0, 8);
    final Column flag = strCol("l_returnflag", "N", "R", "A");
    final Column status = strCol("l_linestatus", "O", "F");

    @Test
    void q1UsesLocalMemoryAndExactScales() {
        var discPrice = mul(col("l_extendedprice"), sub(lit(1), col("l_discount")));
        var spec = new AggregateKernel.Spec(List.of(shipdate, qty, price, disc, tax, flag, status), le(col("l_shipdate"), date("1998-09-02")),
                List.of(flag, status), List.of(col("l_quantity"), col("l_extendedprice"), discPrice,
                        mul(discPrice, Expr.add(lit(1), col("l_tax"))), col("l_discount")));
        AggregateKernel k = AggregateKernel.generate(spec);
        assertEquals(6, k.groups);
        assertEquals(36, k.slots);
        assertEquals(AggregateKernel.Variant.SHARED, k.variant);
        assertEquals(128, k.local);
        // quantity 0, price 2, price * (1 - disc) 4, times (1 + tax) 6, discount 2
        assertEquals(List.of(0, 2, 4, 6, 2), java.util.Arrays.stream(k.sumScales).boxed().toList());
        assertTrue(k.source.contains("(1 * 100)") && k.source.contains("((long) "), k.source);
        assertTrue(k.safeRows >= (1 << 25), "rows per chunk " + k.safeRows);
        assertNotNull(KernelCompiler.compile(AggregateKernel.PACKAGE + "." + k.className, k.source));
        // group of (A, F) is codes (2, 1): 2 * 2 + 1
        assertEquals(List.of(2L, 1L), java.util.Arrays.stream(k.keyValues(5)).boxed().toList());

        // A device with 48 KB or more keeps 128 threads; one with 32 KB (Apple GPUs) halves the work-group.
        assertEquals(128, AggregateKernel.generate(spec, 96 * 1024).local);
        AggregateKernel small = AggregateKernel.generate(spec, 32 * 1024);
        assertEquals(AggregateKernel.Variant.SHARED, small.variant);
        assertEquals(64, small.local);
        assertTrue(small.source.contains("allocateLongLocalArray(" + 36 * 64 + ")"), small.source);
        assertEquals(AggregateKernel.Variant.GLOBAL, AggregateKernel.generate(spec, 8 * 1024).variant);
    }

    @Test
    void q6UsesRegisters() {
        var spec = new AggregateKernel.Spec(List.of(shipdate, qty, price, disc),
                and(ge(col("l_shipdate"), date("1994-01-01")), lt(col("l_shipdate"), date("1995-01-01")),
                        between(col("l_discount"), dec("0.05"), dec("0.07")), lt(col("l_quantity"), lit(24))),
                List.of(), List.of(mul(col("l_extendedprice"), col("l_discount"))));
        AggregateKernel k = AggregateKernel.generate(spec);
        assertEquals(AggregateKernel.Variant.REGISTERS, k.variant);
        assertTrue(k.source.contains("int r3 = c3.get(row);") && k.source.contains("(r3 >= 5)"), k.source);
        assertNotNull(KernelCompiler.compile(AggregateKernel.PACKAGE + "." + k.className, k.source));
    }

    @Test
    void stringsCompareThroughCodes() {
        Column mode = strCol("l_shipmode", "MAIL", "SHIP", "AIR");
        Codegen cg = new Codegen(List.of(mode));
        // Codes are in string order: AIR 0, MAIL 1, SHIP 2.
        assertEquals("((c0.get(row) == 1) || (c0.get(row) == 2))", cg.condition(in(col("l_shipmode"), str("MAIL"), str("SHIP"), str("TRUCK"))).src());
        assertEquals("(c0.get(row) == -1)", cg.condition(eq(col("l_shipmode"), str("RAIL"))).src());
    }

    @Test
    void refusesWhatMayOverflow() {
        Column big = num("x", SqlType.INTEGER, -(1L << 40), 1L << 40);
        Codegen cg = new Codegen(List.of(big));
        assertThrows(ArithmeticException.class, () -> cg.number(mul(col("x"), col("x"))));
    }
}
