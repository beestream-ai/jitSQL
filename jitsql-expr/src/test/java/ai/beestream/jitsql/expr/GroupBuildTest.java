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
import static ai.beestream.jitsql.expr.JoinKernelTest.compiles;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;

import org.junit.jupiter.api.Test;

import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.columnar.SqlType;

/** The per-key builds without atomics: MIN, MIXED and COUNT(DISTINCT). */
class GroupBuildTest {
    final Column part = num("ps_partkey", SqlType.INTEGER, 1, 2000);
    final Column supp = num("ps_suppkey", SqlType.INTEGER, 1, 100);
    final Column cost = num("ps_supplycost", SqlType.decimal(2), 100, 100000);
    final Column brand = strCol("p_brand", "Brand#11", "Brand#12", "Brand#45");
    final Column size = num("p_size", SqlType.INTEGER, 1, 50);

    Inputs rows(Column... cols) {
        Inputs.Builder b = Inputs.builder();
        for (Column c : cols) {
            b.row(c);
        }
        return b.build();
    }

    @Test
    void minLowersTheStoredValueAndChecksForRowsBelowIt() {
        MinKernel k = new MinKernel(rows(part, cost), null, "ps_partkey", "ps_supplycost");
        assertEquals(1, k.lo);
        assertEquals(2000, k.keys);
        assertTrue(k.round.source.contains("if (x < rep.get(k)) {"), k.round.source);
        assertTrue(k.check.source.contains("ctx.atomicAdd(flags, 0, 1);"), k.check.source);
        compiles(k.round);
        compiles(k.check);
    }

    @Test
    void mixedFlagsRowsThatDifferFromTheStoredValue() {
        MixedKernel k = new MixedKernel(rows(part, supp), null, "ps_partkey", "ps_suppkey");
        assertTrue(k.claim.source.contains("rep.set(k, x);"), k.claim.source);
        assertTrue(k.mark.source.contains("if (rep.get(k) != x) {"), k.mark.source);
        compiles(k.claim);
        compiles(k.mark);
    }

    @Test
    void distinctPacksGroupAndValueAndCountsEachPairOnce() {
        DistinctKernel k = new DistinctKernel(rows(brand, size, supp), null, List.of(brand, size), "ps_suppkey", 12);
        assertEquals(3 * 50, k.groupCount);
        assertTrue(k.count.source.contains("ctx.atomicAdd(cnt, (int) (key / 100L), 1L);"), k.count.source);
        assertEquals(2, k.groupValue(1 * 50 + 1, 0) + 1);
        assertEquals(2, k.groupValue(1 * 50 + 1, 1));
        compiles(k.claim);
        compiles(k.verify);
        compiles(k.unplaced);
        compiles(k.count);
    }

    @Test
    void distinctRefusesManyGroups() {
        Column wide = num("o_orderkey", SqlType.INTEGER, 1, 60_000_000);
        assertThrows(UnsupportedOperationException.class, () -> new DistinctKernel(rows(wide, supp), null, List.of(wide), "ps_suppkey", 12));
    }
}
