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
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import java.util.List;

import org.junit.jupiter.api.Test;

class SinglesTest {
    final PlanNode.Aggregate agg = (PlanNode.Aggregate) PlanNode.scan("partsupp").aggregate(List.of("ps_partkey"), Agg.single("supplier", col("ps_suppkey")));

    @Test
    void rewritesIntoSumsAndACountOverAMixedBuild() {
        PlanNode.Aggregate r = (PlanNode.Aggregate) Singles.rewrite(agg);
        assertEquals(PlanNode.JoinType.INNER, ((PlanNode.Join) r.input()).type());
        assertEquals(List.of("$sum_supplier", "$mixed_rows_supplier", "$n_supplier"), r.aggs().stream().map(Agg::name).toList());
        assertEquals(agg, Singles.find(PlanNode.scan("partsupp").aggregate(List.of("ps_partkey"), Agg.single("supplier", col("ps_suppkey")))));
    }

    @Test
    void finishesGroupsWithOneValue() {
        Result in = new Result(List.of("ps_partkey", "$sum_supplier", "$mixed_rows_supplier", "$n_supplier"),
                List.<Object[]>of(new Object[] {7L, new BigDecimal(84), BigDecimal.ZERO, 2L}));
        Result out = Singles.finish(agg, in);
        assertEquals(List.of("ps_partkey", "supplier"), out.columns());
        assertArrayEquals(new Object[] {7L, 42L}, out.rows().get(0));
    }

    @Test
    void failsOnAGroupWithTwoValues() {
        Result in = new Result(List.of("ps_partkey", "$sum_supplier", "$mixed_rows_supplier", "$n_supplier"),
                List.<Object[]>of(new Object[] {7L, new BigDecimal(84), BigDecimal.ONE, 2L}));
        assertThrows(IllegalStateException.class, () -> Singles.finish(agg, in));
    }
}
