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
package ai.beestream.jitsql.arrow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import ai.beestream.jitsql.runtime.Result;

class ArrowResultsTest {
    @Test
    void columnsTakeTheTypesOfTheirValues() {
        Result r = new Result(List.of("flag", "n", "sum", "avg", "day", "none", "mixed"), List.of(
                new Object[] {"A", 3L, new BigDecimal("12.50"), 4.25, LocalDate.of(1998, 9, 2), null, 7L},
                new Object[] {null, null, new BigDecimal("3.125"), null, null, null, new BigDecimal("1.5")},
                new Object[] {"Ñ", 5L, null, 1.0, LocalDate.of(1970, 1, 1), null, 2L}));
        try (BufferAllocator a = new RootAllocator(); VectorSchemaRoot root = ArrowResults.toArrow(r, a)) {
            assertEquals(3, root.getRowCount());
            VarCharVector flag = (VarCharVector) root.getVector("flag");
            assertEquals("A", flag.getObject(0).toString());
            assertTrue(flag.isNull(1));
            assertEquals("Ñ", flag.getObject(2).toString());
            BigIntVector n = (BigIntVector) root.getVector("n");
            assertEquals(3L, n.get(0));
            assertTrue(n.isNull(1));
            DecimalVector sum = (DecimalVector) root.getVector("sum");
            assertEquals(3, sum.getScale());
            assertEquals(new BigDecimal("12.500"), sum.getObject(0));
            assertEquals(new BigDecimal("3.125"), sum.getObject(1));
            assertNull(sum.getObject(2));
            Float8Vector avg = (Float8Vector) root.getVector("avg");
            assertEquals(4.25, avg.get(0));
            DateDayVector day = (DateDayVector) root.getVector("day");
            assertEquals(LocalDate.of(1998, 9, 2).toEpochDay(), day.get(0));
            assertEquals(0, day.get(2));
            assertTrue(root.getVector("none") instanceof VarCharVector);
            DecimalVector mixed = (DecimalVector) root.getVector("mixed");
            assertEquals(new BigDecimal("7.0"), mixed.getObject(0));
            assertEquals(new BigDecimal("1.5"), mixed.getObject(1));
        }
    }

    @Test
    void emptyResultHasNoRows() {
        try (BufferAllocator a = new RootAllocator();
             VectorSchemaRoot root = ArrowResults.toArrow(new Result(List.of("x"), List.of()), a)) {
            assertEquals(0, root.getRowCount());
            assertEquals(1, root.getFieldVectors().size());
        }
    }

    @Test
    void refusesStringsMixedWithNumbers() {
        Result r = new Result(List.of("x"), List.of(new Object[] {"a"}, new Object[] {1L}));
        try (BufferAllocator a = new RootAllocator()) {
            assertThrows(IllegalArgumentException.class, () -> ArrowResults.toArrow(r, a));
            assertEquals(0, a.getAllocatedMemory());
        }
    }
}
