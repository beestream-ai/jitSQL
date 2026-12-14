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

import java.math.BigDecimal;
import java.util.List;

import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.parquet.TableSource;

/**
 * A {@link TableSource} over Arrow record batches: each batch is one split, and each column of the table is the
 * batch's vector of the same name. Integers come from any Arrow integer vector, dates from {@code DateDayVector},
 * decimals from {@code DecimalVector} (each value must be exact at the declared scale) and strings from
 * {@code VarCharVector} or {@code LargeVarCharVector}. The batches are read, not copied: keep them open and
 * unchanged while the engine uses the table.
 */
public final class ArrowSource implements TableSource {
    private final TableDef def;
    private final List<VectorSchemaRoot> batches;

    public ArrowSource(TableDef def, List<VectorSchemaRoot> batches) {
        this.def = def;
        this.batches = List.copyOf(batches);
        for (int b = 0; b < this.batches.size(); b++) {
            for (var c : def.columns()) {
                if (this.batches.get(b).getVector(c.name()) == null) {
                    throw new IllegalArgumentException("batch " + b + " has no vector " + c.name() + " for " + def.name());
                }
            }
        }
    }

    @Override
    public TableDef def() {
        return def;
    }

    @Override
    public int[] splits() {
        int[] out = new int[batches.size()];
        for (int i = 0; i < out.length; i++) {
            out[i] = batches.get(i).getRowCount();
        }
        return out;
    }

    private FieldVector vector(int split, String column) {
        return batches.get(split).getVector(column);
    }

    @Override
    public void readLongs(int split, String column, long[] dst, boolean[] nulls) {
        FieldVector v = vector(split, column);
        int n = batches.get(split).getRowCount();
        int scale = def.column(column).type().scale();
        for (int i = 0; i < n; i++) {
            if (v.isNull(i)) {
                nulls[i] = true;
                continue;
            }
            if (v instanceof DateDayVector d) {
                dst[i] = d.get(i);
            } else if (v instanceof BaseIntVector b) {
                dst[i] = b.getValueAsLong(i);
            } else if (v instanceof DecimalVector d) {
                BigDecimal x = d.getObject(i);
                try {
                    dst[i] = x.setScale(scale).unscaledValue().longValueExact();
                } catch (ArithmeticException e) {
                    throw new IllegalStateException(def.name() + "." + column + " value " + x + " is not exact at scale " + scale + " or does not fit 64 bits");
                }
            } else {
                throw new UnsupportedOperationException(def.name() + "." + column + " is a " + v.getClass().getSimpleName() + ", not an integer, date or decimal vector");
            }
        }
    }

    @Override
    public void readStrings(int split, String column, String[] dst) {
        FieldVector v = vector(split, column);
        if (!(v instanceof VarCharVector) && !(v instanceof LargeVarCharVector)) {
            throw new UnsupportedOperationException(def.name() + "." + column + " is a " + v.getClass().getSimpleName() + ", not a string vector");
        }
        int n = batches.get(split).getRowCount();
        for (int i = 0; i < n; i++) {
            Object o = v.getObject(i);
            dst[i] = o == null ? null : o.toString();
        }
    }
}
