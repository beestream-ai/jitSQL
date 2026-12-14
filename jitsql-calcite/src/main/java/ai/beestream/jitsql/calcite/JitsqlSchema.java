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
package ai.beestream.jitsql.calcite;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.calcite.DataContext;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.Statistic;
import org.apache.calcite.schema.Statistics;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.type.SqlTypeName;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.runtime.Engine;

/**
 * The tables of a jitSQL {@link Catalog} as a Calcite schema: one table per Parquet folder under the engine's
 * data directory, typed from the catalog. Calcite reads a table itself, row by row, only for the parts of a
 * query that jitSQL does not run.
 */
public final class JitsqlSchema extends AbstractSchema {
    private final Map<String, Table> tables = new LinkedHashMap<>();

    public JitsqlSchema(Catalog catalog, List<String> tableNames, Path data, Engine engine) {
        for (String name : tableNames) {
            TableDef def = catalog.table(name);
            tables.put(name, new ParquetScan(def, data.resolve(name), engine.table(name).rows()));
        }
    }

    @Override
    protected Map<String, Table> getTableMap() {
        return tables;
    }

    /** The Calcite type of a jitSQL column type. */
    static RelDataType type(RelDataTypeFactory f, SqlType t) {
        RelDataType r = switch (t.kind()) {
            case INTEGER -> f.createSqlType(SqlTypeName.INTEGER);
            case DATE -> f.createSqlType(SqlTypeName.DATE);
            case DECIMAL -> f.createSqlType(SqlTypeName.DECIMAL, 18, t.scale());
            case STRING -> f.createSqlType(SqlTypeName.VARCHAR);
        };
        return f.createTypeWithNullability(r, true);
    }

    /** A table read row by row from its Parquet files: Calcite's own path for what jitSQL does not run. */
    static final class ParquetScan extends AbstractTable implements ScannableTable {
        final TableDef def;
        private final Path dir;
        private final long rows;

        ParquetScan(TableDef def, Path dir, long rows) {
            this.def = def;
            this.dir = dir;
            this.rows = rows;
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory f) {
            RelDataTypeFactory.Builder b = f.builder();
            for (TableDef.ColumnDef c : def.columns()) {
                b.add(c.name(), type(f, c.type()));
            }
            return b.build();
        }

        @Override
        public Statistic getStatistic() {
            return Statistics.of(rows, List.of());
        }

        @Override
        public Enumerable<Object[]> scan(DataContext root) {
            List<Object[]> out = new ArrayList<>();
            ParquetRows.read(def, dir, out::add);
            return Linq4j.asEnumerable(out);
        }

    }
}
