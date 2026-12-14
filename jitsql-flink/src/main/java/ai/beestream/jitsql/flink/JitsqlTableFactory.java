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
package ai.beestream.jitsql.flink;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;

import org.apache.flink.api.common.io.GenericInputFormat;
import org.apache.flink.api.common.io.NonParallelInput;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.core.io.GenericInputSplit;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.InputFormatProvider;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;

import ai.beestream.jitsql.calcite.ParquetRows;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;

/**
 * The {@code jitsql} connector: a jitSQL table read row by row from its Parquet files, for the parts of a query
 * Flink runs itself. Options: {@code path}, the table's directory; the columns and their types come from the
 * table's schema, which {@link JitsqlFlink} declares as jitSQL's catalog has it.
 */
public final class JitsqlTableFactory implements DynamicTableSourceFactory {
    public static final String IDENTIFIER = "jitsql";
    static final ConfigOption<String> PATH = ConfigOptions.key("path").stringType().noDefaultValue();
    static final ConfigOption<String> TABLE = ConfigOptions.key("table").stringType().noDefaultValue();

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of(PATH, TABLE);
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of();
    }

    @Override
    public DynamicTableSource createDynamicTableSource(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();
        List<String> names = new ArrayList<>();
        List<String> kinds = new ArrayList<>();
        List<Integer> scales = new ArrayList<>();
        context.getCatalogTable().getResolvedSchema().getColumns().forEach(c -> {
            names.add(c.getName());
            var t = c.getDataType().getLogicalType();
            switch (t.getTypeRoot()) {
                case INTEGER -> kinds.add("INTEGER");
                case DATE -> kinds.add("DATE");
                case DECIMAL -> kinds.add("DECIMAL");
                default -> kinds.add("STRING");
            }
            scales.add(t instanceof org.apache.flink.table.types.logical.DecimalType d ? d.getScale() : 0);
        });
        return new Source(helper.getOptions().get(TABLE), helper.getOptions().get(PATH), names, kinds, scales);
    }

    private record Source(String table, String path, List<String> names, List<String> kinds, List<Integer> scales) implements ScanTableSource {
        @Override
        public ChangelogMode getChangelogMode() {
            return ChangelogMode.insertOnly();
        }

        @Override
        public ScanRuntimeProvider getScanRuntimeProvider(ScanContext context) {
            return InputFormatProvider.of(new Rows(table, path, names, kinds, scales));
        }

        @Override
        public DynamicTableSource copy() {
            return this;
        }

        @Override
        public String asSummaryString() {
            return "jitsql " + table;
        }
    }

    /** The table's rows as Flink's internal rows, in one split. */
    static final class Rows extends GenericInputFormat<RowData> implements NonParallelInput {
        private final String table;
        private final String path;
        private final List<String> names;
        private final List<String> kinds;
        private final List<Integer> scales;
        private transient Iterator<RowData> rows;

        Rows(String table, String path, List<String> names, List<String> kinds, List<Integer> scales) {
            this.table = table;
            this.path = path;
            this.names = new ArrayList<>(names);
            this.kinds = new ArrayList<>(kinds);
            this.scales = new ArrayList<>(scales);
        }

        @Override
        public void open(GenericInputSplit split) throws IOException {
            super.open(split);
            TableDef.Builder b = TableDef.table(table);
            for (int i = 0; i < names.size(); i++) {
                SqlType t = switch (kinds.get(i)) {
                    case "INTEGER" -> SqlType.INTEGER;
                    case "DATE" -> SqlType.DATE;
                    case "DECIMAL" -> SqlType.decimal(scales.get(i));
                    default -> SqlType.STRING;
                };
                b.col(names.get(i), t);
            }
            List<RowData> out = new ArrayList<>();
            ParquetRows.read(b.build(), Path.of(path), row -> {
                GenericRowData r = new GenericRowData(row.length);
                for (int i = 0; i < row.length; i++) {
                    Object v = row[i];
                    r.setField(i, v == null ? null : switch (kinds.get(i)) {
                        case "DECIMAL" -> DecimalData.fromBigDecimal((java.math.BigDecimal) v, 18, scales.get(i));
                        case "STRING" -> StringData.fromString((String) v);
                        default -> v;
                    });
                }
                out.add(r);
            });
            rows = out.iterator();
        }

        @Override
        public boolean reachedEnd() {
            return !rows.hasNext();
        }

        @Override
        public RowData nextRecord(RowData reuse) {
            return rows.next();
        }
    }
}
