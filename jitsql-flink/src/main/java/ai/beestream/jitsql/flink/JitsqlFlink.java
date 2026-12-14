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

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalValues;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableDescriptor;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.planner.operations.PlannerQueryOperation;
import org.apache.flink.table.types.DataType;
import org.apache.flink.types.Row;

import ai.beestream.jitsql.calcite.JitsqlCalcite;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.runtime.Engine;

/**
 * jitSQL under Apache Flink's batch Table API. The engine's tables are declared in the table environment (the
 * {@code jitsql} connector reads them row by row for Flink's own operators); {@link #sqlQuery} plans a query
 * with Flink's planner. When jitSQL runs the whole plan its result comes back as a table of values; otherwise
 * jitSQL runs the largest parts of the plan it can, their results go into Flink's plan as values, and Flink runs
 * the rest.
 *
 * <pre>
 * TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
 * JitsqlFlink jit = new JitsqlFlink(env, engine, data, Engine.Mode.CPU_RESIDENT);
 * jit.sqlQuery("SELECT l_returnflag, sum(l_quantity) FROM lineitem GROUP BY l_returnflag").execute().print();
 * </pre>
 */
public final class JitsqlFlink {
    private final TableEnvironment env;
    private final Engine engine;
    private final Engine.Mode mode;
    private final Set<String> repeats = ConcurrentHashMap.newKeySet();
    private final List<String> refused = new ArrayList<>();
    private final List<String> offloaded = new ArrayList<>();
    private boolean whole;

    /** Declares each of {@code engine}'s tables in {@code env}, read from {@code data/<table>}. */
    public JitsqlFlink(TableEnvironment env, Engine engine, Path data, Engine.Mode mode) {
        this.env = env;
        this.engine = engine;
        this.mode = mode;
        for (TableDef t : engine.catalog().tables()) {
            Schema.Builder s = Schema.newBuilder();
            for (TableDef.ColumnDef c : t.columns()) {
                s.column(c.name(), switch (c.type().kind()) {
                    case INTEGER -> DataTypes.INT();
                    case DATE -> DataTypes.DATE();
                    case DECIMAL -> DataTypes.DECIMAL(18, c.type().scale());
                    case STRING -> DataTypes.STRING();
                });
            }
            env.createTemporaryTable(t.name(), TableDescriptor.forConnector(JitsqlTableFactory.IDENTIFIER)
                    .schema(s.build())
                    .option(JitsqlTableFactory.PATH, data.resolve(t.name()).toAbsolutePath().toString())
                    .option(JitsqlTableFactory.TABLE, t.name())
                    .build());
        }
    }

    /** The row count of jitSQL's table {@code name}, or -1 for another table. */
    private double rows(String name) {
        return engine.catalog().tables().stream().anyMatch(t -> t.name().equals(name)) ? engine.table(name).rows() : -1;
    }

    /** Whether jitSQL ran the last query, and why not if it did not. */
    public boolean ranWhole() {
        return whole;
    }

    public List<String> refused() {
        return List.copyOf(refused);
    }

    /** The parts of the last query's plan that jitSQL ran, when it did not run the whole plan. */
    public List<String> offloaded() {
        return List.copyOf(offloaded);
    }

    /** {@code sql} as a table: jitSQL's result when it runs the whole plan, Flink's query otherwise. */
    public Table sqlQuery(String sql) {
        refused.clear();
        offloaded.clear();
        whole = false;
        String text = sql.strip();
        if (text.endsWith(";")) {
            text = text.substring(0, text.length() - 1);
        }
        List<Operation> ops = ((TableEnvironmentImpl) env).getParser().parse(text);
        if (ops.size() == 1 && ops.get(0) instanceof PlannerQueryOperation q) {
            RelNode tree = q.getCalciteTree();
            RelNode[] rel = new RelNode[1];
            List<Object[]> rows = JitsqlCalcite.withCalciteMetadata(tree.getCluster(), () -> {
                try {
                    rel[0] = JitsqlCalcite.normalize(tree, this::rows);
                } catch (RuntimeException e) {
                    refused.add(String.valueOf(e.getMessage()));
                    return null;
                }
                return JitsqlCalcite.runWhole(engine, mode, rel[0], repeats, refused);
            });
            if (rows != null) {
                whole = true;
                return values(tree.getRowType(), rows);
            }
            if (rel[0] != null) {
                RelNode partial = JitsqlCalcite.withCalciteMetadata(tree.getCluster(), () -> offload(rel[0]));
                if (!offloaded.isEmpty()) {
                    Table t = ((TableEnvironmentImpl) env).createTable(new PlannerQueryOperation(partial, () -> sql));
                    try {
                        // Planned here, so that a plan Flink does not take falls back to its own query.
                        t.explain();
                        return t;
                    } catch (RuntimeException e) {
                        refused.add("Flink did not plan the partial query: " + e.getMessage());
                        offloaded.clear();
                    }
                }
            }
        } else {
            refused.add("not a single query");
        }
        return env.sqlQuery(text);
    }

    /** {@code n} with the largest subtrees jitSQL runs replaced by their results, as values. */
    private RelNode offload(RelNode n) {
        if (!(n instanceof TableScan) && !(n instanceof LogicalValues)) {
            List<String> why = new ArrayList<>();
            List<Object[]> rows = JitsqlCalcite.runWhole(engine, mode, n, repeats, why);
            if (rows != null) {
                try {
                    RelNode v = literals(n, rows);
                    offloaded.add(n.getRelTypeName());
                    return v;
                } catch (RuntimeException e) {
                    why.add(String.valueOf(e.getMessage()));
                }
            }
            if (System.getProperty("jitsql.flinkTrace") != null) {
                System.err.println("[flink] " + n.getRelTypeName() + ": " + why);
            }
        }
        List<RelNode> in = new ArrayList<>();
        boolean changed = false;
        for (RelNode c : n.getInputs()) {
            RelNode r = offload(c);
            changed |= r != c;
            in.add(r);
        }
        return changed ? n.copy(n.getTraitSet(), in) : n;
    }

    /** Values of {@code n}'s row type, with Calcite's internal values {@code rows}. */
    private static RelNode literals(RelNode n, List<Object[]> rows) {
        RexBuilder rex = n.getCluster().getRexBuilder();
        List<RelDataTypeField> fields = n.getRowType().getFieldList();
        List<List<RexLiteral>> tuples = new ArrayList<>(rows.size());
        for (Object[] r : rows) {
            List<RexLiteral> t = new ArrayList<>(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                RelDataType type = fields.get(i).getType();
                Object v = r[i];
                if (v == null) {
                    t.add(rex.makeNullLiteral(type));
                    continue;
                }
                if (type.getSqlTypeName() == org.apache.calcite.sql.type.SqlTypeName.DATE) {
                    v = org.apache.calcite.util.DateString.fromDaysSinceEpoch(((Number) v).intValue());
                } else if (v instanceof Number x && !(v instanceof BigDecimal)) {
                    v = x instanceof Double || x instanceof Float ? BigDecimal.valueOf(x.doubleValue()) : BigDecimal.valueOf(x.longValue());
                }
                if (!(rex.makeLiteral(v, type, false, true) instanceof RexLiteral l)) {
                    throw new UnsupportedOperationException("no literal of " + type + " for " + v);
                }
                t.add(l);
            }
            tuples.add(t);
        }
        // Through RelBuilder, which takes plain lists: Flink's planner carries its own copy of Calcite's Guava.
        return org.apache.calcite.rel.core.RelFactories.LOGICAL_BUILDER.create(n.getCluster(), null).values(tuples, n.getRowType()).build();
    }

    private Table values(RelDataType type, List<Object[]> rows) {
        List<RelDataTypeField> fields = type.getFieldList();
        DataTypes.Field[] f = new DataTypes.Field[fields.size()];
        for (int i = 0; i < f.length; i++) {
            f[i] = DataTypes.FIELD(fields.get(i).getName(), dataType(fields.get(i).getType()));
        }
        List<Row> out = new ArrayList<>(rows.size());
        for (Object[] r : rows) {
            Object[] o = new Object[r.length];
            for (int i = 0; i < o.length; i++) {
                o[i] = external(r[i], fields.get(i).getType());
            }
            out.add(Row.of(o));
        }
        DataType row = DataTypes.ROW(f);
        return out.isEmpty() ? env.fromValues(row, List.of()).limit(0) : env.fromValues(row, out);
    }

    private static DataType dataType(RelDataType t) {
        return switch (t.getSqlTypeName()) {
            case TINYINT -> DataTypes.TINYINT();
            case SMALLINT -> DataTypes.SMALLINT();
            case INTEGER -> DataTypes.INT();
            case BIGINT -> DataTypes.BIGINT();
            case DECIMAL -> DataTypes.DECIMAL(t.getPrecision(), Math.max(0, t.getScale()));
            case DOUBLE, FLOAT -> DataTypes.DOUBLE();
            case REAL -> DataTypes.FLOAT();
            case DATE -> DataTypes.DATE();
            case BOOLEAN -> DataTypes.BOOLEAN();
            default -> DataTypes.STRING();
        };
    }

    /** A Calcite internal value as the Java value Flink takes for {@code t}. */
    private static Object external(Object v, RelDataType t) {
        if (v == null) {
            return null;
        }
        return switch (t.getSqlTypeName()) {
            case DATE -> LocalDate.ofEpochDay(((Number) v).longValue());
            case DECIMAL -> (BigDecimal) v;
            default -> v;
        };
    }
}
