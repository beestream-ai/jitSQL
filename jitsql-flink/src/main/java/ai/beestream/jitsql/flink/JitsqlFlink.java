package ai.beestream.jitsql.flink;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.calcite.rel.RelNode;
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
 * with Flink's planner, and when jitSQL runs the whole plan its result comes back as a table of values,
 * otherwise Flink runs the query.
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

    /** {@code sql} as a table: jitSQL's result when it runs the whole plan, Flink's query otherwise. */
    public Table sqlQuery(String sql) {
        refused.clear();
        whole = false;
        String text = sql.strip();
        if (text.endsWith(";")) {
            text = text.substring(0, text.length() - 1);
        }
        List<Operation> ops = ((TableEnvironmentImpl) env).getParser().parse(text);
        if (ops.size() == 1 && ops.get(0) instanceof PlannerQueryOperation q) {
            RelNode tree = q.getCalciteTree();
            List<Object[]> rows = JitsqlCalcite.withCalciteMetadata(tree.getCluster(), () -> {
                RelNode rel;
                try {
                    rel = JitsqlCalcite.normalize(tree, this::rows);
                } catch (RuntimeException e) {
                    refused.add(String.valueOf(e.getMessage()));
                    return null;
                }
                return JitsqlCalcite.runWhole(engine, mode, rel, repeats, refused);
            });
            if (rows != null) {
                whole = true;
                return values(tree.getRowType(), rows);
            }
        } else {
            refused.add("not a single query");
        }
        return env.sqlQuery(text);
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
