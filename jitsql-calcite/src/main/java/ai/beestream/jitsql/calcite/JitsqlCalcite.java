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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.calcite.DataContext;
import org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.jdbc.CalciteConnection;
import org.apache.calcite.linq4j.Enumerable;
import org.apache.calcite.linq4j.Linq4j;
import org.apache.calcite.plan.RelOptSchema;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.schema.ScannableTable;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.Table;
import org.apache.calcite.schema.impl.AbstractSchema;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql2rel.RelDecorrelator;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.RelRunner;

import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Query;
import ai.beestream.jitsql.runtime.Result;

/**
 * SQL over a jitSQL engine's tables, planned by Apache Calcite. Calcite parses, validates, decorrelates and
 * optimizes the query; every largest subtree of the plan that jitSQL can run (it translates and jitSQL
 * prepares it) is replaced by a scan of its result; Calcite runs whatever is left, reading the Parquet files
 * itself. A query jitSQL runs whole is one jitSQL execution.
 *
 * <pre>
 * try (Engine engine = new Engine(catalog, data, Options.defaults());
 *      JitsqlCalcite sql = new JitsqlCalcite(engine, data, Engine.Mode.CPU_RESIDENT)) {
 *     Result r = sql.query("SELECT l_returnflag, sum(l_quantity) FROM lineitem GROUP BY l_returnflag");
 * }
 * </pre>
 */
public final class JitsqlCalcite implements AutoCloseable {
    /** The schema the query's tables are in. */
    public static final String SCHEMA = "jitsql";
    /** The schema results of jitSQL subtrees are scanned from. */
    static final String RESULTS = "jitsql_out";

    /** What the last query ran where: the subtrees jitSQL ran, and whether Calcite ran anything else. */
    public record Report(List<String> offloaded, boolean whole, List<String> refused) {
    }

    private final Engine engine;
    private final Engine.Mode mode;
    private final Catalog catalog;
    private final Connection connection;
    private final SchemaPlus root;
    private final AtomicInteger ids = new AtomicInteger();
    private Report last;
    /** Columns a run found repeating as an inner join's build key: kept for the session. */
    private final java.util.Set<String> repeats = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private static final java.util.regex.Pattern REPEATS = java.util.regex.Pattern.compile("the join key (\\S+) repeats");

    public JitsqlCalcite(Engine engine, Path data, Engine.Mode mode) throws SQLException {
        this.engine = engine;
        this.mode = mode;
        this.catalog = engine.catalog();
        Properties p = new Properties();
        p.setProperty("caseSensitive", "false");
        p.setProperty("unquotedCasing", "UNCHANGED");
        p.setProperty("quotedCasing", "UNCHANGED");
        p.setProperty("typeSystem", JitsqlTypeSystem.class.getName() + "#INSTANCE");
        this.connection = DriverManager.getConnection("jdbc:calcite:", p);
        CalciteConnection cc = connection.unwrap(CalciteConnection.class);
        this.root = cc.getRootSchema();
        List<String> names = catalog.tables().stream().map(TableDef::name).toList();
        root.add(SCHEMA, new JitsqlSchema(catalog, names, data, engine));
        root.add(RESULTS, new AbstractSchema());
    }

    /** Where the last query ran. */
    public Report report() {
        return last;
    }

    /** Runs {@code sql} and returns its rows, values as jitSQL's {@link Result} gives them. */
    public Result query(String sql) throws Exception {
        RelNode plan = plan(sql);
        boolean offload = true;
        for (int attempt = 0; ; attempt++) {
            try {
                return run(plan, offload);
            } catch (SQLException e) {
                // A jitSQL run that found its plan's assumptions broken: a repeated build key flips that join; anything
                // else leaves the query to Calcite.
                RuntimeException j = jitsqlFailure(e);
                if (j == null || !offload) {
                    throw e;
                }
                java.util.regex.Matcher m = REPEATS.matcher(String.valueOf(j.getMessage()));
                if (m.find() && attempt < 8 && repeats.add(m.group(1))) {
                    continue;
                }
                offload = false;
            }
        }
    }

    /**
     * Runs {@code body} with {@code cluster} answering metadata queries with Calcite's own handlers, then puts the
     * cluster's back: a host engine's handlers (Flink's) may expect its own table classes, not the row-counted
     * tables {@link #normalize(RelNode, java.util.function.ToDoubleFunction)} puts in.
     */
    public static <T> T withCalciteMetadata(org.apache.calcite.plan.RelOptCluster cluster, java.util.function.Supplier<T> body) {
        org.apache.calcite.rel.metadata.RelMetadataProvider provider = cluster.getMetadataProvider();
        java.util.function.Supplier<org.apache.calcite.rel.metadata.RelMetadataQuery> query = cluster.getMetadataQuerySupplier();
        cluster.setMetadataProvider(org.apache.calcite.rel.metadata.DefaultRelMetadataProvider.INSTANCE);
        cluster.setMetadataQuerySupplier(org.apache.calcite.rel.metadata.RelMetadataQuery::instance);
        cluster.invalidateMetadataQuery();
        try {
            return body.get();
        } finally {
            cluster.setMetadataProvider(provider);
            cluster.setMetadataQuerySupplier(query);
            cluster.invalidateMetadataQuery();
        }
    }

    /**
     * Runs {@code rel} whole on jitSQL: its rows as Calcite's internal values of the plan's types, or null if jitSQL
     * does not run it, with the reason added to {@code refused}. {@code repeats} collects build keys found
     * repeating, across calls; a run that finds one plans the join the other way round.
     */
    public static List<Object[]> runWhole(Engine engine, Engine.Mode mode, RelNode rel, java.util.Set<String> repeats, List<String> refused) {
        java.util.function.Supplier<List<Object[]>> run = prepareWhole(engine, mode, rel, repeats, refused);
        if (run == null) {
            return null;
        }
        try {
            return run.get();
        } catch (RuntimeException e) {
            refused.add(String.valueOf(e.getMessage()));
            return null;
        }
    }

    /**
     * Prepares {@code rel} whole on jitSQL, or returns null if jitSQL does not run it, with the reason added to
     * {@code refused}. The supplier runs it, as {@link #runWhole} returns rows; a run that finds a build key
     * repeating plans that join the other way round and runs again.
     */
    public static java.util.function.Supplier<List<Object[]>> prepareWhole(Engine engine, Engine.Mode mode, RelNode rel, java.util.Set<String> repeats,
            List<String> refused) {
        return prepareWhole(engine, mode, rel, repeats, refused, true);
    }

    /**
     * As {@link #prepareWhole(Engine, Engine.Mode, RelNode, java.util.Set, List)}; without {@code convert}, values
     * are as jitSQL's {@link Result} gives them, for a host that converts them to its own types.
     */
    public static java.util.function.Supplier<List<Object[]>> prepareWhole(Engine engine, Engine.Mode mode, RelNode rel, java.util.Set<String> repeats,
            List<String> refused, boolean convert) {
        PlanTranslator.Plan first;
        Query query;
        try {
            first = PlanTranslator.translate(rel, engine.catalog(), repeats);
            query = engine.prepare(first.node(), mode);
        } catch (RuntimeException e) {
            refused.add(String.valueOf(e.getMessage()));
            return null;
        }
        List<RelDataTypeField> fields = rel.getRowType().getFieldList();
        return new java.util.function.Supplier<>() {
            PlanTranslator.Plan p = first;
            Query q = query;

            @Override
            public synchronized List<Object[]> get() {
                for (int attempt = 0; ; attempt++) {
                    Result r;
                    try {
                        r = q.execute();
                    } catch (RuntimeException e) {
                        java.util.regex.Matcher m = REPEATS.matcher(String.valueOf(e.getMessage()));
                        if (m.find() && attempt < 8 && repeats.add(m.group(1))) {
                            p = PlanTranslator.translate(rel, engine.catalog(), repeats);
                            q = engine.prepare(p.node(), mode);
                            continue;
                        }
                        throw e;
                    }
                    int[] at = new int[fields.size()];
                    for (int i = 0; i < at.length; i++) {
                        at[i] = r.columns().indexOf(p.columns().get(i));
                    }
                    List<Object[]> out = new ArrayList<>(r.rows().size());
                    for (Object[] row : r.rows()) {
                        Object[] o = new Object[at.length];
                        for (int i = 0; i < at.length; i++) {
                            o[i] = convert ? convert(row[at[i]], fields.get(i).getType()) : row[at[i]];
                        }
                        out.add(o);
                    }
                    return out;
                }
            }
        };
    }

    /** The jitSQL exception that failed a run, if one did. */
    private static RuntimeException jitsqlFailure(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            for (StackTraceElement f : t.getStackTrace()) {
                if (f.getClassName().startsWith("ai.beestream.jitsql.runtime") && t instanceof RuntimeException r) {
                    return r;
                }
            }
        }
        return null;
    }

    private Result run(RelNode plan, boolean offload) throws Exception {
        Offload o = new Offload();
        RelNode run = offload ? o.apply(plan, true) : plan;
        last = new Report(List.copyOf(o.offloaded), o.whole, List.copyOf(o.refused));
        try (PreparedStatement st = connection.unwrap(RelRunner.class).prepareStatement(run);
             ResultSet rs = st.executeQuery()) {
            ResultSetMetaData md = rs.getMetaData();
            List<String> cols = new ArrayList<>();
            for (int i = 1; i <= md.getColumnCount(); i++) {
                cols.add(md.getColumnLabel(i));
            }
            List<Object[]> rows = new ArrayList<>();
            while (rs.next()) {
                Object[] row = new Object[cols.size()];
                for (int i = 0; i < row.length; i++) {
                    Object v = rs.getObject(i + 1);
                    row[i] = v instanceof java.sql.Date d ? d.toLocalDate() : v;
                }
                rows.add(row);
            }
            return new Result(cols, rows);
        } finally {
            SchemaPlus out = root.getSubSchema(RESULTS);
            o.offloadedTables.forEach(out::removeTable);
        }
    }

    /** {@code sql} as Calcite's logical plan, normalized as {@link #normalize} does. */
    public RelNode plan(String sql) throws Exception {
        String text = sql.strip();
        if (text.endsWith(";")) {
            text = text.substring(0, text.length() - 1);
        }
        FrameworkConfig config = Frameworks.newConfigBuilder()
                .defaultSchema(root.getSubSchema(SCHEMA))
                .typeSystem(JitsqlTypeSystem.INSTANCE)
                .parserConfig(SqlParser.config().withCaseSensitive(false).withUnquotedCasing(Casing.UNCHANGED)
                        .withQuotedCasing(Casing.UNCHANGED).withConformance(SqlConformanceEnum.BABEL)
                        .withParserFactory(org.apache.calcite.sql.parser.babel.SqlBabelParserImpl.FACTORY))
                .sqlToRelConverterConfig(SqlToRelConverter.config().withExpand(false).withTrimUnusedFields(true))
                .build();
        Planner planner = Frameworks.getPlanner(config);
        SqlNode parsed = planner.parse(text);
        SqlNode valid = planner.validate(parsed);
        return normalize(planner.rel(valid).project());
    }

    /**
     * A logical plan as jitSQL translates it: sub-queries removed by Calcite's rules and decorrelated (no value
     * generators), unused fields trimmed, {@code EXISTS}-style outer joins as semi and anti joins, filters pushed
     * into joins and each {@code FROM} list's joins ordered by row counts. Works on any engine's Calcite plan
     * whose tables are named as jitSQL's.
     */
    public static RelNode normalize(RelNode rel) {
        return normalize(rel, null);
    }

    /**
     * As {@link #normalize(RelNode)}, with each table scan's row count given by {@code rows} from the table's name
     * (the last part of its qualified name), for a host engine whose tables carry none. Scans of tables
     * {@code rows} gives a negative count for keep theirs.
     */
    public static RelNode normalize(RelNode rel, java.util.function.ToDoubleFunction<String> rows) {
        if (rows != null) {
            rel = rel.accept(new org.apache.calcite.rel.RelHomogeneousShuttle() {
                @Override
                public RelNode visit(RelNode other) {
                    RelNode n = super.visit(other);
                    if (n instanceof org.apache.calcite.rel.logical.LogicalTableScan s && !(s.getTable() instanceof CountedTable)) {
                        List<String> name = s.getTable().getQualifiedName();
                        double count = rows.applyAsDouble(name.get(name.size() - 1));
                        if (count >= 0) {
                            return LogicalTableScan.create(s.getCluster(), new CountedTable(s.getTable(), count), List.of());
                        }
                    }
                    return n;
                }
            });
        }
        org.apache.calcite.tools.RelBuilder builder = RelFactories.LOGICAL_BUILDER.create(rel.getCluster(), null);
        HepProgramBuilder sq = new HepProgramBuilder();
        sq.addRuleCollection(List.of(CoreRules.FILTER_SUB_QUERY_TO_CORRELATE, CoreRules.PROJECT_SUB_QUERY_TO_CORRELATE,
                CoreRules.JOIN_SUB_QUERY_TO_CORRELATE));
        HepPlanner h = new HepPlanner(sq.build());
        h.setRoot(rel);
        rel = h.findBestExp();
        rel = RelDecorrelator.decorrelateQuery(rel, builder);
        rel = new org.apache.calcite.sql2rel.RelFieldTrimmer(null, builder).trim(rel);
        rel = Rewrites.apply(rel, builder);
        HepProgramBuilder b = new HepProgramBuilder();
        b.addRuleCollection(List.of(
                CoreRules.FILTER_REDUCE_EXPRESSIONS,
                CoreRules.PROJECT_REDUCE_EXPRESSIONS,
                CoreRules.FILTER_INTO_JOIN,
                CoreRules.JOIN_CONDITION_PUSH,
                CoreRules.FILTER_MERGE,
                CoreRules.FILTER_PROJECT_TRANSPOSE,
                CoreRules.PROJECT_MERGE,
                CoreRules.PROJECT_REMOVE,
                CoreRules.AGGREGATE_PROJECT_MERGE,
                CoreRules.PROJECT_JOIN_TRANSPOSE,
                CoreRules.JOIN_TO_SEMI_JOIN,
                CoreRules.PROJECT_TO_SEMI_JOIN));
        HepPlanner hep = new HepPlanner(b.build());
        hep.setRoot(rel);
        rel = hep.findBestExp();
        // Join order: the joins of each FROM list as one multi-join, ordered by row counts.
        HepProgramBuilder j = new HepProgramBuilder();
        j.addMatchOrder(org.apache.calcite.plan.hep.HepMatchOrder.BOTTOM_UP);
        j.addRuleInstance(CoreRules.JOIN_TO_MULTI_JOIN);
        j.addRuleInstance(CoreRules.MULTI_JOIN_OPTIMIZE);
        HepPlanner order = new HepPlanner(j.build());
        order.setRoot(rel);
        rel = order.findBestExp();
        hep = new HepPlanner(b.build());
        hep.setRoot(rel);
        return hep.findBestExp();
    }

    /** Replaces the largest subtrees jitSQL runs with scans of their results. */
    private final class Offload {
        final List<String> offloaded = new ArrayList<>();
        final List<String> refused = new ArrayList<>();
        final List<String> offloadedTables = new ArrayList<>();
        boolean whole;

        RelNode apply(RelNode n, boolean top) {
            if (!(n instanceof TableScan)) {
                try {
                    PlanTranslator.Plan p = PlanTranslator.translate(n, catalog, repeats);
                    Query q = engine.prepare(p.node(), mode);
                    RelNode scan = scanOf(n, p, q);
                    whole |= top;
                    return scan;
                } catch (RuntimeException e) {
                    if (top) {
                        refused.add(String.valueOf(e.getMessage()));
                    }
                }
            }
            List<RelNode> in = new ArrayList<>();
            boolean changed = false;
            for (RelNode c : n.getInputs()) {
                RelNode r = apply(c, false);
                changed |= r != c;
                in.add(r);
            }
            return changed ? n.copy(n.getTraitSet(), in) : n;
        }

        private RelNode scanOf(RelNode n, PlanTranslator.Plan p, Query q) {
            String name = "r" + ids.incrementAndGet();
            RelDataType type = n.getRowType();
            root.getSubSchema(RESULTS).add(name, new ResultTable(type, p.columns(), q));
            offloadedTables.add(name);
            offloaded.add(n.getRelTypeName() + " -> " + p.node().getClass().getSimpleName());
            RelOptSchema schema = anyTable(n).getRelOptSchema();
            RelOptTable t = schema.getTableForMember(List.of(RESULTS, name));
            return LogicalTableScan.create(n.getCluster(), t, List.of());
        }
    }

    private static RelOptTable anyTable(RelNode n) {
        if (n instanceof TableScan s) {
            return s.getTable();
        }
        for (RelNode c : n.getInputs()) {
            RelOptTable t = anyTable(c);
            if (t != null) {
                return t;
            }
        }
        return null;
    }

    /** The result of a jitSQL subtree, run when Calcite scans it, its values converted to the subtree's types. */
    static final class ResultTable extends AbstractTable implements ScannableTable {
        private final RelDataType type;
        private final List<String> columns;
        private final Query query;

        ResultTable(RelDataType type, List<String> columns, Query query) {
            this.type = type;
            this.columns = columns;
            this.query = query;
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory f) {
            return ((JavaTypeFactory) f).copyType(type);
        }

        @Override
        public Enumerable<Object[]> scan(DataContext root) {
            Result r = query.execute();
            int[] at = new int[columns.size()];
            for (int i = 0; i < at.length; i++) {
                at[i] = r.columns().indexOf(columns.get(i));
                if (at[i] < 0) {
                    throw new IllegalStateException("no column " + columns.get(i) + " in " + r.columns());
                }
            }
            List<RelDataTypeField> fields = type.getFieldList();
            List<Object[]> out = new ArrayList<>(r.rows().size());
            for (Object[] row : r.rows()) {
                Object[] o = new Object[at.length];
                for (int i = 0; i < at.length; i++) {
                    o[i] = convert(row[at[i]], fields.get(i).getType());
                }
                out.add(o);
            }
            return Linq4j.asEnumerable(out);
        }
    }

    /** A jitSQL result value as Calcite's internal value of {@code t}. */
    public static Object convert(Object v, RelDataType t) {
        if (v == null) {
            return null;
        }
        return switch (t.getSqlTypeName()) {
            case TINYINT -> ((Number) v).byteValue();
            case SMALLINT -> ((Number) v).shortValue();
            case INTEGER -> ((Number) v).intValue();
            case BIGINT -> ((Number) v).longValue();
            case DECIMAL -> decimal(v).setScale(Math.max(0, t.getScale()), RoundingMode.HALF_UP);
            case DOUBLE, FLOAT, REAL -> ((Number) v).doubleValue();
            case DATE -> v instanceof LocalDate d ? (int) d.toEpochDay() : ((Number) v).intValue();
            case CHAR, VARCHAR -> v.toString();
            case BOOLEAN -> v instanceof Boolean b ? b : ((Number) v).longValue() != 0;
            default -> v;
        };
    }

    private static BigDecimal decimal(Object v) {
        return switch (v) {
            case BigDecimal d -> d;
            case BigInteger i -> new BigDecimal(i);
            case Double d -> BigDecimal.valueOf(d);
            case Float f -> BigDecimal.valueOf(f);
            case Number n -> BigDecimal.valueOf(n.longValue());
            default -> new BigDecimal(v.toString());
        };
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }
}
