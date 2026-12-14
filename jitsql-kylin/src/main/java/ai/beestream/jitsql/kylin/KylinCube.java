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
package ai.beestream.jitsql.kylin;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.RelFactories;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.RelBuilder;

import ai.beestream.jitsql.calcite.JitsqlCalcite;
import ai.beestream.jitsql.calcite.JitsqlTypeSystem;
import ai.beestream.jitsql.calcite.PlanTranslator;
import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.SqlType;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;
import ai.beestream.jitsql.runtime.Result;

/**
 * Aggregate SQL over an Apache Kylin model, answered by jitSQL from one of the model's cuboid layouts, the way
 * Kylin answers it from its index: Calcite plans the query over the model's source tables; the joins must be the
 * model's, every column the query groups or filters by a dimension, and every aggregate one of the layout's
 * measures ({@code COUNT(*)} the sum of the count measure, {@code SUM} the sum of a sum measure, {@code AVG} a
 * sum over the count, {@code MIN} and {@code MAX} of theirs). The query is rewritten to aggregate the smallest
 * layout that has them all, and jitSQL runs it on the layout's Parquet files.
 *
 * <p>A segment directory holds one directory per layout id, as Kylin stores them; the Parquet columns are named
 * by the model's column and measure ids. A query no layout answers throws {@link UnsupportedOperationException}
 * (Kylin would push it down to its query engine).
 */
public final class KylinCube implements AutoCloseable {
    private static final String SOURCE = "source";
    private static final String CUBE = "cube";

    private final KylinModel model;
    private final Catalog source;
    private final Engine.Mode mode;
    private final SchemaPlus root;
    private final Map<Long, Engine> engines = new LinkedHashMap<>();
    private final Map<Long, TableDef> layouts = new LinkedHashMap<>();
    private long last = -1;

    /**
     * The cube of {@code model} in {@code segment}: {@code source} gives the types of the model's source columns
     * (a jitSQL catalog of the source tables). Layouts with no directory in the segment are left out.
     */
    public KylinCube(KylinModel model, Catalog source, Path segment, Engine.Mode mode) {
        this.model = model;
        this.source = source;
        this.mode = mode;
        this.root = CalciteSchema.createRootSchema(false).plus();
        SchemaPlus src = root.add(SOURCE, new org.apache.calcite.schema.impl.AbstractSchema());
        for (String t : model.tables()) {
            TableDef def = source.table(t);
            src.add(t, new TypedTable(def));
        }
        SchemaPlus cube = root.add(CUBE, new org.apache.calcite.schema.impl.AbstractSchema());
        for (KylinModel.Layout l : model.layouts()) {
            if (!Files.isDirectory(segment.resolve(String.valueOf(l.id())))) {
                continue;
            }
            TableDef def = layoutTable(l);
            layouts.put(l.id(), def);
            cube.add(def.name(), new TypedTable(def));
            engines.put(l.id(), new Engine(new Catalog().add(def), segment, Options.defaults()));
        }
    }

    /** The layout that answered the last query. */
    public long lastLayout() {
        return last;
    }

    /** The layout's table: columns named by id, typed as the source column or the measure's result. */
    private TableDef layoutTable(KylinModel.Layout l) {
        TableDef.Builder b = TableDef.table(String.valueOf(l.id()));
        for (int id : l.columns()) {
            KylinModel.Column c = model.columns().get(id);
            KylinModel.Measure m = model.measures().get(id);
            SqlType t;
            if (c != null) {
                t = sourceType(c);
            } else if (m != null) {
                t = switch (m.function()) {
                    case "COUNT" -> SqlType.INTEGER;
                    case "SUM", "MIN", "MAX" -> sourceType(m.column());
                    default -> throw new UnsupportedOperationException("measure " + m.function());
                };
            } else {
                throw new IllegalArgumentException("layout " + l.id() + ": no column or measure " + id);
            }
            b.col(String.valueOf(id), t);
        }
        return b.build();
    }

    private SqlType sourceType(KylinModel.Column c) {
        KylinModel.Computed cc = model.computed().get(c.column());
        if (cc != null && c.table().equals(model.fact())) {
            return SqlType.decimal(cc.scale());
        }
        return source.table(c.table()).column(c.column()).type();
    }

    /** Runs {@code sql} on the smallest layout that answers it. */
    public Result query(String sql) throws Exception {
        RelNode rel = JitsqlCalcite.normalize(parse(sql));
        Rewrite w = new Rewrite(rel);
        RelNode cube = w.rewrite();
        Engine engine = engines.get(last);
        PlanTranslator.Plan p = PlanTranslator.translate(cube, engine.catalog());
        Result r = engine.prepare(p.node(), mode).execute();
        List<Object[]> rows = new ArrayList<>(r.rows().size());
        int[] at = new int[p.columns().size()];
        for (int i = 0; i < at.length; i++) {
            at[i] = r.columns().indexOf(p.columns().get(i));
        }
        for (Object[] row : r.rows()) {
            Object[] o = new Object[at.length];
            for (int i = 0; i < at.length; i++) {
                o[i] = row[at[i]];
            }
            rows.add(o);
        }
        return new Result(rel.getRowType().getFieldNames(), rows);
    }

    /** The plan of {@code sql}, as Calcite converts it, over the source tables. */
    RelNode parse(String sql) throws Exception {
        String text = sql.strip();
        if (text.endsWith(";")) {
            text = text.substring(0, text.length() - 1);
        }
        FrameworkConfig config = Frameworks.newConfigBuilder()
                .defaultSchema(root.getSubSchema(SOURCE))
                .typeSystem(JitsqlTypeSystem.INSTANCE)
                .parserConfig(SqlParser.config().withCaseSensitive(false).withUnquotedCasing(Casing.TO_LOWER).withQuotedCasing(Casing.UNCHANGED)
                        .withConformance(SqlConformanceEnum.BABEL))
                .build();
        Planner planner = Frameworks.getPlanner(config);
        return planner.rel(planner.validate(planner.parse(text))).project();
    }

    /** One query's rewrite: its aggregate over the model's joins, as an aggregate of a layout. */
    private final class Rewrite {
        private final RelNode rel;
        private final RexBuilder rex;
        /** The source columns the query reads ({@code table.column}), by index: expressions are over these. */
        private final List<String> origins = new ArrayList<>();
        private final List<RelDataType> originTypes = new ArrayList<>();
        private final List<RexNode> filters = new ArrayList<>();
        private final List<int[]> pairs = new ArrayList<>();
        private final Set<String> tables = new HashSet<>();

        Rewrite(RelNode rel) {
            this.rel = rel;
            this.rex = rel.getCluster().getRexBuilder();
        }

        private RexNode origin(String table, String column, RelDataType type) {
            String key = table + "." + column;
            int i = origins.indexOf(key);
            if (i < 0) {
                origins.add(key);
                originTypes.add(type);
                i = origins.size() - 1;
            }
            return new RexInputRef(i, originTypes.get(i));
        }

        /** {@code e} over the fields {@code fields} (expressions over the origins) as an expression over the origins. */
        private RexNode over(RexNode e, List<RexNode> fields) {
            return e.accept(new RexShuttle() {
                @Override
                public RexNode visitInputRef(RexInputRef r) {
                    return fields.get(r.getIndex());
                }
            });
        }

        /** The fields of {@code n} as expressions over the origins; filters and join pairs collected on the way. */
        private List<RexNode> walk(RelNode n) {
            if (n instanceof TableScan s) {
                List<String> name = s.getTable().getQualifiedName();
                String t = name.get(name.size() - 1);
                if (!tables.add(t)) {
                    throw new UnsupportedOperationException("table " + t + " read twice");
                }
                List<RexNode> out = new ArrayList<>();
                s.getRowType().getFieldList().forEach(f -> out.add(origin(t, f.getName(), f.getType())));
                return out;
            }
            if (n instanceof Project p) {
                List<RexNode> in = walk(p.getInput());
                return p.getProjects().stream().map(e -> over(e, in)).toList();
            }
            if (n instanceof Filter f) {
                List<RexNode> in = walk(f.getInput());
                filters.addAll(RelOptUtil.conjunctions(over(f.getCondition(), in)));
                return in;
            }
            if (n instanceof Join j && (j.getJoinType() == JoinRelType.INNER || j.getJoinType() == JoinRelType.LEFT)) {
                List<RexNode> both = new ArrayList<>(walk(j.getLeft()));
                both.addAll(walk(j.getRight()));
                for (RexNode c : RelOptUtil.conjunctions(over(j.getCondition(), both))) {
                    if (c.getKind() == SqlKind.EQUALS && ((RexCall) c).getOperands().get(0) instanceof RexInputRef a
                            && ((RexCall) c).getOperands().get(1) instanceof RexInputRef b) {
                        pairs.add(new int[] {a.getIndex(), b.getIndex()});
                    } else if (j.getJoinType() == JoinRelType.INNER) {
                        filters.add(c);
                    } else if (!c.isAlwaysTrue()) {
                        throw new UnsupportedOperationException("a left join on " + c);
                    }
                }
                joinTypes.put(j, j.getJoinType());
                return both;
            }
            throw new UnsupportedOperationException(n.getRelTypeName() + " under the aggregate");
        }

        private final Map<Join, JoinRelType> joinTypes = new HashMap<>();

        /** The joins the query makes must be the model's, each with all of its keys. */
        private void checkJoins() {
            if (!tables.contains(model.fact())) {
                throw new UnsupportedOperationException("the query does not read the fact table " + model.fact());
            }
            Set<String> found = new HashSet<>();
            for (int[] p : pairs) {
                found.add(origins.get(p[0]) + "=" + origins.get(p[1]));
                found.add(origins.get(p[1]) + "=" + origins.get(p[0]));
            }
            int expected = 0;
            for (KylinModel.Join j : model.joins()) {
                if (!tables.contains(j.table())) {
                    continue;
                }
                for (int i = 0; i < j.foreign().size(); i++) {
                    if (!found.contains(j.foreign().get(i) + "=" + j.primary().get(i))) {
                        throw new UnsupportedOperationException("joins " + j.table() + " not as the model does");
                    }
                    expected++;
                }
                JoinRelType want = j.type().equals("LEFT") ? JoinRelType.LEFT : JoinRelType.INNER;
                if (joinTypes.values().stream().anyMatch(t -> t != want) && model.joins().stream().allMatch(x -> x.type().equals(j.type()))) {
                    throw new UnsupportedOperationException("a " + want + " join of the model as another kind");
                }
            }
            if (expected != pairs.size()) {
                throw new UnsupportedOperationException("joins the model does not make");
            }
        }

        /** The model's dimension id of an origin, or -1. */
        private int dimension(int origin) {
            for (KylinModel.Column c : model.columns().values()) {
                if ((c.table() + "." + c.column()).equals(origins.get(origin))) {
                    return c.id();
                }
            }
            return -1;
        }

        /** The model's measure computing {@code function} of {@code arg} (an expression over the origins), or null. */
        private KylinModel.Measure measure(String function, RexNode arg) throws Exception {
            for (KylinModel.Measure m : model.measures().values()) {
                if (!m.function().equals(function) || m.column() == null) {
                    continue;
                }
                if (arg.equals(measureArg(m))) {
                    return m;
                }
            }
            return null;
        }

        private KylinModel.Measure countAll() {
            return model.measures().values().stream().filter(KylinModel.Measure::countAll).findFirst()
                    .orElseThrow(() -> new UnsupportedOperationException("the model has no COUNT(1) measure"));
        }

        /** A measure's argument over the origins: a source column, or a computed column's expression. */
        private RexNode measureArg(KylinModel.Measure m) throws Exception {
            KylinModel.Computed cc = model.computed().get(m.column().column());
            if (cc == null || !m.column().table().equals(model.fact())) {
                TableDef def = source.table(m.column().table());
                if (!def.has(m.column().column())) {
                    return null;
                }
                RelDataType t = rel.getCluster().getTypeFactory().createTypeWithNullability(
                        TypedTable.type(rel.getCluster().getTypeFactory(), def.column(m.column().column()).type()), true);
                return origin(m.column().table(), m.column().column(), t);
            }
            Project p = (Project) JitsqlCalcite.normalize(parse("SELECT " + cc.expression() + " FROM " + model.fact()));
            if (!(p.getInput() instanceof TableScan s)) {
                throw new UnsupportedOperationException("computed column " + m.column().column());
            }
            List<RexNode> in = new ArrayList<>();
            s.getRowType().getFieldList().forEach(f -> in.add(origin(model.fact(), f.getName(), f.getType())));
            return over(p.getProjects().get(0), in);
        }

        RelNode rewrite() throws Exception {
            // The query: nodes above its aggregate, the aggregate, and the joins under it.
            List<RelNode> above = new ArrayList<>();
            RelNode n = rel;
            while (!(n instanceof Aggregate)) {
                if (!(n instanceof Sort || n instanceof Project || n instanceof Filter) || n.getInputs().size() != 1) {
                    throw new UnsupportedOperationException("a query must aggregate the model: " + n.getRelTypeName());
                }
                above.add(n);
                n = n.getInput(0);
            }
            Aggregate agg = (Aggregate) n;
            if (agg.getGroupType() != Aggregate.Group.SIMPLE) {
                throw new UnsupportedOperationException("grouping sets");
            }
            List<RexNode> fields = walk(agg.getInput());
            checkJoins();
            // Dimensions the query groups and filters by.
            Set<Integer> dims = new HashSet<>();
            List<RexNode> keys = new ArrayList<>();
            for (int g : agg.getGroupSet()) {
                keys.add(fields.get(g));
            }
            List<RexNode> used = new ArrayList<>(keys);
            used.addAll(filters);
            for (RexNode e : used) {
                for (int o : RelOptUtil.InputFinder.bits(e)) {
                    int d = dimension(o);
                    if (d < 0) {
                        throw new UnsupportedOperationException(origins.get(o) + " is not a dimension");
                    }
                    dims.add(d);
                }
            }
            // The measures each aggregate needs: per call, {function, measure id} parts.
            List<List<Object[]>> parts = new ArrayList<>();
            Set<Integer> measures = new HashSet<>();
            for (AggregateCall c : agg.getAggCallList()) {
                if (c.isDistinct() || c.filterArg >= 0) {
                    throw new UnsupportedOperationException("aggregate " + c);
                }
                RexNode arg = c.getArgList().isEmpty() ? null : fields.get(c.getArgList().get(0));
                List<Object[]> need = new ArrayList<>();
                switch (c.getAggregation().getKind()) {
                    case COUNT -> {
                        if (arg != null) {
                            KylinModel.Measure m = measure("COUNT", arg);
                            if (m == null) {
                                throw new UnsupportedOperationException("no COUNT measure of " + arg);
                            }
                            need.add(new Object[] {"SUM", m.id()});
                        } else {
                            need.add(new Object[] {"SUM", countAll().id()});
                        }
                    }
                    case SUM, SUM0 -> need.add(new Object[] {"SUM", required(measure("SUM", arg), "SUM", arg).id()});
                    case AVG -> {
                        need.add(new Object[] {"SUM", required(measure("SUM", arg), "SUM", arg).id()});
                        need.add(new Object[] {"SUM", countAll().id()});
                    }
                    case MIN, MAX -> {
                        String f = c.getAggregation().getKind() == SqlKind.MIN ? "MIN" : "MAX";
                        KylinModel.Measure m = measure(f, arg);
                        if (m != null) {
                            need.add(new Object[] {f, m.id()});
                        } else if (arg instanceof RexInputRef r && dimension(r.getIndex()) >= 0) {
                            need.add(new Object[] {f, -1 - dimension(r.getIndex())});
                            dims.add(dimension(r.getIndex()));
                        } else {
                            throw new UnsupportedOperationException("no " + f + " measure of " + arg);
                        }
                    }
                    default -> throw new UnsupportedOperationException("aggregate " + c.getAggregation());
                }
                need.forEach(x -> {
                    if ((Integer) x[1] >= 0) {
                        measures.add((Integer) x[1]);
                    }
                });
                parts.add(need);
            }
            // The smallest layout with every dimension and measure.
            KylinModel.Layout layout = null;
            for (KylinModel.Layout l : model.layouts()) {
                if (layouts.containsKey(l.id()) && l.columns().containsAll(dims) && l.columns().containsAll(measures)
                        && (layout == null || l.columns().size() < layout.columns().size())) {
                    layout = l;
                }
            }
            if (layout == null) {
                throw new UnsupportedOperationException("no layout has dimensions " + dims + " and measures " + measures);
            }
            last = layout.id();
            KylinModel.Layout chosen = layout;
            RelBuilder b = RelFactories.LOGICAL_BUILDER.create(rel.getCluster(), anyScan(rel).getTable().getRelOptSchema());
            b.scan(CUBE, String.valueOf(layout.id()));
            // Origins of dimensions as the layout's fields.
            RexShuttle toLayout = new RexShuttle() {
                @Override
                public RexNode visitInputRef(RexInputRef r) {
                    return b.field(chosen.columns().indexOf(dimension(r.getIndex())));
                }
            };
            if (!filters.isEmpty()) {
                b.filter(filters.stream().map(f -> f.accept(toLayout)).toList());
            }
            // The layout's rows as the group keys, then each measure an aggregate needs, so the aggregate keeps
            // the query's key order (Calcite orders an aggregate's keys by field).
            List<RexNode> all = new ArrayList<>();
            keys.forEach(k -> all.add(k.accept(toLayout)));
            List<RelBuilder.AggCall> calls = new ArrayList<>();
            List<List<Integer>> callAt = new ArrayList<>();
            for (List<Object[]> need : parts) {
                List<Integer> at = new ArrayList<>();
                for (Object[] x : need) {
                    int id = (Integer) x[1];
                    all.add(b.field(chosen.columns().indexOf(id >= 0 ? id : -1 - id)));
                    at.add(keys.size() + calls.size());
                    calls.add(null);
                }
                callAt.add(at);
            }
            b.project(all, List.of(), true);
            int k = 0;
            for (List<Object[]> need : parts) {
                for (Object[] x : need) {
                    RexNode f = b.field(keys.size() + k);
                    calls.set(k++, switch ((String) x[0]) {
                        case "SUM" -> b.sum(f);
                        case "MIN" -> b.min(f);
                        default -> b.max(f);
                    });
                }
            }
            List<RexNode> keyFields = new ArrayList<>();
            for (int i = 0; i < keys.size(); i++) {
                keyFields.add(b.field(i));
            }
            b.aggregate(b.groupKey(keyFields), calls);
            // The query's aggregate row: each call from its parts, typed as the query's.
            List<RexNode> out = new ArrayList<>();
            List<RelDataType> types = new ArrayList<>();
            agg.getRowType().getFieldList().forEach(f -> types.add(f.getType()));
            for (int i = 0; i < keys.size(); i++) {
                out.add(rex.makeAbstractCast(types.get(i), b.field(i), false));
            }
            for (int c = 0; c < parts.size(); c++) {
                List<Integer> at = callAt.get(c);
                RelDataType t = types.get(keys.size() + c);
                RexNode e;
                if (agg.getAggCallList().get(c).getAggregation().getKind() == SqlKind.AVG) {
                    RelDataType d = rel.getCluster().getTypeFactory().createSqlType(SqlTypeName.DOUBLE);
                    e = b.call(SqlStdOperatorTable.DIVIDE, rex.makeCast(d, b.field(at.get(0))), b.field(at.get(1)));
                } else {
                    e = b.field(at.get(0));
                }
                out.add(rex.makeAbstractCast(t, e, false));
            }
            b.project(out, agg.getRowType().getFieldNames(), true);
            RelNode result = b.build();
            for (int i = above.size() - 1; i >= 0; i--) {
                RelNode a = above.get(i);
                result = a.copy(a.getTraitSet(), List.of(result));
            }
            return result;
        }

        private KylinModel.Measure required(KylinModel.Measure m, String f, RexNode arg) {
            if (m == null) {
                throw new UnsupportedOperationException("no " + f + " measure of " + arg);
            }
            return m;
        }
    }

    private static TableScan anyScan(RelNode n) {
        if (n instanceof TableScan s) {
            return s;
        }
        for (RelNode c : n.getInputs()) {
            TableScan s = anyScan(c);
            if (s != null) {
                return s;
            }
        }
        return null;
    }

    /** A table known by its columns only: the source tables are never read, the layouts only by jitSQL. */
    static final class TypedTable extends AbstractTable {
        private final TableDef def;

        TypedTable(TableDef def) {
            this.def = def;
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory f) {
            RelDataTypeFactory.Builder b = f.builder();
            def.columns().forEach(c -> b.add(c.name(), f.createTypeWithNullability(type(f, c.type()), true)));
            return b.build();
        }

        static RelDataType type(RelDataTypeFactory f, SqlType t) {
            return switch (t.kind()) {
                case INTEGER -> f.createSqlType(SqlTypeName.INTEGER);
                case DATE -> f.createSqlType(SqlTypeName.DATE);
                case DECIMAL -> f.createSqlType(SqlTypeName.DECIMAL, 18, t.scale());
                case STRING -> f.createSqlType(SqlTypeName.VARCHAR);
            };
        }
    }

    @Override
    public void close() {
        engines.values().forEach(Engine::close);
    }
}
