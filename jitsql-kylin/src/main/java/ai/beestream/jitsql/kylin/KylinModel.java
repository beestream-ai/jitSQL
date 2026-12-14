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

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The parts of an Apache Kylin 5 data model and index plan jitSQL answers queries with, read from Kylin's
 * metadata JSON: the fact table and its joins, the named columns (dimensions) by id, the computed columns, the
 * measures by id, and the layouts with their columns. Identifiers are lower-cased, as jitSQL names tables and
 * columns; tables are named without their database.
 */
public record KylinModel(String fact, List<Join> joins, Map<Integer, Column> columns, Map<String, Computed> computed,
        Map<Integer, Measure> measures, List<Layout> layouts) {

    /** A lookup table joined to the model: {@code foreign} columns of the other side equal to its {@code primary} columns. */
    public record Join(String table, String type, List<String> foreign, List<String> primary) {
    }

    /** A computed column of the fact table: its SQL expression and its type as Kylin declares it. */
    public record Computed(String expression, String datatype) {
        /** The scale of a {@code DECIMAL(p, s)} type, else 0. */
        public int scale() {
            String t = datatype.replace(" ", "").toUpperCase(Locale.ROOT);
            int comma = t.indexOf(',');
            return t.startsWith("DECIMAL") && comma > 0 ? Integer.parseInt(t.substring(comma + 1, t.indexOf(')'))) : 0;
        }
    }

    /** A named column: {@code table.column}, or a computed column of the fact table. */
    public record Column(int id, String table, String column) {
    }

    /** A measure: {@code SUM}, {@code COUNT}, {@code MIN} or {@code MAX} of a column, or {@code COUNT} of the constant 1. */
    public record Measure(int id, String name, String function, Column column) {
        public boolean countAll() {
            return function.equals("COUNT") && column == null;
        }
    }

    /** A layout: its id and its columns in the stored order (dimension ids, then measure ids). */
    public record Layout(long id, List<Integer> columns) {
    }

    /** Reads a model JSON and its index plan JSON as Kylin 5 writes them. */
    public static KylinModel read(Path model, Path indexPlan) throws IOException {
        ObjectMapper json = new ObjectMapper();
        JsonNode m = json.readTree(model.toFile());
        JsonNode p = json.readTree(indexPlan.toFile());
        String fact = table(m.path("fact_table").asText());
        List<Join> joins = new ArrayList<>();
        for (JsonNode j : m.path("join_tables")) {
            JsonNode on = j.path("join");
            joins.add(new Join(table(j.path("table").asText()), on.path("type").asText("INNER").toUpperCase(Locale.ROOT), names(on.path("foreign_key")),
                    names(on.path("primary_key"))));
        }
        Map<String, Computed> computed = new LinkedHashMap<>();
        for (JsonNode c : m.path("computed_columns")) {
            computed.put(lower(c.path("columnName").asText()), new Computed(c.path("expression").asText(), c.path("datatype").asText("")));
        }
        Map<Integer, Column> columns = new LinkedHashMap<>();
        for (JsonNode c : m.path("all_named_columns")) {
            if ("TOMB".equals(c.path("status").asText())) {
                continue;
            }
            int id = c.path("id").asInt();
            String[] tc = lower(c.path("column").asText()).split("\\.");
            columns.put(id, new Column(id, tc.length > 1 ? tc[tc.length - 2] : fact, tc[tc.length - 1]));
        }
        Map<Integer, Measure> measures = new LinkedHashMap<>();
        for (JsonNode x : m.path("all_measures")) {
            if (x.path("tomb").asBoolean(false)) {
                continue;
            }
            int id = x.path("id").asInt();
            JsonNode f = x.path("function");
            JsonNode param = f.path("parameters").path(0);
            Column col = null;
            if ("column".equalsIgnoreCase(param.path("type").asText())) {
                String[] tc = lower(param.path("value").asText()).split("\\.");
                col = new Column(-1, tc.length > 1 ? tc[tc.length - 2] : fact, tc[tc.length - 1]);
            }
            measures.put(id, new Measure(id, lower(x.path("name").asText()), f.path("expression").asText().toUpperCase(Locale.ROOT), col));
        }
        List<Layout> layouts = new ArrayList<>();
        for (String kind : List.of("indexes", "rule_based_index")) {
            for (JsonNode index : p.path(kind)) {
                for (JsonNode l : index.path("layouts")) {
                    List<Integer> cols = new ArrayList<>();
                    l.path("col_order").forEach(c -> cols.add(c.asInt()));
                    layouts.add(new Layout(l.path("id").asLong(), cols));
                }
            }
        }
        return new KylinModel(fact, joins, columns, computed, measures, layouts);
    }

    private static String lower(String s) {
        return s.toLowerCase(Locale.ROOT);
    }

    /** {@code db.table} or {@code table} as jitSQL's table name. */
    private static String table(String s) {
        String t = lower(s);
        return t.substring(t.lastIndexOf('.') + 1);
    }

    private static List<String> names(JsonNode a) {
        List<String> out = new ArrayList<>();
        a.forEach(n -> out.add(lower(n.asText())));
        return out;
    }

    /** The tables of the model: the fact table, then each lookup. */
    public List<String> tables() {
        List<String> out = new ArrayList<>();
        out.add(fact);
        joins.forEach(j -> out.add(j.table()));
        return out;
    }
}
