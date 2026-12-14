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

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import ai.beestream.jitsql.bench.Tpcds;
import ai.beestream.jitsql.bench.Tpch;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;

/**
 * Runs SQL files through {@link JitsqlFlink} in a local batch environment and writes each result as CSV:
 * {@code --suite tpch|tpcds --data DIR --sql DIR --out DIR --mode cpu_resident --runs N q1 q2 ...}.
 */
public final class FlinkBench {
    public static void main(String[] args) throws Exception {
        Map<String, String> a = new HashMap<>();
        List<String> queries = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith("--")) {
                a.put(args[i].substring(2), args[++i]);
            } else {
                queries.add(args[i]);
            }
        }
        Path data = Path.of(a.get("data"));
        boolean ds = "tpcds".equals(a.get("suite"));
        Engine.Mode mode = Engine.Mode.valueOf(a.getOrDefault("mode", "cpu_resident").toUpperCase(java.util.Locale.ROOT));
        int runs = Integer.parseInt(a.getOrDefault("runs", "1"));
        Path out = Path.of(a.get("out"));
        Files.createDirectories(out);
        org.apache.flink.configuration.Configuration conf = new org.apache.flink.configuration.Configuration();
        conf.setString("taskmanager.memory.network.min", "512mb");
        conf.setString("taskmanager.memory.network.max", "512mb");
        conf.setString("parallelism.default", a.getOrDefault("parallelism", "4"));
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.newInstance().inBatchMode().withConfiguration(conf).build());
        try (Engine engine = new Engine(ds ? Tpcds.catalog() : Tpch.catalog(), data, Options.defaults())) {
            JitsqlFlink jit = new JitsqlFlink(env, engine, data, mode);
            for (String q : queries) {
                String text = Files.readString(Path.of(a.get("sql"), q + ".sql"));
                try {
                    List<Row> rows = null;
                    List<String> cols = null;
                    double best = Double.MAX_VALUE;
                    for (int i = 0; i < runs; i++) {
                        long t0 = System.nanoTime();
                        Table t = jit.sqlQuery(text);
                        rows = new ArrayList<>();
                        try (CloseableIterator<Row> it = t.execute().collect()) {
                            it.forEachRemaining(rows::add);
                        }
                        best = Math.min(best, (System.nanoTime() - t0) / 1e6);
                        cols = t.getResolvedSchema().getColumnNames();
                    }
                    try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve(q + ".csv")))) {
                        w.println(String.join(",", cols));
                        for (Row row : rows) {
                            StringBuilder b = new StringBuilder();
                            for (int i = 0; i < row.getArity(); i++) {
                                Object f = row.getField(i);
                                String v = f == null ? "" : f.toString();
                                if (v.contains(",") || v.contains("\"")) {
                                    v = "\"" + v.replace("\"", "\"\"") + "\"";
                                }
                                b.append(i == 0 ? "" : ",").append(v);
                            }
                            w.println(b);
                        }
                    }
                    System.out.printf("{\"query\":\"%s\",\"ms\":%.1f,\"rows\":%d,\"whole\":%s,\"offloaded\":\"%s\",\"refused\":\"%s\"}%n", q, best, rows.size(), jit.ranWhole(),
                            String.join(" ", jit.offloaded()),
                            jit.refused().isEmpty() ? "" : jit.refused().get(0).replace('"', '\'').replace('\n', ' '));
                } catch (Throwable e) {
                    Throwable root = e;
                    while (root.getCause() != null) {
                        root = root.getCause();
                    }
                    String m = e + " / " + root;
                    System.out.printf("{\"query\":\"%s\",\"error\":\"%s\"}%n", q, m.substring(0, Math.min(300, m.length())).replace('"', '\'').replace('\n', ' '));
                }
            }
        }
    }
}
