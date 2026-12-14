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

import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import ai.beestream.jitsql.bench.Tpch;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Result;

/**
 * Runs SQL files against a Kylin cube's layouts and writes each result as CSV:
 * {@code --model JSON --index JSON --segment DIR --sql DIR --out DIR --mode cpu_resident --runs N q1 q2 ...}.
 * The model's source tables are TPC-H's.
 */
public final class KylinBench {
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
        Engine.Mode mode = Engine.Mode.valueOf(a.getOrDefault("mode", "cpu_resident").toUpperCase(java.util.Locale.ROOT));
        int runs = Integer.parseInt(a.getOrDefault("runs", "1"));
        Path out = Path.of(a.get("out"));
        Files.createDirectories(out);
        KylinModel model = KylinModel.read(Path.of(a.get("model")), Path.of(a.get("index")));
        try (KylinCube cube = new KylinCube(model, Tpch.catalog(), Path.of(a.get("segment")), mode)) {
            for (String q : queries) {
                String text = Files.readString(Path.of(a.get("sql"), q + ".sql"));
                try {
                    Result r = null;
                    double best = Double.MAX_VALUE;
                    for (int i = 0; i < runs; i++) {
                        long t0 = System.nanoTime();
                        r = cube.query(text);
                        best = Math.min(best, (System.nanoTime() - t0) / 1e6);
                    }
                    try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve(q + ".csv")))) {
                        w.println(String.join(",", r.columns()));
                        for (Object[] row : r.rows()) {
                            StringBuilder b = new StringBuilder();
                            for (int i = 0; i < row.length; i++) {
                                b.append(i == 0 ? "" : ",").append(row[i] == null ? "" : row[i].toString());
                            }
                            w.println(b);
                        }
                    }
                    System.out.printf("{\"query\":\"%s\",\"ms\":%.1f,\"rows\":%d,\"layout\":%d}%n", q, best, r.rows().size(), cube.lastLayout());
                } catch (Exception e) {
                    String m = String.valueOf(e);
                    System.out.printf("{\"query\":\"%s\",\"error\":\"%s\"}%n", q, m.substring(0, Math.min(300, m.length())).replace('"', '\'').replace('\n', ' '));
                }
            }
        }
    }
}
