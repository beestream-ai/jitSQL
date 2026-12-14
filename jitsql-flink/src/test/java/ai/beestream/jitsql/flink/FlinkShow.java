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

import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.planner.operations.PlannerQueryOperation;

import ai.beestream.jitsql.bench.Tpch;
import ai.beestream.jitsql.calcite.JitsqlCalcite;
import ai.beestream.jitsql.calcite.PlanTranslator;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;

/** Prints Flink's plan of each query, normalized, and its jitSQL plan: {@code DATA SQLDIR q...}. */
public final class FlinkShow {
    public static void main(String[] args) throws Exception {
        Path data = Path.of(args[0]);
        TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        try (Engine engine = new Engine(Tpch.catalog(), data, Options.defaults())) {
            new JitsqlFlink(env, engine, data, Engine.Mode.CPU_RESIDENT);
            for (int i = 2; i < args.length; i++) {
                String text = Files.readString(Path.of(args[1], args[i] + ".sql")).strip();
                text = text.endsWith(";") ? text.substring(0, text.length() - 1) : text;
                PlannerQueryOperation q = (PlannerQueryOperation) ((TableEnvironmentImpl) env).getParser().parse(text).get(0);
                String name = args[i];
                JitsqlCalcite.withCalciteMetadata(q.getCalciteTree().getCluster(), () -> {
                    RelNode rel = JitsqlCalcite.normalize(q.getCalciteTree(), n -> engine.table(n).rows());
                    System.out.println("== " + name);
                    System.out.println(RelOptUtil.toString(rel));
                    try {
                        System.out.println(PlanTranslator.translate(rel, engine.catalog()).node());
                    } catch (RuntimeException e) {
                        System.out.println("not translated: " + e);
                    }
                    return null;
                });
            }
        }
    }
}
