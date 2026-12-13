package ai.beestream.jitsql.calcite;

import java.nio.file.Files;
import java.nio.file.Path;

import org.apache.calcite.plan.RelOptUtil;

import ai.beestream.jitsql.bench.Tpch;
import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;

/** Prints Calcite's logical plan for SQL files, as {@link JitsqlCalcite} hands it to the translator: {@code DATA SQLDIR q...}. */
public final class ShowPlan {
    public static void main(String[] args) throws Exception {
        Path data = Path.of(args[0]);
        try (Engine engine = new Engine(Tpch.catalog(), data, Options.defaults());
             JitsqlCalcite sql = new JitsqlCalcite(engine, data, Engine.Mode.CPU_RESIDENT)) {
            for (int i = 2; i < args.length; i++) {
                System.out.println("== " + args[i]);
                var rel = sql.plan(Files.readString(Path.of(args[1], args[i] + ".sql")));
                System.out.println(RelOptUtil.toString(rel));
                try {
                    System.out.println(PlanTranslator.translate(rel, engine.catalog()).node());
                } catch (RuntimeException e) {
                    System.out.println("not translated: " + e);
                }
            }
        }
    }
}
