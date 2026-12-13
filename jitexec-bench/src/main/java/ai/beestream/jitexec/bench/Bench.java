package ai.beestream.jitexec.bench;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import ai.beestream.jitexec.runtime.Engine;
import ai.beestream.jitexec.runtime.Options;
import ai.beestream.jitexec.runtime.Query;
import ai.beestream.jitexec.runtime.Result;

/**
 * Runs TPC-H or TPC-DS plans and checks every answer.
 *
 * <pre>
 *   Bench [--suite tpch|tpcds] --data DIR --query Q[,Q...] (1, 3, 4, 5, 6, 10, 12, 14, 19) [--mode resident|streamed|device] [--batch-files 16] [--plans 3] [--runs 9] [--warmup 1] [--sf N] [--answers DIR]
 *         [--out FILE] [--device 0:0] [--threads N] [--batch-rows N] [--rows-per-thread N] [--cuda-graph true|false]
 *         [--profile]
 * </pre>
 *
 * Prepares every query first (resident ones share the engine's device columns), then runs each in turn. Prints
 * one JSON line per run. {@code --answers} names a directory of reference answers ({@code q01.csv}, ...
 * with a header line); numbers must match within 1e-9 relative, strings exactly.
 */
public final class Bench {
    private Bench() {
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--profile")) {
                a.put("profile", "true");
            } else {
                a.put(args[i].substring(2), args[++i]);
            }
        }
        int[] queries = Arrays.stream(a.get("query").split(",")).mapToInt(Integer::parseInt).toArray();
        Engine.Mode mode = Engine.Mode.valueOf(a.getOrDefault("mode", "resident").toUpperCase(Locale.ROOT));
        int runs = Integer.parseInt(a.getOrDefault("runs", "9"));
        int warmup = Integer.parseInt(a.getOrDefault("warmup", "1"));
        String[] dev = a.getOrDefault("device", "0:0").split(":");
        Options o = Options.defaults().withDevice(Integer.parseInt(dev[0]), Integer.parseInt(dev[1]))
                .withDecodeThreads(Integer.parseInt(a.getOrDefault("threads", String.valueOf(Runtime.getRuntime().availableProcessors()))))
                .withBatchRows(Integer.parseInt(a.getOrDefault("batch-rows", String.valueOf(1 << 24))))
                .withRowsPerThread(Integer.parseInt(a.getOrDefault("rows-per-thread", "0")))
                .withCudaGraph(Boolean.parseBoolean(a.getOrDefault("cuda-graph", String.valueOf(mode == Engine.Mode.RESIDENT))))
                .withProfile(a.containsKey("profile"))
                .withBatchFiles(Integer.parseInt(a.getOrDefault("batch-files", "16")))
                .withPlans(Integer.parseInt(a.getOrDefault("plans", "3")));
        Path out = a.containsKey("out") ? Path.of(a.get("out")) : null;

        boolean tpcds = a.getOrDefault("suite", "tpch").equals("tpcds");
        try (Engine engine = new Engine(tpcds ? Tpcds.catalog() : Tpch.catalog(), Path.of(a.get("data")), o)) {
            // Every query is prepared first, so resident ones share the engine's device columns.
            Query[] qs = new Query[queries.length];
            double[] prepareMs = new double[queries.length];
            for (int i = 0; i < queries.length; i++) {
                long p0 = System.nanoTime();
                qs[i] = engine.prepare(tpcds ? Tpcds.query(queries[i]) : Tpch.query(queries[i]), mode);
                prepareMs[i] = (System.nanoTime() - p0) / 1e6;
            }
            var ks = ai.beestream.jitexec.expr.KernelCompiler.stats();
            System.err.printf("jitexec: kernels compiled %d (%.0f ms), loaded from cache %d%n", ks.compiled(), ks.compileMs(), ks.fromDisk());
            double residentMb = engine.residentBytes() / 1048576.0;
            for (int i = 0; i < queries.length; i++) {
                int query = queries[i];
                Query q = qs[i];
                Path answer = a.containsKey("answers") ? Path.of(a.get("answers"), String.format(Locale.ROOT, "q%02d.csv", query)) : null;
                for (int run = 0; run < warmup + runs; run++) {
                    Result r = q.execute();
                    Query.Timings t = q.timings();
                    String ok = check(r, answer);
                    String line = String.format(Locale.ROOT,
                            "{\"engine\":\"jitexec\",\"sf\":%s,\"query\":%d,\"mode\":\"%s\",\"cuda_graph\":%b,\"run\":%d,\"warmup\":%b,\"ms\":%.1f,"
                                    + "\"decode_ms\":%.1f,\"gpu_ms\":%.1f,\"h2d_ms\":%.1f,\"kernel_ms\":%.1f,\"d2h_ms\":%.1f,\"profiled\":%b,"
                                    + "\"prepare_ms\":%.0f,\"resident_mb\":%.0f,\"queries\":%d,\"check\":\"%s\"}",
                            a.getOrDefault("sf", "0"), query, mode.name().toLowerCase(Locale.ROOT), o.cudaGraph(), run, run < warmup, t.total() / 1e6,
                            t.decode() / 1e6, t.gpu() / 1e6, t.h2d() / 1e6, t.kernel() / 1e6, t.d2h() / 1e6, o.profile(), prepareMs[i], residentMb,
                            queries.length, ok);
                    System.out.println(line);
                    if (out != null) {
                        Files.writeString(out, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                    }
                    if (run == 0) {
                        System.out.println("  " + r.columns());
                        r.rows().forEach(x -> System.out.println("  " + Arrays.toString(x)));
                    }
                }
            }
        }
        System.exit(0);
    }

    /** Compares a result with a CSV answer: same rows in order; numbers within 1e-9 relative, strings exactly. */
    static String check(Result r, Path csv) throws IOException {
        if (csv == null || !Files.exists(csv)) {
            return "no answer";
        }
        List<String[]> lines = csv(Files.readString(csv));
        if (lines.size() - 1 != r.rows().size()) {
            return "rows " + r.rows().size() + " vs " + (lines.size() - 1);
        }
        int bad = 0;
        double worst = 0;
        for (int i = 0; i < r.rows().size(); i++) {
            String[] want = lines.get(i + 1);
            Object[] got = r.rows().get(i);
            if (want.length != got.length) {
                return "columns " + got.length + " vs " + want.length;
            }
            for (int k = 0; k < got.length; k++) {
                // A CSV answer writes NULL as an empty field, the empty string as "".
                if (got[k] == null || want[k] == null) {
                    if (got[k] != null || want[k] != null) {
                        bad++;
                    }
                    continue;
                }
                if (!(got[k] instanceof Number)) {
                    if (!String.valueOf(got[k]).equals(want[k])) {
                        bad++;
                    }
                    continue;
                }
                double g = got[k] instanceof BigDecimal d ? d.doubleValue() : ((Number) got[k]).doubleValue();
                double w = Double.parseDouble(want[k]);
                double rel = Math.abs(g - w) / Math.max(1.0, Math.abs(w));
                worst = Math.max(worst, rel);
                if (rel > 1e-9) {
                    bad++;
                }
            }
        }
        return (bad == 0 ? "match" : bad + " fields differ") + String.format(Locale.ROOT, " (max rel %.1e)", worst);
    }

    /** The records of a CSV text: fields split at commas, a quoted field may hold commas, newlines and doubled quotes. */
    static List<String[]> csv(String text) {
        List<String[]> out = new java.util.ArrayList<>();
        List<String> rec = new java.util.ArrayList<>();
        StringBuilder f = new StringBuilder();
        boolean quoted = false;
        boolean wasQuoted = false;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (quoted) {
                if (c == '"' && i + 1 < text.length() && text.charAt(i + 1) == '"') {
                    f.append('"');
                    i++;
                } else if (c == '"') {
                    quoted = false;
                } else {
                    f.append(c);
                }
            } else if (c == '"') {
                quoted = true;
                wasQuoted = true;
            } else if (c == ',') {
                rec.add(field(f, wasQuoted));
                f.setLength(0);
                wasQuoted = false;
            } else if (c == '\n') {
                rec.add(field(f, wasQuoted));
                f.setLength(0);
                wasQuoted = false;
                out.add(rec.toArray(String[]::new));
                rec.clear();
            } else if (c != '\r') {
                f.append(c);
            }
        }
        if (f.length() > 0 || !rec.isEmpty()) {
            rec.add(field(f, wasQuoted));
            out.add(rec.toArray(String[]::new));
        }
        return out;
    }

    /** A field's text; an empty field is NULL unless quoted ({@code ""} is the empty string). */
    private static String field(StringBuilder f, boolean quoted) {
        return f.isEmpty() && !quoted ? null : f.toString();
    }

    static {
        Thread.setDefaultUncaughtExceptionHandler((th, e) -> {
            e.printStackTrace();
            System.exit(1);
        });
    }
}
