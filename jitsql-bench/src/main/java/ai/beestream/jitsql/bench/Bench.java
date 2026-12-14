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
package ai.beestream.jitsql.bench;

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

import ai.beestream.jitsql.runtime.Engine;
import ai.beestream.jitsql.runtime.Options;
import ai.beestream.jitsql.runtime.PlanNode;
import ai.beestream.jitsql.runtime.Query;
import ai.beestream.jitsql.runtime.Result;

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
            if (a.getOrDefault("source", "parquet").equals("memory")) {
                // Every table copied into Java arrays and read through a TableSource, not the files.
                for (var t : engine.catalog().tables()) {
                    if (java.nio.file.Files.isDirectory(Path.of(a.get("data"), t.name()))) {
                        var copy = ai.beestream.jitsql.parquet.MemorySource.copyOf(ai.beestream.jitsql.parquet.ParquetTable.open(t, Path.of(a.get("data"), t.name())), 1 << 20);
                        engine.register(copy);
                    }
                }
            }
            // Every query is prepared first, so resident ones share the engine's device columns.
            Query[] qs = new Query[queries.length];
            PlanNode[] plans = new PlanNode[queries.length];
            double[] prepareMs = new double[queries.length];
            for (int i = 0; i < queries.length; i++) {
                long p0 = System.nanoTime();
                plans[i] = tpcds ? Tpcds.query(queries[i]) : Tpch.query(queries[i]);
                qs[i] = engine.prepare(plans[i], mode);
                prepareMs[i] = (System.nanoTime() - p0) / 1e6;
            }
            var ks = ai.beestream.jitsql.expr.KernelCompiler.stats();
            System.err.printf("jitSQL: kernels compiled %d (%.0f ms), loaded from cache %d%n", ks.compiled(), ks.compileMs(), ks.fromDisk());
            double residentMb = engine.residentBytes() / 1048576.0;
            for (int i = 0; i < queries.length; i++) {
                int query = queries[i];
                Query q = qs[i];
                Path answer = a.containsKey("answers") ? Path.of(a.get("answers"), String.format(Locale.ROOT, "q%02d.csv", query)) : null;
                for (int run = 0; run < warmup + runs; run++) {
                    Result r = q.execute();
                    Query.Timings t = q.timings();
                    String ok = check(r, answer, plans[i]);
                    String line = String.format(Locale.ROOT,
                            "{\"engine\":\"jitsql\",\"sf\":%s,\"query\":%d,\"mode\":\"%s\",\"cuda_graph\":%b,\"run\":%d,\"warmup\":%b,\"ms\":%.1f,"
                                    + "\"decode_ms\":%.1f,\"gpu_ms\":%.1f,\"h2d_ms\":%.1f,\"kernel_ms\":%.1f,\"d2h_ms\":%.1f,\"profiled\":%b,"
                                    + "\"prepare_ms\":%.0f,\"resident_mb\":%.0f,\"queries\":%d,\"check\":\"%s\"}",
                            a.getOrDefault("sf", "0"), query, mode.name().toLowerCase(Locale.ROOT), mode == Engine.Mode.RESIDENT && engine.cudaGraph(), run, run < warmup, t.total() / 1e6,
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

    /**
     * Compares a result with a CSV answer: same rows in order; numbers within 1e-9 relative, strings exactly.
     * Rows that tie on the plan's final sort keys may come in any order, as SQL leaves it open; where a limit
     * cuts through such a tie, the rows kept from it may differ too, as long as they tie.
     */
    static String check(Result r, Path csv, PlanNode plan) throws IOException {
        if (csv == null || !Files.exists(csv)) {
            return "no answer";
        }
        List<String[]> lines = csv(Files.readString(csv));
        if (lines.size() - 1 != r.rows().size()) {
            return "rows " + r.rows().size() + " vs " + (lines.size() - 1);
        }
        List<String[]> want = lines.subList(1, lines.size());
        double[] worst = {0};
        int bad = 0;
        for (int i = 0; i < want.size(); i++) {
            if (want.get(i).length != r.rows().get(i).length) {
                return "columns " + r.rows().get(i).length + " vs " + want.get(i).length;
            }
            bad += differences(r.rows().get(i), want.get(i), worst);
        }
        if (bad == 0) {
            return String.format(Locale.ROOT, "match (max rel %.1e)", worst[0]);
        }
        int[] keys = sortKeys(plan, r.columns());
        if (keys.length > 0 && tiesOnly(r.rows(), want, keys, want.size() == limit(plan))) {
            return "match, ties reordered";
        }
        return bad + " fields differ" + String.format(Locale.ROOT, " (max rel %.1e)", worst[0]);
    }

    /** Fields of {@code got} that differ from {@code want}; the largest relative difference of numbers goes to {@code worst[0]}. */
    private static int differences(Object[] got, String[] want, double[] worst) {
        int bad = 0;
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
            worst[0] = Math.max(worst[0], rel);
            if (rel > 1e-9) {
                bad++;
            }
        }
        return bad;
    }

    /**
     * True if {@code got} differs from {@code want} only in the order of rows that tie on {@code keys}: each
     * run of answer rows with equal keys holds the same rows in {@code got}, in any order. The last run, if the
     * limit cut it ({@code limited}: the answer has as many rows as the limit), needs only the same keys.
     */
    static boolean tiesOnly(List<Object[]> got, List<String[]> want, int[] keys, boolean limited) {
        double[] ignore = {0};
        for (int i = 0; i < want.size(); ) {
            int j = i + 1;
            while (j < want.size() && sameKeys(want.get(i), want.get(j), keys)) {
                j++;
            }
            boolean cut = limited && j == want.size();
            boolean[] used = new boolean[j - i];
            for (int g = i; g < j; g++) {
                if (differences(keyFields(got.get(g), keys), keyFields(want.get(i), keys), ignore) > 0) {
                    return false;
                }
                if (cut) {
                    continue;
                }
                boolean found = false;
                for (int w = i; w < j && !found; w++) {
                    if (!used[w - i] && differences(got.get(g), want.get(w), ignore) == 0) {
                        used[w - i] = true;
                        found = true;
                    }
                }
                if (!found) {
                    return false;
                }
            }
            i = j;
        }
        return true;
    }

    /** Equal keys: strings exactly, numbers within 1e-9 relative (the answer's doubles round differently). */
    private static boolean sameKeys(String[] a, String[] b, int[] keys) {
        for (int k : keys) {
            if (java.util.Objects.equals(a[k], b[k])) {
                continue;
            }
            if (a[k] == null || b[k] == null) {
                return false;
            }
            try {
                double x = Double.parseDouble(a[k]);
                double y = Double.parseDouble(b[k]);
                if (Math.abs(x - y) > 1e-9 * Math.max(1.0, Math.abs(y))) {
                    return false;
                }
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return true;
    }

    private static Object[] keyFields(Object[] row, int[] keys) {
        Object[] out = new Object[keys.length];
        for (int i = 0; i < keys.length; i++) {
            out[i] = row[keys[i]];
        }
        return out;
    }

    private static String[] keyFields(String[] row, int[] keys) {
        String[] out = new String[keys.length];
        for (int i = 0; i < keys.length; i++) {
            out[i] = row[keys[i]];
        }
        return out;
    }

    /**
     * The result columns of the plan's final sort keys, as far as they are result columns: ties are judged on
     * that prefix of the keys, which can only make the tie runs longer.
     */
    static int[] sortKeys(PlanNode plan, List<String> columns) {
        PlanNode n = plan;
        while (!(n instanceof PlanNode.Sort)) {
            n = switch (n) {
                case PlanNode.Limit l -> l.input();
                case PlanNode.Select s -> s.input();
                case PlanNode.Project p -> p.input();
                default -> null;
            };
            if (n == null) {
                return new int[0];
            }
        }
        List<Integer> out = new java.util.ArrayList<>();
        for (String k : ((PlanNode.Sort) n).by()) {
            String name = k.startsWith("-") ? k.substring(1) : k;
            int sp = name.indexOf(' ');
            int at = columns.indexOf(sp < 0 ? name : name.substring(0, sp));
            if (at < 0) {
                break;
            }
            out.add(at);
        }
        return out.stream().mapToInt(Integer::intValue).toArray();
    }

    /** The limit applied after the plan's final sort, or -1 if there is none. */
    static long limit(PlanNode plan) {
        for (PlanNode n = plan; n != null; ) {
            if (n instanceof PlanNode.Limit l) {
                return l.n();
            }
            n = switch (n) {
                case PlanNode.Select s -> s.input();
                case PlanNode.Project p -> p.input();
                default -> null;
            };
        }
        return -1;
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
