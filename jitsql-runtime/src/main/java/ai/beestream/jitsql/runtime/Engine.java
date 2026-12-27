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
package ai.beestream.jitsql.runtime;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import ai.beestream.jitsql.expr.AggregateKernel;
import ai.beestream.jitsql.expr.Expr;
import ai.beestream.jitsql.columnar.Batch;
import ai.beestream.jitsql.columnar.Catalog;
import ai.beestream.jitsql.columnar.TableDef;
import ai.beestream.jitsql.columnar.Column;
import ai.beestream.jitsql.parquet.ParquetTable;
import ai.beestream.jitsql.parquet.SourceTable;
import ai.beestream.jitsql.parquet.Table;
import ai.beestream.jitsql.parquet.TableSource;

/**
 * Runs plans over the Parquet tables of a data directory ({@code <data>/<table>/*.parquet}) on one TornadoVM
 * device.
 */
public final class Engine implements AutoCloseable {
    /** How a query gets its data to the device. */
    public enum Mode {
        /**
         * Decode and upload the tables once, when the query is prepared; each execution runs on device-resident
         * columns. The engine keeps one copy of each column on the device for all its resident queries.
         */
        RESIDENT,
        /** Each execution reads the files again, in batches, decoding one batch on the host while the GPU runs the previous one. */
        STREAMED,
        /**
         * Each execution reads the files again and decodes them on the GPU with libcudf, several batches at once;
         * needs TornadoVM's CUDA backend with its cudf library.
         */
        DEVICE,
        /** On the host's cores, no GPU: each execution reads and decodes the files again, as DuckDB does. */
        CPU,
        /** On the host's cores, no GPU: the tables are decoded into host memory once, when the query is prepared. */
        CPU_RESIDENT
    }

    private static final AtomicInteger GRAPHS = new AtomicInteger();

    private final Catalog catalog;
    private final Path data;
    private final Options options;
    private final Map<String, Table> tables = new ConcurrentHashMap<>();
    private final ExecutorService decodePool;
    private final DeviceTables deviceTables = new DeviceTables(this);
    private volatile long deviceLocalMemory;
    private volatile Boolean graphDevice;

    public Engine(Catalog catalog, Path data, Options options) {
        this.catalog = catalog;
        this.data = data;
        this.options = options;
        this.decodePool = Executors.newFixedThreadPool(options.decodeThreads(), r -> {
            Thread t = new Thread(r, "jitsql-decode");
            t.setDaemon(true);
            return t;
        });
    }

    public Catalog catalog() {
        return catalog;
    }

    public Options options() {
        return options;
    }

    /**
     * Local memory a work-group may use in {@code mode}: the device's, as TornadoVM reports it, for the device
     * modes, and {@link AggregateKernel#DEFAULT_LOCAL_MEMORY} on the host.
     */
    long localMemory(Mode mode) {
        if (mode == Mode.CPU || mode == Mode.CPU_RESIDENT) {
            return AggregateKernel.DEFAULT_LOCAL_MEMORY;
        }
        long m = deviceLocalMemory;
        if (m == 0) {
            m = uk.ac.manchester.tornado.api.TornadoExecutionPlan.getDevice(options.backend(), options.device()).getPhysicalDevice()
                    .getDeviceLocalMemorySize();
            if (m <= 0) {
                m = AggregateKernel.DEFAULT_LOCAL_MEMORY;
            }
            deviceLocalMemory = m;
        }
        return m;
    }

    /**
     * Whether resident plans replay as execution graphs: when {@link Options#cudaGraph} asks for it and the device
     * runs through TornadoVM's CUDA or HIP backend. Other backends (Metal, OpenCL) have no execution graphs, so
     * plans run without them there.
     */
    public boolean cudaGraph() {
        if (!options.cudaGraph()) {
            return false;
        }
        Boolean c = graphDevice;
        if (c == null) {
            var backend = uk.ac.manchester.tornado.api.TornadoExecutionPlan.getDevice(options.backend(), options.device())
                    .getTornadoVMBackend();
            c = backend == uk.ac.manchester.tornado.api.enums.TornadoVMBackendType.CUDA
                    || backend == uk.ac.manchester.tornado.api.enums.TornadoVMBackendType.HIP;
            graphDevice = c;
        }
        return c;
    }

    /** Columns kept on the device for every resident query of this engine. */
    DeviceTables deviceTables() {
        return deviceTables;
    }

    /** Device bytes of the columns resident queries share. */
    public long residentBytes() {
        return deviceTables.bytes();
    }

    /** The engine's worker threads ({@link Options#decodeThreads} of them): decoding, and kernels on the host. */
    ExecutorService pool() {
        return decodePool;
    }

    /**
     * The table {@code name}: a source registered with {@link #register}, else the Parquet directory of that
     * name under the engine's data directory, opened (footers read) on first use.
     */
    public Table table(String name) {
        return tables.computeIfAbsent(name, n -> {
            if (data == null) {
                throw new IllegalArgumentException("no table " + n + " registered, and the engine has no data directory");
            }
            return ParquetTable.open(catalog.table(n), data.resolve(n));
        });
    }

    /**
     * Reads table {@code source.def().name()} from {@code source} instead of a Parquet directory. Its columns
     * must match the catalog's table of that name. Register before preparing a plan that reads the table; a
     * table already read or registered is refused.
     */
    public Engine register(TableSource source) {
        TableDef def = source.def();
        TableDef cat = catalog.table(def.name());
        if (!cat.columns().equals(def.columns())) {
            throw new IllegalArgumentException("source for " + def.name() + " has columns " + def.columns() + ", the catalog " + cat.columns());
        }
        if (tables.putIfAbsent(def.name(), new SourceTable(source)) != null) {
            throw new IllegalStateException("table " + def.name() + " is already open");
        }
        return this;
    }

    /**
     * Generates the plan's device code and, in resident mode, decodes its tables. A part of the plan that occurs
     * more than once (equal {@link PlanNode}s, such as a result that a rollup aggregates at several levels or that
     * a query joins with itself) is prepared once and runs once per execution.
     */
    public Query prepare(PlanNode plan, Mode mode) {
        Shared shared = new Shared();
        Query q = prepare(plan, mode, shared);
        // Every execution starts a new run, so that each part runs again (once) whether or not it repeats.
        return new Query() {
            @Override
            public Result execute() {
                shared.run++;
                return q.execute();
            }

            @Override
            public Timings timings() {
                return q.timings();
            }
        };
    }

    /** The parts of one plan prepared so far, and the count of executions, which scopes their results. */
    private static final class Shared {
        final java.util.Map<PlanNode, SharedQuery> queries = new java.util.HashMap<>();
        long run;
    }

    /** A prepared part of a plan, run at most once per execution of the whole plan. */
    private static final class SharedQuery implements Query {
        private final Query query;
        private final Shared shared;
        private long run = -1;
        private Result result;
        private boolean hit;

        SharedQuery(Query query, Shared shared) {
            this.query = query;
            this.shared = shared;
        }

        @Override
        public Result execute() {
            hit = run == shared.run;
            if (!hit) {
                result = query.execute();
                run = shared.run;
            }
            return result;
        }

        @Override
        public Timings timings() {
            // A result used again cost nothing this time.
            return hit ? new Timings(0, 0, 0, 0, 0, 0) : query.timings();
        }
    }

    private Query prepare(PlanNode plan, Mode mode, Shared shared) {
        SharedQuery done = shared.queries.get(plan);
        if (done != null) {
            return done;
        }
        SharedQuery q = new SharedQuery(prepareOnce(plan, mode, shared), shared);
        shared.queries.put(plan, q);
        return q;
    }

    private Query prepareOnce(PlanNode plan, Mode mode, Shared shared) {
        if (plan instanceof PlanNode.Union u) {
            List<Query> qs = u.inputs().stream().map(i -> prepare(i, mode, shared)).toList();
            return new HostQuery(qs, rs -> ResultOps.union(rs));
        }
        if (plan instanceof PlanNode.Join j && ResultOps.producesResult(j.probe()) && (j.probeKeys().isEmpty() || ResultOps.producesResult(j.build()))) {
            // Both sides are results: a join on the host.
            List<Query> qs = List.of(prepare(j.probe(), mode, shared), prepare(j.build(), mode, shared));
            return new HostQuery(qs, rs -> ResultOps.hashJoin(rs.get(0), rs.get(1), j));
        }
        PlanNode.Aggregate single = ResultOps.isResultOp(plan) ? null : Singles.find(plan);
        if (single != null) {
            Query q = prepare(Singles.rewrite(plan), mode, shared);
            return new Query() {
                @Override
                public Result execute() {
                    return Singles.finish(single, q.execute());
                }

                @Override
                public Timings timings() {
                    return q.timings();
                }
            };
        }
        if (ResultOps.isResultOp(plan)) {
            Query q = prepare(ResultOps.input(plan), mode, shared);
            return new Query() {
                @Override
                public Result execute() {
                    return ResultOps.apply(plan, q.execute(), Engine.this);
                }

                @Override
                public Timings timings() {
                    return q.timings();
                }
            };
        }
        var nullable = Nulls.columns(this, plan);
        Nulls.Split split = Nulls.split(plan, nullable);
        if (split != null) {
            Query q = prepare(split.core(), mode, shared);
            return new Query() {
                @Override
                public Result execute() {
                    return split.finish().apply(q.execute());
                }

                @Override
                public Timings timings() {
                    return q.timings();
                }
            };
        }
        return prepareCore(Nulls.guardJoins(plan, nullable), mode);
    }

    /** Runs {@code inputs}, then combines their results on the host. */
    private static final class HostQuery implements Query {
        private final List<Query> inputs;
        private final java.util.function.Function<List<Result>, Result> combine;
        private Timings last;

        HostQuery(List<Query> inputs, java.util.function.Function<List<Result>, Result> combine) {
            this.inputs = inputs;
            this.combine = combine;
        }

        @Override
        public Result execute() {
            List<Result> rs = new ArrayList<>();
            long t0 = System.nanoTime();
            long decode = 0, gpu = 0, h2d = 0, kernel = 0, d2h = 0;
            for (Query q : inputs) {
                rs.add(q.execute());
                Timings t = q.timings();
                if (t != null) {
                    decode += t.decode();
                    gpu += t.gpu();
                    h2d += t.h2d();
                    kernel += t.kernel();
                    d2h += t.d2h();
                }
            }
            Result r = combine.apply(rs);
            last = new Timings(System.nanoTime() - t0, decode, gpu, h2d, kernel, d2h);
            return r;
        }

        @Override
        public Timings timings() {
            return last;
        }
    }

    private Query prepareCore(PlanNode plan, Mode mode) {
        boolean cpu = mode == Mode.CPU || mode == Mode.CPU_RESIDENT;
        if (mode == Mode.DEVICE || cpu || JoinPlan.hasJoin(plan) || wideGroups(plan)) {
            JoinPlan j = JoinPlan.of(plan, this, localMemory(mode));
            if (!cpu && j.manyGroupExtremes()) {
                // Many groups keep a minimum or maximum with an atomic maximum: TornadoVM's is 32-bit.
                if (!j.extremesFitInts()) {
                    throw new UnsupportedOperationException("MIN and MAX over many groups of values whose range spans more than 31 bits run in the CPU modes only");
                }
                if (mode != Mode.RESIDENT) {
                    throw new UnsupportedOperationException("MIN and MAX over many groups run in the resident and CPU modes only");
                }
            }
            Query q = switch (mode) {
                case RESIDENT -> new ResidentJoin(j, this);
                case STREAMED -> new StreamedJoin(j, this);
                case DEVICE -> new DeviceJoin(j, this);
                case CPU -> new CpuJoin(j, this, false);
                case CPU_RESIDENT -> new CpuJoin(j, this, true);
            };
            Expr having = j.hostHaving();
            if (having == null) {
                return q;
            }
            return new Query() {
                @Override
                public Result execute() {
                    return ResultOps.filter(q.execute(), having);
                }

                @Override
                public Timings timings() {
                    return q.timings();
                }
            };
        }
        AggregatePlan p = AggregatePlan.of(plan, this, localMemory(mode));
        return switch (mode) {
            case RESIDENT -> new ResidentAggregate(p, this);
            case STREAMED -> new StreamedAggregate(p, this);
            case DEVICE, CPU, CPU_RESIDENT -> throw new IllegalStateException();
        };
    }

    /** True if {@code plan} groups a scan by a column with too many values for per-thread sums. */
    private boolean wideGroups(PlanNode plan) {
        PlanNode n = plan;
        while (!(n instanceof PlanNode.Aggregate) && !(n instanceof PlanNode.Scan)) {
            n = switch (n) {
                case PlanNode.Sort s -> s.input();
                case PlanNode.Limit l -> l.input();
                case PlanNode.Filter f -> f.input();
                default -> plan;
            };
            if (n == plan) {
                return false;
            }
        }
        if (!(n instanceof PlanNode.Aggregate a)) {
            return false;
        }
        PlanNode in = a.input();
        while (in instanceof PlanNode.Filter f) {
            in = f.input();
        }
        if (!(in instanceof PlanNode.Scan s)) {
            return false;
        }
        Table t = table(s.table());
        return a.groupBy().stream().anyMatch(c -> !ai.beestream.jitsql.expr.Codegen.groupable(t.column(c)));
    }

    /** A process-unique task-graph name. */
    static String graphName(String prefix) {
        return prefix + GRAPHS.incrementAndGet();
    }

    /** Decodes {@code columns} of the row groups into {@code batch}, in order from row 0, on the decode threads. */
    void decode(Table table, List<Table.RowGroup> rowGroups, List<Column> columns, Batch batch) {
        decode(table, rowGroups, columns, batch, null);
    }

    /** As {@link #decode(Table, List, List, Batch)}, for the rows set in {@code sel} (null: every row). */
    void decode(Table table, List<Table.RowGroup> rowGroups, List<Column> columns, Batch batch, long[] sel) {
        List<Callable<Void>> tasks = new ArrayList<>();
        int off = 0;
        for (Table.RowGroup rg : rowGroups) {
            final int o = off;
            for (Column c : columns) {
                tasks.add(() -> {
                    table.decode(rg, c, batch.array(c.name()), o, sel);
                    return null;
                });
            }
            off += rg.rows();
        }
        batch.rows(off);
        try {
            for (Future<Void> f : decodePool.invokeAll(tasks)) {
                f.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof RuntimeException r ? r : new IllegalStateException(e.getCause());
        }
    }

    @Override
    public void close() {
        deviceTables.close();
        decodePool.shutdownNow();
    }
}
