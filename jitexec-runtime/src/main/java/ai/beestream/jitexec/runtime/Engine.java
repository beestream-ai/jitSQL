package ai.beestream.jitexec.runtime;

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

import ai.beestream.jitexec.columnar.Batch;
import ai.beestream.jitexec.columnar.Catalog;
import ai.beestream.jitexec.columnar.Column;
import ai.beestream.jitexec.parquet.ParquetTable;

/**
 * Runs plans over the Parquet tables of a data directory ({@code <data>/<table>/*.parquet}) on one TornadoVM
 * device.
 */
public final class Engine implements AutoCloseable {
    /** How a query gets its data to the device. */
    public enum Mode {
        /** Decode and upload the tables once, when the query is prepared; each execution runs on device-resident columns. */
        RESIDENT,
        /** Each execution reads the files again, in batches, decoding one batch on the host while the GPU runs the previous one. */
        STREAMED,
        /**
         * Each execution reads the files again and decodes them on the GPU with libcudf, several batches at once;
         * needs TornadoVM's CUDA backend with its cudf library.
         */
        DEVICE
    }

    private static final AtomicInteger GRAPHS = new AtomicInteger();

    private final Catalog catalog;
    private final Path data;
    private final Options options;
    private final Map<String, ParquetTable> tables = new ConcurrentHashMap<>();
    private final ExecutorService decodePool;

    public Engine(Catalog catalog, Path data, Options options) {
        this.catalog = catalog;
        this.data = data;
        this.options = options;
        this.decodePool = Executors.newFixedThreadPool(options.decodeThreads(), r -> {
            Thread t = new Thread(r, "jitexec-decode");
            t.setDaemon(true);
            return t;
        });
    }

    public Options options() {
        return options;
    }

    /** The table's files, opened (footers read) on first use. */
    public ParquetTable table(String name) {
        return tables.computeIfAbsent(name, n -> ParquetTable.open(catalog.table(n), data.resolve(n)));
    }

    /** Generates the plan's device code and, in resident mode, decodes its tables. */
    public Query prepare(PlanNode plan, Mode mode) {
        if (plan instanceof PlanNode.Select s) {
            Query q = prepare(s.input(), mode);
            return new Query() {
                @Override
                public Result execute() {
                    Result r = q.execute();
                    int[] idx = s.columns().stream().mapToInt(c -> {
                        int i = r.columns().indexOf(c);
                        if (i < 0) {
                            throw new IllegalArgumentException("selected column " + c + " is not an output column");
                        }
                        return i;
                    }).toArray();
                    List<Object[]> rows = new ArrayList<>();
                    for (Object[] row : r.rows()) {
                        Object[] o = new Object[idx.length];
                        for (int i = 0; i < idx.length; i++) {
                            o[i] = row[idx[i]];
                        }
                        rows.add(o);
                    }
                    return new Result(s.columns(), rows);
                }

                @Override
                public Timings timings() {
                    return q.timings();
                }
            };
        }
        if (mode == Mode.DEVICE) {
            return new DeviceJoin(JoinPlan.of(plan, this), this);
        }
        if (JoinPlan.hasJoin(plan)) {
            JoinPlan j = JoinPlan.of(plan, this);
            return switch (mode) {
                case RESIDENT -> new ResidentJoin(j, this);
                case STREAMED -> new StreamedJoin(j, this);
                case DEVICE -> throw new IllegalStateException();
            };
        }
        AggregatePlan p = AggregatePlan.of(plan, this);
        return switch (mode) {
            case RESIDENT -> new ResidentAggregate(p, this);
            case STREAMED -> new StreamedAggregate(p, this);
            case DEVICE -> throw new IllegalStateException();
        };
    }

    /** A process-unique task-graph name. */
    static String graphName(String prefix) {
        return prefix + GRAPHS.incrementAndGet();
    }

    /** Decodes {@code columns} of the row groups into {@code batch}, in order from row 0, on the decode threads. */
    void decode(ParquetTable table, List<ParquetTable.RowGroup> rowGroups, List<Column> columns, Batch batch) {
        List<Callable<Void>> tasks = new ArrayList<>();
        int off = 0;
        for (ParquetTable.RowGroup rg : rowGroups) {
            final int o = off;
            for (Column c : columns) {
                tasks.add(() -> {
                    table.decode(rg, c, batch.array(c.name()), o);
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
        decodePool.shutdownNow();
    }
}
