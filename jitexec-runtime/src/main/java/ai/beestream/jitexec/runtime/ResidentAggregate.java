package ai.beestream.jitexec.runtime;

import java.math.BigInteger;
import java.util.Arrays;

import ai.beestream.jitexec.columnar.Batch;
import ai.beestream.jitexec.kernels.Params;
import ai.beestream.jitexec.kernels.Reduce;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.TornadoExecutionResult;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.enums.ProfilerMode;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * An aggregate over a whole table held on the device. Preparing decodes every needed column of the table
 * once; the first execution uploads them, and later ones run on the resident columns and download only the
 * reduced slots.
 */
final class ResidentAggregate implements Query {
    private final AggregatePlan p;
    private final Options o;
    private final TornadoExecutionPlan plan;
    private final LongArray out;
    private final Launch launch;
    /** Host decode time of the table, when prepared. */
    final long decodeNs;
    private Timings last;

    ResidentAggregate(AggregatePlan p, Engine engine) {
        this.p = p;
        this.o = engine.options();
        int rows = Math.toIntExact(p.table.rows());
        Batch batch = new Batch(p.columns, rows);
        long d0 = System.nanoTime();
        engine.decode(p.table, p.table.rowGroups(), p.columns, batch);
        decodeNs = System.nanoTime() - d0;

        int rpt = o.rowsPerThread() > 0 ? o.rowsPerThread() : 512;
        launch = Launch.of(rows, rpt, p.kernel);
        IntArray params = new IntArray(Params.SIZE);
        launch.set(params, p.kernel);
        LongArray partials = new LongArray(p.kernel.slots * launch.threads());
        out = new LongArray(p.kernel.slots * launch.chunks());

        String name = Engine.graphName("resident");
        TaskGraph g = new TaskGraph(name);
        KernelContext ctx = new KernelContext();
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, batch.arrays());
        g.transferToDevice(DataTransferMode.FIRST_EXECUTION, params, partials);
        p.kernel.addTo(g, "partial", ctx, batch.arrays(), partials, params);
        g.task("reduce", Reduce::chunks, ctx, partials, out, params);
        g.transferToHost(DataTransferMode.EVERY_EXECUTION, out);
        WorkerGrid1D pg = new WorkerGrid1D(p.kernel.local);
        WorkerGrid1D rg = new WorkerGrid1D(Reduce.LOCAL);
        launch.grids(pg, rg, p.kernel);
        GridScheduler gs = new GridScheduler();
        gs.addWorkerGrid(name + ".partial", pg);
        gs.addWorkerGrid(name + ".reduce", rg);
        TornadoExecutionPlan ep = new TornadoExecutionPlan(g.snapshot()).withGridScheduler(gs)
                .withDevice(TornadoExecutionPlan.getDevice(o.backend(), o.device())).withoutIntraPlanConcurrency();
        if (o.cudaGraph()) {
            ep = ep.withCUDAGraph();
        }
        plan = o.profile() ? ep.withProfiler(ProfilerMode.SILENT) : ep;
    }

    @Override
    public Result execute() {
        long t0 = System.nanoTime();
        TornadoExecutionResult r = plan.execute();
        long gpu = System.nanoTime() - t0;
        BigInteger[] totals = new BigInteger[p.kernel.slots];
        Arrays.fill(totals, BigInteger.ZERO);
        AggregatePlan.addChunks(totals, out, launch.chunks());
        Result res = p.finish(totals);
        long h2d = 0, kernel = 0, d2h = 0;
        if (o.profile()) {
            var pr = r.getProfilerResult();
            h2d = pr.getDeviceWriteTime();
            kernel = pr.getDeviceKernelTime();
            d2h = pr.getDeviceReadTime();
        }
        last = new Timings(System.nanoTime() - t0, 0, gpu, h2d, kernel, d2h);
        return res;
    }

    @Override
    public Timings timings() {
        return last;
    }
}
