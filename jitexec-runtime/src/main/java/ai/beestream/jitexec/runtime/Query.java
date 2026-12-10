package ai.beestream.jitexec.runtime;

/** A plan ready to run: device code generated, and for resident mode the tables decoded. */
public interface Query {
    /** Runs the query once. */
    Result execute();

    /** Times of the last {@link #execute}. */
    Timings timings();

    /**
     * Wall times of one execution, in ns. {@code decode} is host Parquet decoding (wall, overlapping the GPU in
     * streamed mode); {@code h2d}, {@code kernel} and {@code d2h} are TornadoVM's device times, with profiling on.
     */
    record Timings(long total, long decode, long gpu, long h2d, long kernel, long d2h) {
    }
}
