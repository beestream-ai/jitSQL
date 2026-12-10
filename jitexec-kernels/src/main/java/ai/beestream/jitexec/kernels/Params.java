package ai.beestream.jitexec.kernels;

/**
 * Indexes into the {@code IntArray} of run-time parameters every kernel takes as its last argument. Sizes
 * that change from batch to batch live here, so one compiled kernel serves every batch.
 */
public final class Params {
    /** Rows of the current batch. */
    public static final int ROWS = 0;
    /** Threads of a partial-aggregation kernel; thread {@code t} reads rows {@code t, t + THREADS, ...}. */
    public static final int THREADS = 1;
    /** Long slots to reduce: groups times values per group. */
    public static final int SLOTS = 2;
    /** Partial threads per reduction chunk. */
    public static final int CHUNK_THREADS = 3;
    /** Reduction chunks per slot. */
    public static final int CHUNKS = 4;
    /** Threads of a grid-stride kernel. */
    public static final int GRID = 5;
    /** Elements a fill kernel sets. */
    public static final int FILL_N = 6;
    /** Value a fill kernel sets them to. */
    public static final int FILL_VALUE = 7;
    public static final int SIZE = 8;

    private Params() {
    }
}
