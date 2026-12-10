package ai.beestream.jitexec.runtime;

/**
 * Execution settings.
 *
 * @param backend         TornadoVM backend index
 * @param device          device index within the backend
 * @param decodeThreads   host threads that decode Parquet
 * @param batchRows       streamed mode: rows per batch
 * @param rowsPerThread   rows one partial-aggregation thread reads; {@code 0} picks per mode (512 resident, 32 streamed)
 * @param cudaGraph       resident mode: replay the plan as a CUDA graph
 * @param profile         collect TornadoVM's copy and kernel times
 */
public record Options(int backend, int device, int decodeThreads, int batchRows, int rowsPerThread, boolean cudaGraph, boolean profile) {
    public static Options defaults() {
        return new Options(0, 0, Runtime.getRuntime().availableProcessors(), 1 << 24, 0, true, false);
    }

    public Options withDevice(int b, int d) {
        return new Options(b, d, decodeThreads, batchRows, rowsPerThread, cudaGraph, profile);
    }

    public Options withDecodeThreads(int n) {
        return new Options(backend, device, n, batchRows, rowsPerThread, cudaGraph, profile);
    }

    public Options withBatchRows(int n) {
        return new Options(backend, device, decodeThreads, n, rowsPerThread, cudaGraph, profile);
    }

    public Options withRowsPerThread(int n) {
        return new Options(backend, device, decodeThreads, batchRows, n, cudaGraph, profile);
    }

    public Options withCudaGraph(boolean on) {
        return new Options(backend, device, decodeThreads, batchRows, rowsPerThread, on, profile);
    }

    public Options withProfile(boolean on) {
        return new Options(backend, device, decodeThreads, batchRows, rowsPerThread, cudaGraph, on);
    }
}
