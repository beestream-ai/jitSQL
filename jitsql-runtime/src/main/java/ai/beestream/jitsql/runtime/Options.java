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

/**
 * Execution settings.
 *
 * @param backend         TornadoVM backend index
 * @param device          device index within the backend
 * @param decodeThreads   host threads that decode Parquet
 * @param batchRows       streamed mode: rows per batch
 * @param rowsPerThread   rows one partial-aggregation thread reads; {@code 0} picks per mode (512 resident, 32 streamed)
 * @param cudaGraph       resident mode: replay the plan as a CUDA or HIP graph
 * @param profile         collect TornadoVM's copy and kernel times
 * @param batchFiles      device mode: files libcudf reads per batch
 * @param plans           device mode: execution plans reading batches at once
 */
public record Options(int backend, int device, int decodeThreads, int batchRows, int rowsPerThread, boolean cudaGraph, boolean profile, int batchFiles,
        int plans) {
    public static Options defaults() {
        return new Options(0, 0, Runtime.getRuntime().availableProcessors(), 1 << 24, 0, true, false, 16, 3);
    }

    public Options withBatchFiles(int n) {
        return new Options(backend, device, decodeThreads, batchRows, rowsPerThread, cudaGraph, profile, n, plans);
    }

    public Options withPlans(int n) {
        return new Options(backend, device, decodeThreads, batchRows, rowsPerThread, cudaGraph, profile, batchFiles, n);
    }

    public Options withDevice(int b, int d) {
        return new Options(b, d, decodeThreads, batchRows, rowsPerThread, cudaGraph, profile, batchFiles, plans);
    }

    public Options withDecodeThreads(int n) {
        return new Options(backend, device, n, batchRows, rowsPerThread, cudaGraph, profile, batchFiles, plans);
    }

    public Options withBatchRows(int n) {
        return new Options(backend, device, decodeThreads, n, rowsPerThread, cudaGraph, profile, batchFiles, plans);
    }

    public Options withRowsPerThread(int n) {
        return new Options(backend, device, decodeThreads, batchRows, n, cudaGraph, profile, batchFiles, plans);
    }

    public Options withCudaGraph(boolean on) {
        return new Options(backend, device, decodeThreads, batchRows, rowsPerThread, on, profile, batchFiles, plans);
    }

    public Options withProfile(boolean on) {
        return new Options(backend, device, decodeThreads, batchRows, rowsPerThread, cudaGraph, on, batchFiles, plans);
    }
}
