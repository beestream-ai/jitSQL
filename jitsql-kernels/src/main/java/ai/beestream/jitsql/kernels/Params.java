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
package ai.beestream.jitsql.kernels;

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
    /** Long slots per group of a partial-aggregation kernel (0: every slot is a sum). */
    public static final int WIDTH = 8;
    /** Slots per group that are sums; the rest, up to {@link #WIDTH}, keep their largest value. */
    public static final int SUM_WIDTH = 9;
    public static final int SIZE = 10;

    private Params() {
    }
}
