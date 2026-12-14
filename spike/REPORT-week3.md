<!--
  Copyright (c) 2026 Beestream Ltd.

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Spike week 3: joins (Q3, Q12) and device-resident mode

Date: 2026-12-09. Host: caprica (128 × Neoverse-N1, A100 80 GB PCIe Gen4 x16), TornadoVM 8.2.0 (CUDA release build; first run on an 8.0.1 development build, see below),
JDK 25. Same Parquet files and DuckDB answers as weeks 1 and 2.

## What was built

All four spike queries now run as whole-table plans (`harness/src/vxspike/Resident.java`,
`JoinKernels.java`): every column a query needs is decoded into one TornadoVM array per column (the
narrow wire types of week 2), and the query is one task graph.

| Query | Device plan |
|---|---|
| Q1 | fused filter + group-by partial aggregate (per-thread sums in shared memory), then a chunked slot reduction |
| Q6 | fused filter + sum, then the chunked reduction |
| Q3 | build `customer` (segment = BUILDING), build `orders` (date < 1995-03-15, customer in segment), probe `lineitem` (ship date > 1995-03-15) adding revenue per order with a 64-bit `atomicAdd`, per-thread top 10, host merge of the candidates |
| Q12 | build `orders` (priority high or not), probe `lineitem` with the ship-mode and date filters into four per-thread counters, chunked reduction |

Two modes:

- **Resident**: tables decoded and uploaded once, before timing. Each timed run executes the captured
  task graph (zeroing of the work arrays, builds, probe, aggregation, top-N) replayed as one CUDA graph,
  downloads the result, and finishes on the host.
- **End to end (e2e)**: each run decodes the Parquet files, uploads every column, then executes. For
  Q1 and Q6 the week-2 batched pipeline (decode overlapped with the GPU) is the end-to-end path.

### Joins are array-mode

TornadoVM (8.0.1 through the 8.2.1 development build) has global `atomicAdd` on `IntArray` and `LongArray`, but no global compare-and-swap
(only on local arrays), and `atomicAdd` returns nothing. A device hash table needs one of the two to
claim a slot, so it cannot be built in a kernel today. The joins therefore use array mode, as Velox's
`HashTable` does for small key ranges: the build side is a dense array indexed by the key.

The order key array has 600M + 1 entries at SF100. Q3's working set there is about 15 GB on the device:
inputs plus a 1.2 GB date-by-order array, a 0.6 GB priority array and a 4.8 GB revenue array. That
fits an 80 GB A100 but does not generalise: keys with a wide range need a real hash table. Global
`atomicCAS` (and an `atomicAdd` that returns the old value) go on the TornadoVM upstream list.

### Exactness

Sums are 64-bit integers of cents (1e-2), cents × (100 − discount) (1e-4) and the Q1 charge (1e-6).
The reduction adds at most 2^25 rows per 64-bit partial ("chunks"), so it cannot overflow; the host adds
the chunks as `BigInteger`. Narrow-type conversions are checked value by value at decode, and keys and
dates are range-checked before they index device arrays.

## Correctness

All four queries match DuckDB's answers in every run, at SF10 and SF100, in both modes (Q3: keys,
dates and priorities exact, revenue within 2.4e-16 relative; Q12 exact; Q1 within 1.7e-13; Q6 within
1.5e-16). CUDA graph replay was checked against plain execution: same answers, and the profiled runs
without graphs show the kernels running every time.

## Results

Medians of 9 warm runs, ms. The first (cold) run is reported apart.

### SF100

| Query | Resident (CUDA graph) | Resident, kernels only¹ | End to end | DuckDB | Velox CPU | Velox cuDF | jitSparkSql |
|---|---|---|---|---|---|---|---|
| Q1 | **15** | 14.5 | 1514² | 456 | 935 | 1590 | 3937 |
| Q3 | **36** | 35 | 1211³ | 866 | 1760 | 1310 | 7838 |
| Q6 | **4.3** | 4.2 | 1248² | 436 | 358 | 915 | 3077 |
| Q12 | **7.5** | 7.4 | 853³ | 550 | 643 | 1370 | 3514 |

### SF10

| Query | Resident (CUDA graph) | Resident, kernels only¹ | End to end | DuckDB | Velox CPU | Velox cuDF | jitSparkSql |
|---|---|---|---|---|---|---|---|
| Q1 | **2.2** | 2.0 | 183² | 61 | 134 | 486 | 913 |
| Q3 | **5.3** | 3.9 | 128³ | 117 | 542 | 249 | 1263 |
| Q6 | **0.8** | 0.8 | 148² | 46 | 64 | 172 | 657 |
| Q12 | **1.2** | 1.2 | 97³ | 109 | 137 | 330 | 1152 |

¹ Device kernel time from the profiled runs without CUDA graphs.
² Week-2 batched pipeline (narrow wire, decode overlapped with the GPU).
³ Pipelined join path (`--mode pipelined`, below).

### Decode overlapped with the GPU for the joins

`--mode pipelined` runs Q3 and Q12 end to end in two stages. It decodes the build tables (customer and
orders), then starts the build plan on the GPU. While that runs, it streams lineitem in batches of 16M
rows through two buffer sets: the CPU decodes batch i+1 while the GPU probes batch i. The build plan
keeps its key-indexed arrays on the device (`persistOnDevice`); the two probe plans and Q3's top-N plan
consume them (`consumeFromDevice`), so nothing returns to the host between stages. Q3's revenue array
accumulates on the device over all batches; Q12's counts come back per batch.

| SF | Query | Serial e2e | Pipelined | Gain | Pipelined: decode wall / GPU wall |
|---|---|---|---|---|---|
| 10 | Q3 | 147 | 128 | 13% | 111 / 85 |
| 10 | Q12 | 116 | 97 | 17% | 80 / 74 |
| 100 | Q3 | 1418 | 1211 | 15% | 1081 / 780 |
| 100 | Q12 | 1110 | 853 | 23% | 800 / 702 |

Medians of 9 runs after 3 warm-up runs; all answers match DuckDB. The pipelined runs are now bound by
decode: the total is within 10–15% of the decode wall time. Decode itself slows by about 25% when it
runs next to the GPU work (the CPU staging threads and the transfer driver compete with it), and the GPU
wall grows because each batch now pays its own launch and copy cost. A faster decoder is the next lever
for every end-to-end number.

Cold first runs (JIT compile of the kernels, CUDA graph capture, first upload) take 0.8–1.7 s at SF100.
Decoding and staging the tables before the first run takes 2.3–3.1 s.

## Findings

- **Resident mode is what makes the GPU worth it.** With the tables on the device, the four queries
  take 4–36 ms at SF100: 24× (Q3) to 83× (Q6) faster than the best CPU engine, and 36× to 213×
  faster than Velox cuDF. The resident comparison is not like for like: the CPU engines read from the
  OS page cache and decode every time (Velox CPU has no resident mode; its hot-cache run is the
  counterpart). It shows the ceiling once data stays on the GPU, as in a cached or streaming deployment.
- **End to end, the spike beats the GPU competitor but not the CPU engines.** At SF100 it beats
  Velox cuDF on Q1, Q3 (1211 against 1310 ms) and Q12 (853 against 1370 ms), and is 1.4× slower on Q6.
  It beats Velox CPU on Q3 only, and DuckDB on none. CPU decode is the cost: every end-to-end path is
  now decode-bound.
- **CUDA graphs help little at this size**: 1–3 ms per query, which matters at SF10 (Q6 1.8 → 0.8 ms)
  and is noise at SF100. Per-launch overhead is not the bottleneck; kernel time and bandwidth are.
- **Q1's kernel was slow, and is fixed.** The first version took 82 ms for 600M rows (about 6 GB
  read, about 75 GB/s, against about 1.1 TB/s for Q6): it kept 36 partial sums per thread in global
  memory and read and wrote them for every row. The sums now live in shared memory (36 slots × 128
  threads per work group, 36 KB) and go to global memory once, at the end: 14.5 ms at SF100 (5.7×) and
  2.0 ms at SF10 (`Kernels.q1s`; `-Dvx.q1=global` runs the old one). In the batched end-to-end path the
  kernel drops from 113 to 49 ms, but that path is bound by decode, so its total barely moves.
- **Q3's host merge of 164k top-N candidates** first took 3.6–10 ms, varying run to run as the JIT
  compiled its element-by-element reads of the native arrays differently. Bulk copies of the candidate
  arrays brought it to about 0.7 ms. A device-side second top-N pass would remove it altogether.
- **TornadoVM gaps found**: no global compare-and-swap, no value-returning `atomicAdd` (both block a
  general device hash table and stream compaction), and, in 8.0.1, no cross-plan buffer sharing
  (each resident query uploads its own copy of the columns). 8.2.0 adds cross-plan sharing, which
  the shared mode below uses.

## Shared tables (cross-plan buffers, TornadoVM 8.2.0)

`--mode shared --queries 1,3,6,12` loads every column the four queries need once and keeps it on the
device in a producer plan; the four query plans consume those buffers (`consumeFromDevice(producer,
…)`) instead of uploading their own copies. The producer has one tiny task per column that reads
element 0, because a plan only allocates buffers some task references, and it calls `persistOnDevice`.
Queries run in rounds (each query once per round).

| | SF10 | SF100 |
|---|---|---|
| Table columns on the device | 17 columns, 1.33 GB | 17 columns, 13.28 GB |
| Upload, once | 0.64–0.65 s | 1.39–1.54 s |
| Peak GPU memory, shared (all four queries) | 2.6 GB | 20.5 GB |
| Peak GPU memory, four separate resident runs (sum) | 5.6 GB | 34.8 GB |

Per-query peaks at SF100, separate runs: Q1 6.6 GB, Q3 14.8 GB, Q6 5.2 GB, Q12 8.2 GB (peaks sampled
with `nvidia-smi` every 100 ms; each includes the CUDA context). With sharing, the four queries together
need 41% less device memory than they would separately, and the tables cross PCIe once instead of four
times. Query times are unchanged (9 rounds, medians, ms):

| SF | Mode | Q1 | Q3 | Q6 | Q12 |
|---|---|---|---|---|---|
| 10 | separate resident | 2.2 | 4.7 | 0.8 | 1.2 |
| 10 | shared | 2.2 | 4.7 | 0.9 | 1.2 |
| 100 | separate resident | 14.9 | 36.1 | 4.3 | 7.4 |
| 100 | shared | 14.9 | 36.2 | 4.4 | 7.5 |

All answers match DuckDB. `getCurrentDeviceMemoryUsage()` does not report the shared buffers in a
useful way (it gave 0.06 GB for the producer), so the memory figures come from `nvidia-smi`.

## TornadoVM 8.0.1 and 8.2.0

The first campaign ran on jitSparkSql's TornadoVM SDK, a CUDA development build of 2026-10-28 (8.0.1-dev,
`f8d63a9`). The harness now defaults to the 8.2.0 release (`scripts/harness.sh`, `TVM_SDK` overrides it),
and every result line records the version (`tornadovm`). Nothing in the harness changed for 8.2.0;
jitSparkSql's kernel jar, built against 8.0.1, runs unchanged.

Every query and mode was rerun on 8.2.0 (9 runs each). All answers still match DuckDB. Medians, ms:

| SF | Query | Mode | 8.0.1 | 8.2.0 |
|---|---|---|---|---|
| 10 | Q1 | batched e2e | 182 | 176 |
| 10 | Q6 | batched e2e | 148 | 151 |
| 10 | Q3 | e2e | 149 | 151 |
| 10 | Q12 | e2e | 120 | 114 |
| 10 | Q1 / Q6 / Q12 | resident | 4.6 / 0.8 / 1.2 | 4.5 / 0.8 / 1.2 |
| 100 | Q1 | batched e2e | 1526 | 1527 |
| 100 | Q6 | batched e2e | 1248 | 1259 |
| 100 | Q3 | e2e | 1424 | 1424 |
| 100 | Q12 | e2e | 1161 | 1162 |
| 100 | Q1 / Q3 / Q6 / Q12 | resident (first Q1 kernel) | 82.4 / 36.6 / 4.3 / 7.5 | 82.5 / 36.0 / 4.4 / 7.4 |

The two versions perform the same on this workload (within 4%, mostly within 1%); kernel, upload and
download times from the profiled runs match. Q3 resident on 8.2.0 is after the host-merge fix above;
GPU time is the same on both (3.9 ms at SF10, 35.4 ms at SF100).

## What is left for the gate (week 4)

1. Measurement campaign on the A100 and the RTX 5070 Ti (SF10 on the device), one Nsight Systems trace
   per query.
2. Gate decision. The resident results argue for "go" for a device-resident or streaming engine; the
   end-to-end results argue against selling it as a drop-in replacement for a CPU engine over Parquet
   files.

## Reproduce

```bash
bash ~/vx/scripts/harness.sh build
DEVMEM=56GB HEAP=24g bash ~/vx/scripts/harness.sh run 100 3 --mode resident --runs 9
DEVMEM=56GB HEAP=24g bash ~/vx/scripts/harness.sh run 100 3 --mode resident --cuda-graph false --profile --runs 3
DEVMEM=56GB HEAP=24g bash ~/vx/scripts/harness.sh run 100 12 --mode e2e --runs 9
DEVMEM=56GB HEAP=24g bash ~/vx/scripts/harness.sh run 100 1 --mode shared --queries 1,3,6,12 --runs 9
bash ~/vx/scripts/w3b.sh     # Q1 kernel and shared-mode campaign, with peak GPU memory
DEVMEM=56GB HEAP=24g bash ~/vx/scripts/harness.sh run 100 3 --mode pipelined --warmup 3 --runs 9
bash ~/vx/scripts/w3c.sh     # serial against pipelined end to end, Q3 and Q12
```

Logs: `results/logs/harness-w3.log` (8.0.1), `results/logs/harness-tvm82.log` and `q3-sf100-rerun.log` (8.2.0), `harness-w3b.log` (Q1 kernel fix, shared mode), `harness-w3c.log` (pipelined joins); all runs also in `results/harness.jsonl` (field `mode`).
