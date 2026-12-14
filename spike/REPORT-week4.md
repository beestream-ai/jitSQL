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

# Spike week 4: gate campaign on the A100

The spike's final measurement. Every engine runs every query on the same Parquet files, in rounds, so
drift hits all of them alike. One Nsight Systems trace per query and timing scope says where the time
goes. The report ends with the gate outcome against the thresholds set in the plan.

The RTX 5070 Ti half of the campaign was dropped. Cyclone has no TornadoVM 8.2.0, DuckDB, Velox build
or TPC-H data, and the gate is defined on the A100 alone.

## Setup

- caprica: A100 80GB PCIe, 128-core Neoverse-N1, PCIe Gen4. TornadoVM 8.2.0 (CUDA release SDK), Velox
  0f6ca15e0, DuckDB 2.0.1.
- TPC-H SF10 and SF100 Parquet: the week-1 files, read by every engine.
- Three rounds per scale factor. In each round: DuckDB, Velox CPU (64 and 128 drivers), Velox cuDF (8
  drivers), then our engine. Each engine gives 3 timed runs per round, so 9 in all; medians below.
- Our engine, per round:
  - resident: all four queries sharing one copy of the tables on the device, CUDA graphs on;
  - end to end, Q1 and Q6: the batched pipeline (decode overlapped with the GPU);
  - end to end, Q3 and Q12: the pipelined join path (3 warm-up runs).
- Machine idle-checked (load and GPU) before every engine. Log: `results/logs/w4-a100.log`.

Every one of our results matches DuckDB's answer: decimal sums exactly, doubles within 1e-13.

## Results

Medians, ms. Lower is better. The fastest end-to-end engine per query is in bold.

### SF100

| Query | Ours, resident | Ours, end to end | DuckDB | Velox CPU (64) | Velox cuDF¹ |
|---|---|---|---|---|---|
| Q1 | 15.0 | 1569 | **450** | 935 | 1590 |
| Q3 | 36.4 | 1218 | **820** | 1720 | 1310 |
| Q6 | 4.4 | 1268 | 428 | **355** | 915 |
| Q12 | 7.5 | 826 | **532** | 644 | 1370 |

### SF10

| Query | Ours, resident | Ours, end to end | DuckDB | Velox CPU (64) | Velox cuDF¹ |
|---|---|---|---|---|---|
| Q1 | 2.4 | 197 | **63** | 129 | 486 |
| Q3 | 5.8 | 132 | **109** | 530 | 245 |
| Q6 | 1.0 | 166 | **42** | 63 | 132 |
| Q12 | 1.2 | 99 | 102 | 136 | 330 |

¹ For each query, the better of week 1 (at least 10 iterations per process) and this campaign (3
iterations). Velox's benchmark mode averages all iterations, including the first, which hurts cuDF more
at 3 iterations: SF100 Q1 2.31 s here against 1.59 s in week 1. Velox CPU at 128 drivers was slower than
at 64 on every query except SF10 Q12 (132 against 136 ms).

The CPU baselines repeat week 1 within 4%: DuckDB SF100 450/820/428/532 ms against 456/866/436/550 ms;
Velox CPU 935/1720/355/644 ms against 935/1760/358/643 ms.

### Ratios at SF100

| Query | Resident against the best CPU engine | End to end against the best CPU engine | End to end against Velox cuDF |
|---|---|---|---|
| Q1 | 30× faster | 3.5× slower | level (1.01×) |
| Q3 | 23× faster | 1.5× slower | 1.08× faster |
| Q6 | 81× faster | 3.6× slower | 1.39× slower |
| Q12 | 71× faster | 1.55× slower | 1.66× faster |

### Where the end-to-end time goes (SF100, profiled runs and traces)

| Query | Total | CPU decode (wall) | Host-to-device (GPU time) | Kernels | Copy share of total |
|---|---|---|---|---|---|
| Q1 | 1530 | 1083 | 554 | 29 | 36% |
| Q6 | 1276 | 823 | 437 | 14 | 34% |
| Q3 | 1218 | 1084 | 881 | 35 | 72% |
| Q12 | 826 | 766 | 668 | 27 | 81% |

Decode and copies overlap, so the columns add up to more than the total. Kernels are 2–4% of the time.
The copies run at roughly 9–14 GB/s, near what pinned PCIe Gen4 x16 gives in one direction.

## What the traces show

One trace per query and scope, at SF10 and SF100 (`results/traces/*.csv` are the summaries; the
`.nsys-rep` files are on caprica under `~/vx/traces`). The resident traces have CUDA graphs off, so each
kernel shows on its own.

- **The GPU is idle most of the time end to end.** The host thread spends 1.6–2.2 s per trace in
  `cuStreamSynchronize`, waiting on copies. Kernels take under 40 ms per run at SF100.
- **Q3's top-N pass is 61% of its device time.** `topRevenue` scans all 600M order slots for the
  per-thread top 10 and takes 21 ms of Q3's 35 ms of kernels at SF100; the probe takes 6 ms, the orders
  build 4 ms. A filter that keeps only orders with revenue, or a two-pass threshold, would bring
  resident Q3 near 15 ms.
- **The batched pipeline's slot reduction costs as much as the scan.** At SF100, `reduceSlots` takes
  46 ms against 71 ms for `q1s`, and 34 ms against 21 ms for `q6n`. The batches are small (16M rows),
  so each reduction is a launch with little work. It is invisible end to end today, as decode
  dominates.
- **One-time costs**: pinning the staging buffers (`cuMemHostRegister`) takes 16–85 ms, and loading the
  modules 42 ms, before the first run.

## The gate

The thresholds proposed in the plan, measured at SF100 on the A100:

| Outcome | Condition | Measured | Met? |
|---|---|---|---|
| Go | Device-resident at least 3× faster than Velox CPU on 3 of 4 queries | 47–86× on all four | yes |
| Go | End to end at least at parity on Q1 and Q3 | Q3 1.41× faster than Velox CPU; Q1 1.68× slower | no (Q1) |
| Go | Within 2× of Velox + cuDF | 0.60–1.39× of cuDF's time | yes |
| Go | Every result identical | all match DuckDB | yes |
| Pivot | Device-resident wins, but host-to-device copies take more than half of end-to-end time | copies 72–81% of Q3 and Q12; 34–36% of Q1 and Q6, where CPU decode takes the rest | yes for the joins; decode for the scans |
| Stop | Device-resident under 1.5× of Velox CPU on most queries | 47–86× | no |

**Decision (2026-12-10): pivot, accepted.** GPU Parquet decode through libcudf stays opt-in, behind
`--decode cudf`. The default stays `--decode cpu`, with no CUDA library dependency, so every TornadoVM
backend still runs the engine.

**Outcome: pivot.** The kernels are not the problem: resident, the engine is 23–81× faster than the
best CPU engine and the kernels are 2–4% of end-to-end time. Getting data onto the device is the
problem. CPU Parquet decode (0.8–1.1 s at SF100) and PCIe copies (0.4–0.9 s) set every end-to-end
number. Go fails on one condition only, Q1 end to end, and Q1 is decode-bound too.

What the pivot means for the plan:

1. Move device Parquet decode (snappy and dictionary/RLE decoding in kernels, on compressed pages) and a
   GPU-resident table cache to the front of phase 2. Device decode removes the CPU decode, and copying
   compressed pages instead of decoded columns may cut the PCIe bytes too (not measured yet).
2. Position the engine first for repeated queries over hot data: dashboards, streaming windows, caches
   in front of a lake. There the measured 23–81× applies. The shared-tables mode already keeps four
   queries' tables on the device in 20.5 GB at SF100.
3. Keep the kernel fixes the traces found on the list (Q3 top-N filter, larger reduction batches), but
   behind the data path: they shave milliseconds where decode costs a second.

## Follow-up: Q6 with Parquet decoded on the GPU

TornadoVM 8.2.0 ships libcudf's Parquet reader as a library task (`Cudf.readParquetColumns` in
`tornado-cudf`). `--decode cudf` (`CudfQ6.java`) uses it for Q6. Each execution of a plan:

1. reads a batch of lineitem files with libcudf straight into device arrays;
2. runs a JIT-compiled filter and sum kernel and a chunk reduction over them;
3. returns only the partial sums.

The CPU reads only the file footers, to size the batches. Several plans, each on its own thread, read
batches at the same time. The shim links libcudf 26.08 (CUDA 13), so that version has to be on
`LD_LIBRARY_PATH`; 26.10 fails with an RMM symbol error.

| SF | Files per batch | Plans | Median ms |
|---|---|---|---|
| 10 | 8 | 1 | 109 |
| 10 | 8 | 2 | **73** |
| 10 | 16 | 2 | 77 |
| 100 | 4 | 2 | 852 |
| 100 | 8 | 1 | 1026 |
| 100 | 8 | 2 | 665 |
| 100 | 8 | 3 | **434** |
| 100 | 16 | 2 | 469 |

9 runs after 2 warm-up runs; every answer matches DuckDB.

| Q6 end to end, ms | SF10 | SF100 |
|---|---|---|
| Ours, GPU decode (best) | 73 | 434 |
| Ours, CPU decode (batched) | 166 | 1268 |
| DuckDB | 42 | 428 |
| Velox CPU | 63 | 355 |
| Velox cuDF | 132 | 915 |

At SF100, decoding on the GPU makes Q6 2.9× faster end to end. It is level with DuckDB, 1.2× behind
Velox CPU, and 2.1× ahead of Velox cuDF. It is also close to the projection (about 450 ms), because the
copy is now the limit: 5.1 GB of compressed Q6 columns in 434 ms is about 12 GB/s, near PCIe Gen4. Past
this point only less data on the bus helps: keeping tables on the device, or narrower encodings in the
files. At SF10 the per-batch latency of a libcudf read still dominates.

This path is CUDA only, and it brings libcudf (384 MB) into the engine. The all-JIT alternative is
Snappy and RLE kernels of our own; this result is the bar they would have to reach.

## Follow-up: GPU decode for all four queries

`--decode cudf` now covers Q1, Q3, Q6 and Q12. Q1, Q3 and Q12 share one device reader (`DeviceReader.java`):
1. libcudf reads a batch of files into staging arrays on the device.
2. JIT kernels narrow the staging columns into the wire types the CPU decoder produces, so the query
   kernels are unchanged.
3. Strings become the same int8 codes: Q1's flag and status, c_mktsegment, o_orderpriority, l_shipmode.

The narrowing kernels check what the CPU decoder checks: keys within the array they index (key ranges
come from the footers' statistics), dates in int16, exact cents. A failed check is an error on the host
after the batch.

How each query uses it:
- **Q1:** reads lineitem batches in several plans at once and runs the same `q1s` kernel.
- **Q3 and Q12:**
  - Load plans read customer and orders into whole-table device arrays, batch by batch.
  - The build plan consumes those arrays across plans.
  - Several probe plans then read their own lineitem batches at once.

SF100, best configuration of the sweep, medians of 9 runs after 2 warm-up runs, ms; every answer matches DuckDB:

| Query | GPU decode | Configuration | CPU decode | DuckDB | Velox CPU | Velox cuDF |
|---|---|---|---|---|---|---|
| Q1 | **573** | 16 files a batch, 3 plans | 1569 | 450 | 935 | 1590 |
| Q3 | **735** | 16 files, 3 plans | 1218 | 820 | 1720 | 1310 |
| Q6 | **434** | 8 files, 3 plans | 1268 | 428 | 355 | 915 |
| Q12 | **594** | 16 files, 3 plans | 826 | 532 | 644 | 1370 |

GPU decode is 1.4–2.9× faster than CPU decode at SF100. Against the other engines:
- It now beats DuckDB on Q3 and Velox CPU on Q1, Q3 and Q12.
- It beats Velox cuDF on all four queries, by 1.8–2.8×.
- It trails DuckDB on Q1, Q6 and Q12 (by 3–27%), and Velox CPU on Q6.

Larger batches and more concurrent plans help throughout, so the best settings are not yet found. With
these numbers, the gate's "go" conditions all hold: end to end, Q1 and Q3 are faster than Velox CPU
(1.6× and 2.3×).

At SF10 GPU decode helps the scans and not yet the joins (ms):

| | Q1 | Q3 | Q6 | Q12 |
|---|---|---|---|---|
| GPU decode | 101 | 167 | 73 | 122 |
| CPU decode | 197 | 132 | 166 | 99 |

Q3 and Q12 loaded customer and orders batch after batch before any probe started, while the CPU-decode
path overlaps them.

**Overlapped build loads.** The joins now build in batches, and overlap the build with the lineitem reads:
- Batch stages read customer and orders files (`--build-batch-files`, default 2) and scatter each batch
  straight into the key-indexed build arrays. A state plan owns those arrays and zeroes them each run.
  Several stages run at once, since different batches write different keys.
- Each probe is split into a read plan and a probe plan. The read plan fills the batch's columns and
  needs no build array, so it runs during the build. The probe plan consumes those columns and waits for
  the build.

Medians of 9 runs after 3 warm-up runs, ms; every answer matches DuckDB:

| SF | Query | Before (serial loads) | Overlapped (best) | Configuration | CPU decode |
|---|---|---|---|---|---|
| 10 | Q3 | 167 | **130** | 16 files, 3 plans, build 4 | 132 |
| 10 | Q12 | 122 | **82** | 8 files, 3 plans, build 2 | 99 |
| 100 | Q3 | 735 | 733 | 16 files, 3 plans, build 4 | 1218 |
| 100 | Q12 | 594 | 608 | 16 files, 4 plans, build 2 | 826 |

At SF10, where each libcudf read is mostly latency, the overlap brings Q3 level with CPU decode and makes
Q12 17% faster than it. At SF100 it changes nothing: the run is bound by the bytes crossing PCIe, and the
overlap moves when they cross, not how many cross. Build batches of one file are worse at both scales
(Q3 SF100 1006 ms): too many small reads.

Limits found:
- TornadoVM allocates a host copy of every array, even the device-only staging ones. Three Q1 plans
  with 60M-row batches ran the 16 GB heap out of memory at SF10.
- The string staging needs 16 bytes per row per string column, and a staging array cannot pass 2^31
  bytes.

## Reproduce

```bash
bash ~/vx/scripts/harness.sh build
bash ~/vx/scripts/w4.sh 10 100          # every engine, three rounds per scale factor
bash ~/vx/scripts/w4trace.sh 10         # one Nsight Systems trace per query and scope
bash ~/vx/scripts/w4trace.sh 100
bash ~/vx/scripts/w4cudf.sh             # Q6 with GPU Parquet decode (libcudf 26.08 in ~/vx/cudf2608/lib)
bash ~/vx/scripts/w4cudf2.sh            # Q1, Q3 and Q12 with GPU Parquet decode
bash ~/vx/scripts/w4cudf3.sh            # Q3 and Q12 with the build overlapped with the lineitem reads
```

`w4.sh` takes `ROUNDS`, `RUNS` and `ENGINES` (default `duckdb velox cudf ours`). `w4trace.sh` uses
`/usr/local/cuda/bin/nsys` for both capture and stats, since the `nsys` first on caprica's `PATH` is an
older version that cannot read the newer reports.
