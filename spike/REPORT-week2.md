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

# Spike week 2: standalone Q1 and Q6 on TornadoVM

Date: 2026-12-09. Host: caprica (128 × Neoverse-N1, A100 80 GB PCIe on a Gen4 x16 link).
Same Parquet files as week 1 (DuckDB 2.0.1 `dbgen`, `DOUBLE` prices, Snappy, 262,144-row row groups).

## What was built

A standalone Java program (`harness/`, no Spark) that runs TPC-H Q1 and Q6 from Parquet:

1. List lineitem row groups from the file footers.
2. Pack row groups into batches of up to 16M rows. Two batch buffer sets (TornadoVM off-heap
   `IntArray`/`DoubleArray`) alternate: the CPU decodes batch *i+1* while the GPU runs batch *i*.
3. Decode the needed columns, one task per (row group, column), 128 threads.
4. Per batch, one TornadoVM execution plan: upload, a fused filter + project + partial-aggregate
   kernel, jitSparkSql's `ReduceKernels.reduceSlots`, download of the reduced slots (6 groups for Q1,
   1 for Q6). The host adds batch results and computes the averages.

The kernels have the shape jitSparkSql generates (per-thread partial slots, strided rows), written by hand
for the two queries with `KernelContext`, an explicit bounds check, and a `WorkerGrid` with local size
256 per task. Q1's two flag columns are packed into one group id (0–5) during decode.

Parquet decoding has two paths (the narrow wire, below, needs the direct one):

- `--decoder mr`: parquet-mr's `ColumnReader`, value at a time.
- `--decoder direct` (default): reads each column chunk with one positional read, parses page headers,
  Snappy-decompresses, and decodes PLAIN and dictionary (RLE/bit-packed hybrid) pages, v1 and v2, into a
  plain array that is bulk-copied into the TornadoVM array's segment. File handles stay open across runs.

Host staging: TornadoVM's CUDA backend already pins (`cuMemHostRegister`) every buffer a task graph
transfers on every execution (`tornado.cuda.host.pinning`, default on). Measured at SF10 Q6: H2D
131 ms pinned versus 203–227 ms with `-Dtornado.cuda.host.pinning=false`. Effective pinned H2D rate is
about 13–14 GB/s.

## Correctness

Every run (SF10 and SF100, both queries, both decoders, wide and narrow wire) matches DuckDB's answers to 1e-9 relative
(worst: 6.3e-14 for Q1, 1.9e-16 for Q6).

## Results

Medians of 9 warm runs, ms. *Decode* and *GPU* are the summed wall time of each side; they overlap,
so they add up to more than the total.

| SF | Query | mr decoder, wide | direct, wide | direct, narrow | Decode, narrow | GPU, narrow |
|---|---|---|---|---|---|---|
| 10 | Q1 | 626 | 298 | **182** | 118 | 69 |
| 10 | Q6 | 439 | 220 | **148** | 85 | 50 |
| 100 | Q1 | 5826 | 2530 | **1526** | 1079 | 713 |
| 100 | Q6 | 4013 | 1829 | **1248** | 816 | 482 |

GPU time split (profiled runs, direct decoder):

| SF | Query | H2D, wide | H2D, narrow | Kernels, narrow | D2H |
|---|---|---|---|---|---|
| 10 | Q1 | 198 | 58 | 11 | 0.2 |
| 10 | Q6 | 138 | 45 | 3 | 0.2 |
| 100 | Q1 | 1934 | 564 | 113 | 0.1 |
| 100 | Q6 | 1344 | 438 | 32 | 0.1 |

Against the week-1 baselines (ms):

| SF | Query | Harness | jitSparkSql | Velox cuDF | Velox CPU | DuckDB |
|---|---|---|---|---|---|---|
| 10 | Q1 | 182 | 913 | 486 | 134 | 61 |
| 10 | Q6 | 148 | 657 | 172 | 64 | 46 |
| 100 | Q1 | 1526 | 3937 | 1590 | 935 | 456 |
| 100 | Q6 | 1248 | 3077 | 915 | 358 | 436 |

## Narrow wire types

`--wire narrow` (default) sends each column in the smallest integer type that holds it exactly:

| Column | Wide | Narrow |
|---|---|---|
| l_shipdate | int32 days | int16 days |
| l_quantity | double | int8 units |
| l_extendedprice | double | int32 cents |
| l_discount, l_tax | double | int8 cents |
| Q1 group id | int32 | int8 |

That is 10 bytes per row for Q1 instead of 40, and 8 for Q6 instead of 28. The decoder checks every
value: it must convert to the narrow type and back to the same double, and fall in range. Any value
that does not raises an error; an engine would fall back to the wide path for that column instead.

The kernels then aggregate in exact 64-bit integers: prices in 1e-2, `price * (1 - disc)` in 1e-4,
the Q1 charge in 1e-6. The host adds the per-batch sums as `BigInteger`, so the results are exact
decimals, as SQL `DECIMAL` semantics require, rather than double sums. Batches are capped at 2^25 rows
so a batch's 64-bit sums cannot overflow (the largest Q1 charge per row is about 1.14e11).
`--wire wide` keeps the int and double columns.

## Findings

- **The kernels are not the problem.** They are 1–8% of the run time: 113 ms for Q1 over 600M rows.
- **Direct page decoding cut decode 3.4–3.9×** (SF100 Q1 4790 → 1238 ms) and halved the total time.
- **Narrow wire types cut H2D 3–3.4×** (SF100 Q1 1934 → 564 ms) and the total by another 32–40%.
- **CPU decode is the critical path again**: 1079 of 1526 ms for SF100 Q1. The GPU side (upload plus
  kernels) overlaps it and finishes earlier.
- The harness is 2.5–5× faster than jitSparkSql (Spark + A100). At SF100 it is level with Velox cuDF on Q1
  (1526 vs 1590 ms) and 1.4× slower on Q6. It beats cuDF at SF10 on both. It is still 1.6–3.5× slower
  than the CPU engines, which read the same data from memory with no copy.

## What would move it

1. **Device-resident tables** (week 3): keep decoded columns on the GPU between queries. Decode and H2D
   then leave the warm path, which is the fair comparison with in-memory CPU engines.
2. **Decode on the GPU**: ship the compressed dictionary ids, which are smaller still (Q1 shipdate is
   about 1.5 bytes per row compressed), and expand them in the kernel.
3. **Faster CPU decode**: convert dictionary pages to the narrow type once and map ids straight to it,
   instead of materialising doubles per row.

## Reproduce

```bash
bash ~/vx/scripts/harness.sh build
bash ~/vx/scripts/harness.sh run 100 1 --runs 9            # appends to ~/vx/results/harness.jsonl
bash ~/vx/scripts/harness.sh run 100 1 --runs 3 --profile   # adds the H2D / kernel / D2H split
bash ~/vx/scripts/harness.sh run 100 1 --wire wide          # int and double columns
bash ~/vx/scripts/harness.sh run 100 1 --wire wide --decoder mr   # parquet-mr decoder
```

Logs: `results/logs/harness-w2.log` (mr decoder, wide), `results/logs/harness-w2-direct.log` (direct,
wide), `results/logs/harness-w2-narrow.log` (direct, narrow), `results/harness.jsonl`.
