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

# Spike week 1: CPU baselines at TPC-H SF10 on caprica

Date: 2026-12-09. Host: caprica (128 × Neoverse-N1, 501 GB RAM, A100 80 GB PCIe, AlmaLinux 9.8).
Scope agreed: SF10 only; no SF100 data and no Velox cuDF build (disk space on caprica's root filesystem).

## Data

TPC-H SF10 generated once with DuckDB 2.0.1 `dbgen`, written as one Parquet directory per table:
row groups of 262,144 rows, files of 4M rows (lineitem: 15 files). Prices and quantities are
`DOUBLE`, because Velox's built-in TPC-H plans do not accept `DECIMAL(15,2)` columns
(`between(DECIMAL(15, 2), DOUBLE, DOUBLE)` is unsupported). All engines read these same files.
A `DECIMAL(15,2)` copy is kept in `~/vx/data/sf10-decimal`.

## Results

Warm runs, Parquet in the OS page cache, milliseconds. Medians unless stated.

| Query | DuckDB | Velox CPU, 64 drivers | Velox CPU, 128 drivers | Spark CPU | jitSparkSql (Spark + A100) |
|---|---|---|---|---|---|
| Q1 | 61 | 134 | 152 | 490 | 913 |
| Q3 | 117 | 535 | 653 | 1337 | 1263 |
| Q6 | 46 | 64 | 72 | 186 | 657 |
| Q12 | 109 | 140 | 137 | 773 | 1152 |

- DuckDB 2.0.1: 128 threads, one connection, 9 runs after a warm-up.
- Velox `0f6ca15e` (main, 2026-12-09): `velox_tpch_benchmark` in its benchmark mode, at least 10
  iterations inside one process (folly `time/iter`), default 10 splits per file.
- Spark CPU and jitSparkSql (`573d57d`): jitSparkSql's own TPC-H runner, 9 iterations, Spark 4.2 local mode.

### Velox, one process per run

The first campaign ran Velox as a fresh process for each run. Its reported execution times were
1.5–2.7× the 64-driver in-process numbers (Q1 249, Q3 829, Q6 174, Q12 254 ms), and single runs varied
between 122 and 296 ms on Q1. The in-process numbers above are the baseline; the per-process ones
are in `results/velox.jsonl`.

## Correctness

- Velox: every result field it prints (the first five of each row) matches DuckDB's answer to 1e-9 relative.
- jitSparkSql: Q3 and Q12 identical to Spark. Q1 and Q6 differ from Spark under jitSparkSql's exact row
  comparison. With `DOUBLE` sums, a different summation order changes the last bits, so this is
  expected; a tolerance comparison is still to do before calling it correct.

## What this means for the spike

1. **DuckDB, not Velox, is the stronger CPU baseline here**: 1.3–4.6× faster than Velox on all four
   queries. Beating only Velox would not show the engine is competitive.
2. **jitSparkSql's Q1 win depended on decimals.** On `DOUBLE` data Spark CPU runs Q1 in 490 ms (4,445 ms
   with decimals at SF10 in phase 1), and jitSparkSql drops from 4.76× to 0.54× of Spark.
3. **Spark is the main overhead.** jitSparkSql through Spark is 2.4–10× slower than Velox CPU. The
   standalone harness of weeks 2–3 removes Spark, which is exactly what the spike tests.
4. **Gate targets at SF10** (3× faster than Velox CPU, with data on the device): Q1 ≤ 45 ms,
   Q3 ≤ 178 ms, Q6 ≤ 21 ms, Q12 ≤ 47 ms. Against DuckDB the same 3× would be 20 / 39 / 15 / 36 ms.

## Open items

- Tolerance check of jitSparkSql's Q1 and Q6 results.
- caprica is shared and noisy: run-to-run spread is large for single runs. Week 4 runs need
  repeated in-process measurements and the machine to itself.
- Velox split tuning: 16 splits per file was not clearly better in single runs; not explored further.

## Reproduce

Scripts in `scripts/`, deployed to `~/vx/scripts` on caprica:

```bash
bash ~/vx/scripts/week1.sh 10 duckdb velox jitSparkSql
python3 scripts/summarize.py results
```

The Velox image `velox-dev:centos9-n1` must be built on caprica (Velox's published arm64 image
targets a newer Arm core and fails with `Illegal instruction`):

```bash
cd ~/vx/velox && docker build -f scripts/docker/centos-multi.dockerfile --target centos9 -t velox-dev:centos9-n1 .
```

## Update: all baselines at SF10 and SF100

Later the same day: SF100 data (34 GB Parquet, double prices, same layout) and Velox's cuDF GPU backend
(`velox_cudf_tpch_benchmark`, built in `velox-dev:cudf-n1` with CUDA 12.9 for sm_80) were added.
SF100 has no decimal copy.

Milliseconds, warm, files in the OS page cache. DuckDB: median of 9 runs. Velox: in-process time per
iteration (folly benchmark mode, at least 10 iterations), best driver count (CPU: 64 or 128; cuDF: 8).
Spark CPU and jitSparkSql: medians from jitSparkSql's runner.

| Query | DuckDB SF10 | Velox CPU SF10 | Velox cuDF SF10 | Spark SF10 | jitSparkSql SF10 | DuckDB SF100 | Velox CPU SF100 | Velox cuDF SF100 | Spark SF100 | jitSparkSql SF100 |
|---|---|---|---|---|---|---|---|---|---|---|
| Q1 | 61 | 134 | 486 | 490 | 913 | 456 | 935 | 1590 | 2695 | 3937 |
| Q3 | 117 | 542 | 249 | 1337 | 1263 | 866 | 1760 | 1310 | 9368 | 7838 |
| Q6 | 46 | 64 | 172 | 186 | 657 | 436 | 358 | 915 | 1010 | 3077 |
| Q12 | 109 | 137 | 330 | 773 | 1152 | 550 | 643 | 1370 | 3601 | 3514 |

Answers: Velox CPU and Velox cuDF match DuckDB on every printed field at both scales. jitSparkSql matches
Spark on Q3 and Q12; Q1 and Q6 differ under exact comparison (double sums), tolerance check still open.

Findings:

- **Fastest CPU engine at SF100**: DuckDB on Q1, Q3 and Q12; Velox CPU on Q6 (358 vs 436 ms).
- **Velox cuDF is scan-bound on this machine.** At its default 64 drivers, SF100 Q6 spends 43 s of
  CPU time in the table scan feeding one GPU. A sweep on Q1 and Q6 (`logs/cudf-sweep-sf100.log`) found
  8 drivers best; KvikIO reads (`--cudf_hive_use_buffered_input=false`) and larger GPU batches did not help.
  Even tuned, it beats Velox CPU only on the join query Q3 (1310 vs 1760 ms at SF100).
- **jitSparkSql through Spark** is 1.0–1.2× faster than Spark CPU at SF100 on the join queries (Q3, Q12) and 0.3–0.7× (slower) on
  scan-heavy Q1 and Q6.

Targets for the standalone engine at SF100 (best baseline per query): Q1 456, Q3 866, Q6 358, Q12 550 ms
(CPU, DuckDB or Velox); GPU competitor Velox cuDF: 1590, 1310, 915, 1370 ms.
