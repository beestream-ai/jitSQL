---
name: perf-campaign
description: Define, run and report the jitSQL performance campaign, which compares every jitSQL mode against DuckDB, Apache Spark and Spark with the RAPIDS Accelerator, each in its fastest configuration, on TPC-H and TPC-DS at SF1, SF10 and SF100, plus a CPU track that compares jitSQL's CPU modes with DuckDB and Spark CPU on CPU-only hosts with thread scaling. Use when asked to plan, run, extend, resume or summarize this comparison, or to add an engine, query set or scale factor to it.
---

# jitSQL performance campaign

The campaign answers one question: how fast is jitSQL, in each of its modes, compared with DuckDB, Spark and
Spark with RAPIDS, when every engine runs in its fastest configuration on the same machine, the same data
and the same queries? Every timing has a checked answer and a stated timing scope. Without both it is not a
result.

## Matrix

| Dimension | Values |
|---|---|
| Suites | TPC-H (22 queries), TPC-DS (99 queries) |
| Scale factors | SF1, SF10, SF100 |
| jitSQL modes | `resident`, `streamed`, `device`, `cpu`, `cpu_resident` |
| Baselines | DuckDB, Spark CPU, Spark + RAPIDS Accelerator (GPU) |

That is 2 suites x 3 scale factors x 8 engine configurations, over 121 queries per scale factor. The
[CPU track](#cpu-track) adds CPU-only hosts and thread scaling for the CPU engines.

Out of scope: Velox (CPU or cuDF) and jitSparkSql. Do not add them to tables or runs.

### Timing classes

Engines are compared within a class, never across classes:

- **End to end from Parquet.** Each run reads the Parquet files (page cache warm) and returns the result.
  Covers jitSQL `streamed`, `device` and `cpu`, DuckDB over `read_parquet` views, Spark CPU and Spark + RAPIDS
  reading Parquet in a long-lived session.
- **Data in memory.** Tables are loaded once, and each run only queries them. Covers jitSQL `resident` (device
  memory) and `cpu_resident` (host memory), DuckDB native tables (`CREATE TABLE t AS SELECT * FROM
  read_parquet(...)`), and Spark and Spark + RAPIDS with every table `CACHE TABLE`d and materialized before
  timing. Report the load time and memory footprint (`prepare_ms`, `resident_mb`, DuckDB database size,
  Spark storage memory) next to the query time, never inside it.

## Hosts

All engines of one table run on the same host. Default host for SF10 and SF100: caprica (NVIDIA A100, 128-core
Arm). SF1 can also run on the Mac (Apple GPU through TornadoVM Metal), where only `resident`, `streamed`,
`cpu` and `cpu_resident` run: `device` needs libcudf and RAPIDS needs CUDA. Mark those cells `n/a (host)`,
not as failures.

Before running on a host, check:

- Free disk for the data: TPC-H and TPC-DS SF100 Parquet together take roughly 60-80 GB. Check `df -h` first.
- The GPU is idle apart from processes that only hold memory: `spike/scripts/machine_idle.sh gpu`.
- No other benchmark or test job is running on the host. One experiment per machine, always. Hold the
  machine lock (`flock` on `$GPU_LOCK` from `spike/scripts/env.sh`) for the whole campaign.

## CPU track

The CPU track compares the engines that need no GPU: jitSQL `cpu` and `cpu_resident`, DuckDB and Spark CPU. It
answers how jitSQL's generated CPU kernels compare when no accelerator is involved, and how each engine scales
with cores. It uses the same suites, scale factors, data, answers, timing classes and correctness rules as the
GPU campaign:

- end to end from Parquet: jitSQL `cpu`, DuckDB over `read_parquet` views, Spark CPU reading Parquet
- data in memory: jitSQL `cpu_resident`, DuckDB native tables, Spark CPU with cached tables

### CPU hosts

- caprica's Arm host (128 cores), so the CPU track lines up with the GPU tables
- an x86-64 server (AVX-512 if available), because the Vector API code jitSQL generates depends on the vector
  width
- the Mac at SF1 and SF10 (Apple silicon, NEON)

Name the CPU model, core count, SMT, memory and NUMA layout in `env.md`. Run with the GPU idle and the GPU
engines stopped, so no GPU driver threads compete.

### CPU runs

- Fastest configuration first, as for the other engines: jitSQL `--threads` and `--batch-rows`, DuckDB
  `threads`, Spark executors x cores. Thread counts include all cores, physical cores only (no SMT) and one NUMA
  node.
- Thread scaling at SF10 with each engine's frozen configuration otherwise: 1, 2, 4, 8, 16, ... up to all cores.
  Report time and speed-up over 1 thread per query, and the geometric mean per thread count.
- jitSQL Vector API on and off (`-Djitsql.cpuVector=false`) at the fastest thread count, so the report shows what
  the vectorized predicates contribute.
- jitSQL `cpu` time split into decode and kernel, from `decode_ms` and `kernel_ms` in Bench's JSON lines.
- Pin each engine to the same cores with `taskset` (Linux) when a run uses fewer than all cores; on more than one
  NUMA node, also run under `numactl --interleave=all` and keep the faster one in `configs.md`.
- Spark CPU in `local[N]` for the scaling runs only (standalone cluster for the main table), so N maps to
  threads one to one.

## Data and answers

One copy of the Parquet files, read by every engine:

- TPC-H: `spike/scripts/gen_tpch.py --sf N --out $VX_DATA/sfN` (DECIMAL prices; do not pass `--double`).
- TPC-DS: `spike/scripts/gen_tpcds.py --sf N --out $VX_DATA/tpcds-sfN --answers $VX_RES/answers/tpcds-sfN`.
  It also writes each query's SQL (`qNN.sql`).
- TPC-H answers: `spike/scripts/run_duckdb.py --sf N --data ... --res ... --queries "$(seq -s ' ' 1 22)"`.

DuckDB's answers are the reference. Every other engine's result is diffed against them (numbers within
1e-9 relative, strings exact, NULL as an empty field), like jitSQL's `Bench --answers`. A wrong answer goes
in the table as `wrong`, with no time, and is investigated before the campaign is reported.

## Fastest configuration per engine

Every engine is tuned before it is timed. Tune on a fixed subset at SF10: TPC-H Q1, Q3, Q9, Q13, Q18, Q21 and
TPC-DS q3, q14, q23, q64, q67, q72, q95. Re-check the winner at SF100, since the best batch size or partition
count can change with scale. Pick the configuration with the lowest geometric mean over the subset, then freeze
it. Record it in the campaign's `configs.md`, one block per engine and scale factor. The full matrix then runs
with only the frozen configurations. Never tune per query.

### jitSQL

Run `scripts/jitsql.sh run <sf> <q> [Bench args]` (TPC-DS: add `--suite tpcds`). Sweep:

| Knob | Values | Modes |
|---|---|---|
| `--threads` | host cores, half of them | all |
| `--batch-rows` | 2^22, 2^24, 2^25 | `streamed`, `cpu` |
| `--rows-per-thread` | 0 (auto), 32, 128, 512 | GPU modes |
| `--batch-files`, `--plans` | 8/2, 16/3, 32/3 | `device` |
| `--cuda-graph` | true, false | `resident` (CUDA and HIP only; ignored elsewhere) |
| `HEAP`, `DEVMEM` | smallest that does not fail | GPU modes; SF100 needs about `HEAP=48g DEVMEM=56GB` |

Warm-up: 2 runs for `resident` and `cpu_resident`, 6 for `streamed`, `device` and `cpu` (the host decoder
needs a few runs before the JIT compiles it). Use the TornadoVM 8.2.0 CUDA SDK on NVIDIA hosts and the Metal SDK
on the Mac. The `device` mode needs `CUDF_LIBS` (libcudf 26.08).

### DuckDB

Use the latest DuckDB release. Sweep `SET threads` (all cores, half of them) and `memory_limit` (default, 80 %
of RAM). For the data-in-memory class use native tables, and also check `preserve_insertion_order=false`. TPC-DS
timing needs a `--suite tpcds` option in `run_duckdb.py` that reads the `qNN.sql` files: add it if it is not
there yet.

### Spark CPU

Use the newest Spark release that the chosen RAPIDS release supports, and the same Spark for both Spark
engines. Run a standalone cluster on the host, not `local[*]`, and keep one session per suite and scale factor
so that query compilation and JIT warm-up are not timed. Sweep:

- executors x cores: 1 x all cores, 4 x cores/4, 8 x cores/8; executor memory to fill RAM minus the OS
- `spark.sql.shuffle.partitions`: 2 x cores, 4 x cores; and AQE on (`spark.sql.adaptive.enabled`,
  `spark.sql.adaptive.coalescePartitions.enabled`)
- `spark.sql.files.maxPartitionBytes`: 128m, 512m, 1g
- `spark.sql.autoBroadcastJoinThreshold`: default, 64m, 256m
- off-heap memory on/off; Kryo serializer
- `spark.network.timeout=800s` and `spark.executor.heartbeatInterval=60s` (Spark SF100 TPC-H Q17 timed out
  without them)

### Spark + RAPIDS

Same Spark build, plus the RAPIDS Accelerator jar for the host's CUDA version and CPU architecture. Use one
executor per GPU, and the same single GPU that jitSQL uses. Base settings:

```
spark.plugins=com.nvidia.spark.SQLPlugin
spark.rapids.sql.enabled=true
spark.executor.resource.gpu.amount=1
spark.task.resource.gpu.amount=<1 / executor cores>
spark.rapids.memory.pinnedPool.size=8g
spark.rapids.sql.explain=NOT_ON_GPU
```

Sweep `spark.rapids.sql.concurrentGpuTasks` (1, 2, 4), `spark.rapids.sql.batchSizeBytes` (1g, 2g),
`spark.rapids.sql.format.parquet.reader.type` (MULTITHREADED, COALESCING) with
`spark.rapids.sql.multiThreadedRead.numThreads`, executor cores (8, 16, 32), and the RAPIDS shuffle manager in
MULTITHREADED mode against Spark's default shuffle. Start from the AutoTuner recommendations of the
spark-rapids profiling tool on a tuning-subset event log.

Check every query's `NOT_ON_GPU` output. A query that falls back to the CPU for a whole stage still counts, but
its cell gets the note `partial CPU`.

TPC-DS SQL for both Spark engines comes from the same `qNN.sql` files. Where DuckDB's dialect does not parse on
Spark, make the smallest rewrite with the same semantics. Keep the rewritten files with the campaign, and list
each rewrite in the report.

## Running

- One process per (engine, suite, scale factor, query) for jitSQL and DuckDB, so a crash costs one query. Spark
  engines keep one session per (suite, scale factor) and run the queries in order.
- 9 timed runs after the warm-up. Report the median, and keep the minimum and the spread.
- A per-query timeout: 10 min at SF1 and SF10, 30 min at SF100. Record `timeout`, `oom` or `error` with the first
  line of the cause.
- Run `machine_idle.sh` before each engine block. Never use timings from a run that overlapped another job.
  Rerun it.
- Run engines in rounds (all engines for one scale factor, then the next), so slow drift on the host does not
  favor one engine.

## Results layout

Store each campaign under `$VX_RES/campaign-<date>/`:

- `env.md`: host, CPU, GPU, driver, CUDA, OS, JDK, TornadoVM, DuckDB, Spark and RAPIDS versions, jitSQL commit,
  data generator settings
- `configs.md`: frozen configuration per engine and scale factor, and the tuning results behind it
- `<engine>.jsonl`: one line per run, with at least `engine`, `config`, `suite`, `sf`, `query`, `run`, `warmup`,
  `ms`, `class` (`end_to_end` or `in_memory`), `check`, `host`
- `logs/`: one log per process or session

## Report

Write `REPORT.md` and a summary page with one table per (suite, scale factor, timing class): the query time per
engine, plus status cells (`wrong`, `timeout`, `oom`, `error`, `n/a (host)`, `partial CPU`). Below each table,
give:

- the geometric mean over the queries every engine answered, and the speed-up of each jitSQL mode over each
  baseline
- the queries each jitSQL mode wins and loses
- the end-to-end jitSQL time split (decode, H2D, kernel, D2H) for the five slowest queries

For the CPU track, add per host:

- the CPU table for each (suite, scale factor, timing class), with the same summary rows
- the thread-scaling plot and table (SF10) for each CPU engine
- jitSQL `cpu` with and without the Vector API, and its decode/kernel split
- jitSQL `cpu` and `cpu_resident` against jitSQL's GPU modes on the same host

State the timing class and scope in every table caption. Do not compare an in-memory time with an end-to-end
time.

## Done when

- Every cell of the matrix, and of the CPU track on each CPU host, has a time or a status.
- Every timed cell's answer matches DuckDB's.
- `env.md`, `configs.md` and the report are written, and the raw JSON lines are kept.
