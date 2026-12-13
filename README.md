# jitexec: a JIT-compiled columnar query engine for GPUs and CPUs, in Java

jitexec runs analytical queries over Parquet files. It turns each query plan into Java kernels: one fused
kernel per pipeline that filters, joins and aggregates in a single pass, specialised to the query's
expressions and to the storage width of each column. [TornadoVM](https://github.com/beehive-lab/TornadoVM)
compiles these kernels for the GPU, and the same kernels can run on all CPU cores.

It is a library, not a database server. You describe a query as a tree of plan nodes (`scan`, `filter`,
`join`, `aggregate`, `orderBy`, ...), prepare it once and execute it as often as you like. It runs all 22
TPC-H queries, and every answer is checked against DuckDB at scale factors 10 and 100. It also runs all 99
TPC-DS queries; those answers are checked against DuckDB at scale factor 1 in the CPU modes.

At SF100 on an NVIDIA A100 with a 128-core Arm host (DuckDB 2.0.1, 128 threads, the same Parquet files):

- With the tables resident on the GPU, jitexec beats DuckDB on 21 of 22 queries, and by more than 10× on
  17 of them. For example, Q6 takes 4.5 ms against 431 ms, and Q21 58 ms against 3.2 s.
- Reading the files on every run, as DuckDB does, it is faster on 13 of 22 queries. That count takes the
  better of decoding on the host and decoding on the GPU for each query.

## Contents

- [Architecture](#architecture)
- [Using it](#using-it)
- [Supported operators](#supported-operators)
- [Execution modes](#execution-modes)
- [Embedding jitexec in another engine](#embedding-jitexec-in-another-engine)
- [Design choices](#design-choices)
- [Limits](#limits)
- [Building and running](#building-and-running)
- [Repository layout](#repository-layout)

## Architecture

```mermaid
flowchart TB
    subgraph API["Your application or engine"]
        P["PlanNode tree<br/>scan · filter · join · aggregate · orderBy · limit"]
        C["Catalog<br/>table and column types"]
    end

    subgraph RT["jitexec-runtime"]
        E["Engine.prepare(plan, mode)"]
        L["Planner<br/>pipelines, builds, sinks; host-side result ops"]
    end

    subgraph EX["jitexec-expr"]
        G["Kernel generators<br/>filter+aggregate, join builds, hash builds,<br/>MIN / MIXED / COUNT DISTINCT, top-N"]
        K["KernelCompiler<br/>javac in memory + disk cache"]
    end

    subgraph DATA["Data path"]
        PQ["jitexec-parquet<br/>footers, statistics, dictionaries;<br/>page decoder with Vector API narrowing"]
        CU["libcudf reader<br/>(device mode)"]
        COL["jitexec-columnar<br/>exact integer columns at the narrowest width"]
    end

    subgraph BE["Backends"]
        TV["TornadoVM task graphs<br/>GPU: resident · streamed · device"]
        CPU["Host thread pool<br/>CPU: cpu · cpu_resident"]
    end

    P --> E
    C --> E
    E --> L --> G --> K
    PQ --> COL
    CU --> COL
    COL --> TV
    COL --> CPU
    K -- "kernel bytecode" --> TV
    K -- "kernel rewritten for the host" --> CPU
    TV --> R["Result: columns + rows"]
    CPU --> R
```

1. **Plan.** The application builds a `PlanNode` tree over tables declared in a `Catalog`.
2. **Lower.** `Engine.prepare` splits the plan into a probe pipeline and the builds it joins against.
   Each build becomes a key-indexed array, a hash table, a per-key aggregate or a distinct set. The sink is
   per-thread sums, per-key sums with a device top-N, or a distinct count. Work that only touches the
   result runs on the host: `project`, joins of a few result keys with wide string columns, and filters
   over totals.
3. **Generate.** Each pipeline and build becomes Java source for one fused kernel, written against
   TornadoVM's `KernelContext`. Literals, dictionary codes, key ranges and column widths are compiled in as
   constants.
4. **Compile.** `KernelCompiler` compiles the source in memory with javac. It caches the bytecode in the
   JVM and on disk. TornadoVM then compiles that bytecode for the GPU, or `CpuKernel` rewrites it to run
   on the host's cores.
5. **Decode.** Column values are read from Parquet, by jitexec's own page decoder on the host or by
   libcudf on the GPU. Each value becomes an exact integer at the narrowest width its statistics allow.
6. **Execute.** The kernels run as a TornadoVM task graph on the GPU, or on a host thread pool, and
   return a `Result`.

### Modules

| Module | Contents |
|---|---|
| `jitexec-columnar` | Logical types (`INTEGER`, `DATE`, `DECIMAL(s)`, `STRING`), table definitions and the catalog, dictionaries, column batches |
| `jitexec-kernels` | Hand-written kernels that do not depend on the query: fills, chunked reductions, keeping columns on the device |
| `jitexec-expr` | The expression IR with exact decimal typing and overflow checks; the kernel generators; the in-memory compiler and its cache; the host rewrite of kernels |
| `jitexec-parquet` | Parquet footers, statistics and dictionaries; a page decoder that checks and narrows each value to its column's width |
| `jitexec-runtime` | The `PlanNode` API, the planner, and the GPU and CPU executors |
| `jitexec-bench` | The TPC-H schema and all 22 queries as plans; a runner that times them and checks every answer |

## Using it

Requirements:

- JDK 22 or later.
- `tornado-api` 8.2.0 on the class path. The CPU modes need nothing more.
- For the GPU modes, a TornadoVM 8.2.0 SDK.
- For device mode, TornadoVM's CUDA backend with `tornado-cudf` and libcudf.

Run the JVM with `--add-modules jdk.incubator.vector`.

The data directory holds one folder of Parquet files per table: `<data>/<table>/*.parquet`.

```java
import static ai.beestream.jitexec.columnar.SqlType.*;
import static ai.beestream.jitexec.columnar.TableDef.table;
import static ai.beestream.jitexec.expr.Expr.*;

Catalog catalog = new Catalog()
        .add(table("lineitem")
                .col("l_quantity", decimal(0)).col("l_extendedprice", decimal(2))
                .col("l_discount", decimal(2)).col("l_shipdate", DATE).build());

PlanNode q6 = PlanNode.scan("lineitem")
        .filter(and(ge(col("l_shipdate"), date("1994-01-01")), lt(col("l_shipdate"), date("1995-01-01")),
                between(col("l_discount"), dec("0.05"), dec("0.07")), lt(col("l_quantity"), lit(24))))
        .aggregate(List.of(), Agg.sum("revenue", mul(col("l_extendedprice"), col("l_discount"))));

try (Engine engine = new Engine(catalog, Path.of("/data/tpch-sf100"), Options.defaults())) {
    Query q = engine.prepare(q6, Engine.Mode.RESIDENT);   // plan, generate, compile, load
    Result r = q.execute();                                // run; call as often as needed
    r.columns();   // ["revenue"]
    r.rows();      // List<Object[]>; decimal sums come back as BigDecimal
}
```

A join with grouping, ordering and a limit (TPC-H Q3):

```java
PlanNode customers = PlanNode.scan("customer").filter(eq(col("c_mktsegment"), str("BUILDING")));
PlanNode orders = PlanNode.scan("orders").filter(lt(col("o_orderdate"), date("1995-03-15")))
        .join(customers, "o_custkey", "c_custkey");
PlanNode q3 = PlanNode.scan("lineitem").filter(gt(col("l_shipdate"), date("1995-03-15")))
        .join(orders, "l_orderkey", "o_orderkey")
        .aggregate(List.of("l_orderkey", "o_orderdate", "o_shippriority"),
                Agg.sum("revenue", mul(col("l_extendedprice"), sub(lit(1), col("l_discount")))))
        .orderBy("-revenue", "o_orderdate").limit(10);
```

`jitexec-bench/src/main/java/ai/beestream/jitexec/bench/Tpch.java` has all 22 TPC-H queries written
this way, and `Tpcds.java` all 99 TPC-DS queries. Together they are the most complete reference for the
API.

## Supported operators

### Plan nodes

| Node | Meaning | Notes |
|---|---|---|
| `scan(table)` | Read a table | Only the columns the plan uses are decoded |
| `filter(expr)` | Keep rows | A filter right after `aggregate` is its `HAVING` |
| `derive(name, expr)` | Add a column computed while decoding | `year(date)`, `digits(col, from, len)`, aliases, wide-string tests |
| `join(build, probeKey, buildKey)` | Inner equi-join on one integer key | The build side must have unique keys (a primary key) |
| `join(build, probeKeys, buildKeys)` | Inner equi-join on several integer keys | A hash table of the build's row ids; the build is a scan with filters |
| `semiJoin`, `antiJoin` | `EXISTS`, `NOT EXISTS` | Build keys may repeat |
| `leftJoin(build, ...)` | Left outer join | With an aggregate as the build; missing rows read 0 |
| `crossJoin(scalar)` | Join an aggregate without groups to every row | For scalar subqueries |
| `aggregate(groupBy, aggs...)` | Group and aggregate | Also as the build side of a join (see below) |
| `orderBy(cols...)`, `limit(n)` | Sort, top-N | `-col` sorts descending; top-N runs on the device |
| `select(cols...)` | Choose and order output columns | |
| `project(as(name, expr)...)` | Expressions over the result | On the host; division is allowed here |
| `unionAll(inputs...)` | `UNION ALL` of results | On the host |
| `window(name, func, arg, partitionBy, orderBy)` | A window function over a result | On the host: `rank`, `dense_rank`, `row_number`, and `sum`, `avg`, `min`, `max`, `count` over the partition, or up to the row and its peers with an order; `windowRows` frames by rows |

### Operators over results

Once a plan has aggregated, the rest runs on the host over the result rows. There, joins have no
restrictions:

- Two results join by hashing one of them: inner, left, full outer (`fullJoin`), semi and anti, on any
  number of keys (`join`, `leftJoin`, `semiJoin`, `antiJoin` with key lists). Without keys, `crossJoin`
  pairs every row of both.
- A result joins a scan by one key by reading only the rows whose keys it holds. This is how wide strings
  (names, descriptions, addresses) reach the output.
- An aggregate over a result supports every function, NULL-aware.

`INTERSECT` and `EXCEPT` are semi and anti joins of distinct results. `ROLLUP` is a union of aggregates of
one result, one per prefix of its keys; `Tpcds.rollup` builds it.

### Aggregates (`Agg`)

| Function | Where |
|---|---|
| `sum`, `count`, `avg` | Everywhere: per thread for few groups, per key with atomics for wide keys |
| `min` | As a join build over 32-bit values (TPC-H Q2: a part's lowest supply cost) |
| `mixed` | As a join build: 1 where a key's values differ (Q21: orders with several suppliers) |
| `countDistinct` | Alone in its aggregate, up to 16M groups, through a hash set on the device (Q16) |
| `single` | A value every row of a group shares, checked (Q2's supplier at the lowest cost) |
| `max`, `stddev` | On the host, over a result |

Grouping by columns that are neither one key nor columns a join on it brings in uses a hash group-by on the
device: the group columns pack into one 64-bit key, and each group's count and sums add up atomically.

### Expressions (`Expr`)

- **Values:** `col`, `lit` (integer), `dec` (decimal), `date`, `str`.
- **Arithmetic:** `add`, `sub`, `mul`, `neg`, exact on integers, dates and decimals; a date plus or minus
  whole days is a date. `div` only on the host, in `project`.
- **Comparisons:** `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `between`, `in`.
- **Logic:** `and`, `or`, `not`, and `when(cond, then, otherwise)` for `CASE`.
- **Strings:** `like` with `%` and `_`. Equality and `IN` work on any string column.
- **NULL:** `isNull`, `isNotNull`, `coalesce`, and `nullValue()` for a NULL literal.
- **On the host only:** `substr`, `lower`, `upper`, `concat`, `abs`, `round`, `sqrt`.
- **Over the whole result, on the host:** `sumOver`, `maxOver`, for Q11's share of the total and Q15's top
  supplier.

### Types

`INTEGER` (32- or 64-bit in the file), `DATE`, `DECIMAL(scale)` (stored in the file as `DOUBLE` or
integers) and `STRING`.

Every value is carried as an exact integer: decimals unscaled, dates as days, strings as dictionary codes.
Each column takes the narrowest width its Parquet statistics allow, so a discount column uses 1 byte per
row. Sums are exact. A value outside its column's range, or not exact at its scale, fails the query. So
does any expression that could overflow 64 bits.

### NULL

A column may hold NULLs when its files mark it optional and their statistics count nulls in it (or do not
say). Such a column stores NULL as one value above its largest, so NULL groups, sorts and joins like any
other value and a column without nulls pays nothing. The semantics are SQL's:

- Arithmetic on a NULL gives NULL. Conditions have three values, and a filter keeps only rows where its
  condition is TRUE; `NOT` of UNKNOWN stays UNKNOWN, and a `CASE` with an UNKNOWN condition takes `ELSE`.
- A NULL join key matches nothing: inner and semi joins drop the row, anti joins keep it, left joins give
  it no match.
- `SUM`, `AVG` and `COUNT(x)` (`Agg.count(name, x)`) skip NULLs. A group with no values gets a NULL sum or
  average. NULL is its own group.
- Results sort NULLs last, ascending or descending, as DuckDB does. A sort key ending in `" nulls first"`
  puts them first.

## Execution modes

All five modes run every plan. They differ in where the data is decoded and where it lives.

| Mode | Decodes | Data lives | Use it for |
|---|---|---|---|
| `RESIDENT` | Once, on the host, at prepare | GPU memory, shared by all resident queries of an engine | Repeated queries over hot data |
| `STREAMED` | Every run, on the host, in batches overlapped with the GPU | Host, copied over PCIe | Data that does not fit in GPU memory |
| `DEVICE` | Every run, on the GPU with libcudf | GPU memory, per batch | Cold data on CUDA machines |
| `CPU` | Every run, on the host | Host | Machines without a GPU; the like-for-like comparison with DuckDB |
| `CPU_RESIDENT` | Once, on the host | Host memory | Repeated queries without a GPU |

The CPU modes run the GPU kernels themselves. Each kernel's `KernelContext` becomes a host context, and
each grid-stride loop becomes one contiguous range of rows per thread. Array accesses go straight to
memory, and the atomics are real. So every operator the GPU supports also runs on the CPU, with no second
code generator.

On the CPU, a kernel's row tests also run as vector instructions (the incubating Vector API, so run with
`--add-modules jdk.incubator.vector`). Each block of rows (16 with 128-bit vectors) is tested at once, and
the kernel's body then runs only for the rows that pass. This applies where the column statistics estimate
that at most half the rows pass; `-Djitexec.cpuVector=false` turns it off. Vector code needs more warm-up runs
than scalar code before it reaches full speed.

## Embedding jitexec in another engine

jitexec has no SQL parser and no engine adapters yet. It is meant to sit under an engine that already
parses and optimises SQL, as its execution layer for the plans it can run. To use it from another engine:

1. **Map the schema.** Declare each table in a `Catalog`, with its columns as `INTEGER`, `DATE`,
   `DECIMAL(s)` or `STRING`. Point the `Engine` at a directory with one folder of Parquet files per table.
2. **Translate the plan.** Walk the engine's physical plan, from Spark, Trino, Calcite or Substrait, and
   build the matching `PlanNode` tree:
   - scans with pushed-down filters become `scan(...).filter(...)`;
   - hash joins become `join`, `semiJoin`, `antiJoin` or `leftJoin`, with the smaller side as the build;
   - aggregations become `aggregate`;
   - sorts with limits become `orderBy(...).limit(...)`.

   Correlated subqueries become joins against aggregates, the way the TPC-H plans in `Tpch.java` do it.
3. **Fall back on refusal.** jitexec throws `IllegalArgumentException` or `IllegalStateException` for
   anything it cannot run exactly. `prepare` throws for an unsupported shape or a possible overflow.
   `execute` throws when the data breaks an assumption, such as repeated keys in an inner join's build or
   a value outside its column's range. Catch either and run that query, or that subtree, on the host
   engine.
4. **Pick a mode.**
   - `RESIDENT` or `CPU_RESIDENT` for dashboards and repeated queries over the same tables.
   - `DEVICE` or `STREAMED` for one-off scans of cold files on a GPU machine.
   - `CPU` where there is no GPU.
5. **Read the result.** A `Result` is a list of column names plus rows of `Object[]`:
   - numbers as `Long`, `BigInteger` or `BigDecimal`;
   - averages as `Double`;
   - dates as `LocalDate`;
   - strings as `String`.

One `Engine` can prepare many queries. In the resident modes they share one copy of each column, so eight
TPC-H queries at SF100 hold 18.6 GB of GPU memory together instead of 55.3 GB. Prepare once and call
`execute()` per request.

## Design choices

- **Generated, fused kernels rather than a library of operators.** One kernel per pipeline avoids
  writing intermediate columns to memory, which matters because these kernels are bound by memory
  bandwidth. Generating code also lets each column keep its own narrow width without one pre-written
  kernel per combination of widths. It also compiles literals and dictionary codes in as constants, and it
  avoids interpreting expressions inside a GPU kernel. Steps that do not depend on the query stay
  hand-written (`jitexec-kernels`).
- **Kernel cache.** Kernels are named by a hash of their source. Their bytecode is kept in
  `~/.cache/jitexec/kernels`, so a later JVM preparing the same plan skips javac. The `jitexec.kernelCache`
  property moves the cache, and `off` turns it off. javac compiles against only TornadoVM's API and
  jitexec, not the application's class path. TornadoVM's own compile for the device is not cached.
- **No compare-and-swap.** TornadoVM's array atomics return no value, so hash tables are filled in
  claim-and-verify rounds. The GPU runs a fixed number of rounds and the CPU stops as soon as every row has
  a slot. A check kernel fails the query if any row was left out.
- **Exact by construction.** There are no floating-point aggregates. The planner refuses an expression
  whose bounds could overflow 64 bits, and the decoders refuse any value that does not fit its declared
  type.

## Limits

- **Joins on the device** (before the plan aggregates; joins of results have no such limits):
  - Inner joins need a unique build side.
  - Key-indexed builds allocate the key's whole range.
  - A multi-key build must be a scan with filters.
  - Left joins work only with an aggregate as the build.
  - String keys must be the same column on both sides, so that their dictionary codes compare.
- **Strings:**
  - Strings are dictionary codes, so every distinct value is read at prepare.
  - Device mode matches at most 256 distinct values per column.
  - Wide strings (names, comments) can be tested, or joined after the aggregate, but not grouped by or
    carried through a join.
- **Values and expressions:**
  - NULLs are read in the CPU and GPU modes, but not yet in device mode, which refuses such columns.
  - `MIN`, `COUNT(DISTINCT)` and `SINGLE` over a value that may be NULL work only as join builds (`MIN`)
    or not at all. A sum or average over such a value moves the aggregate's `HAVING`, sort and limit to the
    host.
  - No division on the device.
  - No `MAX` as a build.
  - `MIN` and `MIXED` only as join builds over 32-bit values.
- **Collecting every group** (no limit) keeps at most 2M groups, and fails rather than drop any.
- **Hash group-by:** its group columns must pack into 62 bits. It is checked in the CPU modes; its GPU
  run is not yet verified.
- **Repeated subplans:** a plan that uses one result twice (a rollup, a self-join) computes it each time.
- **Platforms:**
  - The GPU modes are measured on NVIDIA GPUs through TornadoVM's CUDA (PTX) backend. TornadoVM's OpenCL
    and Metal backends are not tested.
  - Device mode is CUDA only and needs libcudf 26.08.
- **Memory:** eight resident TPC-H queries at SF100 in one engine need a 96 GB heap and 72 GB of GPU
  memory.

## Building and running

```bash
mvn -q install                    # builds and runs the unit tests
mvn -q package -DskipTests        # jitexec-bench/target/lib holds the runtime class path
```

Run TPC-H with the bench runner. It prints one JSON line per run with timings and the answer check:

```bash
java --add-modules jdk.incubator.vector -cp "jitexec-bench/target/lib/*" ai.beestream.jitexec.bench.Bench \
    --query 6 --sf 10 --data /data/tpch/sf10 --answers /data/answers/sf10 --mode cpu --warmup 3 --runs 9
```

TPC-DS runs the same way with `--suite tpcds`. `spike/scripts/gen_tpcds.py` writes its Parquet tables
with DuckDB's `dsdgen`, and with `--answers` DuckDB's answers to all 99 queries.

On a CUDA machine, `scripts/jitexec.sh` runs the bench under a TornadoVM SDK, and `scripts/core-check.sh`
runs every query in every mode against DuckDB's answers. Both scripts describe their environment
variables at the top. `--mode` takes `resident`, `streamed`, `device`, `cpu` or `cpu_resident`.

## Repository layout

- `jitexec-*`: the engine library.
- `scripts/`: run and check scripts for the library.
- `index.html`, `velox-on-tornadovm.pdf`: the original architecture write-up.
- `plan/`, `velox-on-tornadovm-plan.pdf`: the implementation plan.
- `spike/`: the measurement harness that preceded the library.
  - `harness/src/vxspike/`: hand-written TPC-H Q1, Q3, Q6 and Q12 on TornadoVM 8.2.0.
  - `scripts/`: build, run and campaign scripts, including the DuckDB, Velox, Velox cuDF and Spark
    baselines (`all22.sh` runs those on all 22 queries).
  - `results/`: logs, trace summaries, raw JSON lines and reference answers.
  - `REPORT-week1.md` … `REPORT-week4.md`, `report-week4.html`: the measurement reports.

```bash
bash spike/scripts/harness.sh build
bash spike/scripts/harness.sh run 10 6                  # SF10 Q6, host Parquet decode
bash spike/scripts/harness.sh run 10 6 --decode cudf    # Parquet decoded on the GPU (needs libcudf 26.08)
```
