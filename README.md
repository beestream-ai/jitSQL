# jitSQL: a JIT-compiled columnar query engine for GPUs and CPUs, in Java

jitSQL runs analytical queries over Parquet files. It turns each query plan into Java kernels: one fused
kernel per pipeline that filters, joins and aggregates in a single pass, specialised to the query's
expressions and to the storage width of each column. [TornadoVM](https://github.com/beehive-lab/TornadoVM)
compiles these kernels for the GPU. On the CPU the same kernels run on every core, with their row tests
vectorized through the Java Vector API.

It is a library, not a database server. You describe a query as a tree of plan nodes (`scan`, `filter`,
`join`, `aggregate`, `orderBy`, ...), prepare it once and execute it as often as you like. Answers are exact:
decimals are carried as scaled 64-bit integers, and any expression that could overflow is refused at prepare.

What it runs, every answer checked against DuckDB:

- **TPC-H, all 22 queries:** in the CPU modes at SF1, SF10 and SF100, and in the three GPU modes at SF10.
  At SF100 the GPU modes are checked on 21 queries; Q2 was refused there by an overflow guard that has
  since been narrowed, and has not been measured on the GPU at SF100 again.
- **TPC-DS, all 99 queries:** in the CPU modes at SF1, and with the data resident on the CPU at SF10 (97 of
  99: q67 differs only by DuckDB's rounding of double sums, and q72 is left out for its run time).

Headline numbers, TPC-H SF100 on an NVIDIA A100 with a 128-core Arm host (DuckDB 2.0.1 with 128 threads, the
same Parquet files; details in [Performance](#performance)):

- With the tables resident on the GPU, jitSQL is faster than DuckDB on 20 of the 21 measured queries, and
  more than 10× faster on 17. Q6 takes 4.5 ms against 431 ms, and Q21 58 ms against 3.2 s.
- Reading the files on every run, as DuckDB does, it is faster on 13 of 21.
- On the CPU alone, with the data decoded in memory, it is faster than DuckDB on 20 of 22 queries and takes
  4.8 s for all 22 against DuckDB's 21.2 s. Reading the files every run, it takes 23.7 s.

## Contents

- [Architecture](#architecture)
- [Using it](#using-it)
- [Supported operators](#supported-operators)
- [Execution modes](#execution-modes)
- [How the CPU runs GPU kernels](#how-the-cpu-runs-gpu-kernels)
- [Performance](#performance)
- [Integrating jitSQL with other systems](#integrating-jitsql-with-other-systems)
- [Design choices](#design-choices)
- [Limits](#limits)
- [Building and running](#building-and-running)
- [Repository layout](#repository-layout)

## Architecture

```mermaid
flowchart TB
    subgraph API["Your application or engine"]
        P["PlanNode tree<br/>scan · filter · join · aggregate · window · union · orderBy · limit"]
        C["Catalog<br/>table and column types"]
    end

    subgraph RT["jitsql-runtime"]
        E["Engine.prepare(plan, mode)"]
        N["NULL rewrites<br/>guards on join keys, nullable sums"]
        L["Planner<br/>device pipelines, builds, sinks"]
        H["Host result layer<br/>joins, windows, unions, rollups over results"]
    end

    subgraph EX["jitsql-expr"]
        G["Kernel generators<br/>filter+aggregate, keyed and hash aggregates,<br/>join and hash builds, MIN / MIXED / DISTINCT, top-N"]
        K["KernelCompiler<br/>javac in memory + disk cache"]
        V["CPU rewrite<br/>contiguous row ranges, Vector API row tests,<br/>per-worker sums instead of atomics"]
    end

    subgraph DATA["Data path"]
        PQ["jitsql-parquet<br/>footers, statistics, dictionaries;<br/>page decoder with Vector API narrowing"]
        CU["libcudf reader<br/>(device mode)"]
        COL["jitsql-columnar<br/>exact integer columns at the narrowest width"]
    end

    subgraph BE["Backends"]
        TV["TornadoVM task graphs<br/>GPU: resident · streamed · device"]
        CPU["Host thread pool<br/>CPU: cpu · cpu_resident"]
    end

    P --> E
    C --> E
    E --> N --> L --> G --> K
    L --> H
    PQ --> COL
    CU --> COL
    COL --> TV
    COL --> CPU
    K -- "kernel bytecode" --> TV
    K --> V -- "host kernel" --> CPU
    TV --> H
    CPU --> H
    H --> R["Result: columns + rows"]
```

1. **Plan.** The application builds a `PlanNode` tree over tables declared in a `Catalog`.
2. **Rewrite for NULL.** Plans over nullable columns get explicit guards: a NULL join key matches nothing,
   and a sum over a value that may be NULL counts its non-NULL rows alongside.
3. **Lower.** `Engine.prepare` splits the plan into a probe pipeline and the builds it joins against.
   Each build becomes a key-indexed array, a hash table, a per-key aggregate or a distinct set. The sink is
   per-thread sums, per-key sums with a top-N, a hash group-by, or a distinct count.
4. **Generate.** Each pipeline and build becomes Java source for one fused kernel, written against
   TornadoVM's `KernelContext`. Literals, dictionary codes, key ranges and column widths are compiled in as
   constants.
5. **Compile.** `KernelCompiler` compiles the source in memory with javac and caches the bytecode in the
   JVM and on disk. TornadoVM compiles that bytecode for the GPU; for the CPU, `CpuKernel` rewrites the
   source first (see [How the CPU runs GPU kernels](#how-the-cpu-runs-gpu-kernels)).
6. **Decode.** Column values are read from Parquet, by jitSQL's own page decoder on the host or by
   libcudf on the GPU. Each value becomes an exact integer at the narrowest width its statistics allow.
7. **Execute.** The kernels run as a TornadoVM task graph on the GPU, or on a host thread pool. What
   follows the first aggregate runs on the host over the result rows: projections with division, joins of
   results, window functions, unions, rollups and the final sort.

### Modules

| Module | Contents |
|---|---|
| `jitsql-columnar` | Logical types (`INTEGER`, `DATE`, `DECIMAL(s)`, `STRING`), table definitions and the catalog, dictionaries, column batches |
| `jitsql-kernels` | Hand-written kernels that do not depend on the query: fills, chunked reductions, keeping columns on the device |
| `jitsql-expr` | The expression IR with exact decimal typing and overflow checks; the kernel generators; the in-memory compiler and its cache; the host rewrite of kernels and their Vector API row tests |
| `jitsql-parquet` | Parquet footers, statistics and dictionaries; a page decoder that checks and narrows each value to its column's width |
| `jitsql-runtime` | The `PlanNode` API, the NULL rewrites, the planner, the GPU and CPU executors, and the host operators over results |
| `jitsql-bench` | The TPC-H and TPC-DS schemas, all 22 and all 99 queries as plans, and a runner that times them and checks every answer |

## Using it

Requirements:

- JDK 22 or later.
- `tornado-api` 8.2.0 on the class path. The CPU modes need nothing more.
- For the GPU modes, a TornadoVM 8.2.0 SDK.
- For device mode, TornadoVM's CUDA backend with `tornado-cudf` and libcudf.

Run the JVM with `--add-modules jdk.incubator.vector`.

The data directory holds one folder of Parquet files per table: `<data>/<table>/*.parquet`.

```java
import static ai.beestream.jitsql.columnar.SqlType.*;
import static ai.beestream.jitsql.columnar.TableDef.table;
import static ai.beestream.jitsql.expr.Expr.*;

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

`jitsql-bench/src/main/java/ai/beestream/jitsql/bench/Tpch.java` has all 22 TPC-H queries written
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
| `sum`, `count`, `avg` | Everywhere: per thread for few groups, per key for wide keys (atomics on the GPU, per-worker sums on the CPU) |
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

## How the CPU runs GPU kernels

The CPU modes run the GPU kernels themselves, so every operator the GPU supports also runs on the CPU, with
no second code generator. `CpuKernel` rewrites each kernel's source before compiling it for the host:

- **Threads.** The `KernelContext` becomes a host context, and each grid-stride loop becomes one contiguous
  range of rows per virtual thread. A worker of the thread pool runs a few virtual threads in turn, so that
  uneven ranges even out. Array accesses go straight to the arrays' memory segments.
- **Vector API row tests.** The conjuncts of a kernel's filter that read only the current row are written
  again with the Vector API, from the same typed expressions. A block of rows (16 with 128-bit vectors, up
  to 64) is tested at once, in int lanes or in long lanes when a value needs 64 bits, with NULLs handled as
  three-valued logic. The kernel's scalar body then runs only for the rows whose bit is set, and still
  tests everything itself. The block test is used where the column statistics estimate that at most half
  the rows pass; `-Djitsql.cpuVector=false` turns it off.
- **Sums without atomics.** An array a kernel only adds to (per-key sums, group counts, flags) is not
  added to atomically. Each worker adds into its own copy, and the copies are merged in parallel after the
  kernel, when the copies hold at most 8 elements per add the kernel made in its previous run (before its
  first run, per input row) and take at most 256 MB together. Counting adds rather than rows matters for
  selective kernels: Q17's per-part build adds for only 1% of the parts, and merging copies of every part
  would cost more than the atomics it saves. Otherwise each worker sums consecutive adds to the same index
  and makes one atomic add per run, which removes most atomics where keys are clustered, such as
  `l_orderkey` in `lineitem`; a kernel whose adds seldom repeat an index uses plain atomic adds. Until a run has shown which, one worker
  combines runs to count repeats and the others add atomically.
  `-Djitsql.cpuSums=copies|runs|atomic` forces one way, for comparison.

On a 12-core Apple Silicon laptop at SF1, the row tests cut the kernel time of the 22 TPC-H queries from
149 ms to 135 ms, and the per-worker sums to 117 ms. The gains are in the selective scans (Q6, Q12 and Q14
about 2× faster) and in the keyed aggregates (Q13 3×, Q22 4.6×, Q18 1.35×). Hash probes stay scalar: neither
128-bit NEON nor the Vector API can gather from off-heap memory, and with every core busy the probes are
bound by memory, not by instructions. Vector code also needs more warm-up runs than scalar code before the
JIT compiler has compiled it.

### Reading less in `CPU` mode

In `CPU` mode, a table read by one pipeline with a filter is read filter first:

- **Row groups skipped by statistics.** Where a row group's min/max statistics show that no row can pass
  a comparison of an integer or date column with a constant (or `IN` constants), the row group is not
  read at all. That column is filled once with a value that fails the comparison, so the kernels drop
  those rows.
- **Filter columns first.** In the other row groups, the columns of the filter and of the join keys are
  read for every row. The filter's row-local tests then run with the Vector API, as in the kernels, and the
  remaining columns are read only for the rows that may pass. A page with no such row is not even
  uncompressed. This applies where the statistics estimate that at most 30% of the rows pass.

Rows not read keep whatever they held. The kernels test every row and never read further for one that
fails. On TPC-H's own files, which are ordered by order key, row groups seldom skip and the gain is 7 to
13% on Q6, Q14, Q15 and Q20 at SF10. With `lineitem` ordered by ship date, as time-ordered data usually
is, the same queries take 34, 30, 24 and 144 ms against 91, 114, 98 and 208 ms (Apple Silicon laptop).

## Performance

TPC-H at SF100, all times in milliseconds, medians of warm runs, each answer checked against DuckDB's. The
machine has an NVIDIA A100 (80 GB) and a 128-core Arm (Neoverse-N1) host. DuckDB 2.0.1 runs with 128
threads over the same Parquet files. Spark is Apache Spark 4.2.1 on the CPU, in local mode over the same
files.

| Query | jitSQL GPU resident | jitSQL GPU from files | jitSQL CPU resident | jitSQL CPU from files | DuckDB | Spark |
|---|---|---|---|---|---|---|
| Q1 | 15.3 | 593 | 63.6 | 1311 | 454 | 2697 |
| Q2 | – | – | 279 | 421 | 269 | 4930 |
| Q3 | 36.0 | 717 | 189 | 1274 | 844 | 9188 |
| Q4 | 8.4 | 675 | 75.2 | 642 | 470 | 4848 |
| Q5 | 11.7 | 740 | 78.6 | 1265 | 1010 | 18293 |
| Q6 | 4.5 | 447 | 35.1 | 958 | 431 | 992 |
| Q7 | 150 | 830 | 142 | 1530 | 1036 | 9343 |
| Q8 | 22.8 | 953 | 205 | 1700 | 1274 | 15243 |
| Q9 | 85.7 | 1310 | 659 | 2301 | 2302 | 27804 |
| Q10 | 16.8 | 756 | 92.3 | 1091 | 1074 | 8464 |
| Q11 | 296 | 391 | 258 | 418 | 206 | 5106 |
| Q12 | 8.7 | 705 | 59.9 | 842 | 538 | 3368 |
| Q13 | 45.7 | 860 | 450 | 1045 | 1600 | 6351 |
| Q14 | 4.4 | 594 | 37.7 | 1042 | 785 | 2122 |
| Q15 | 62.6 | 565 | 133 | 1100 | 801 | 3473 |
| Q16 | 67.0 | 278 | 156 | 297 | 342 | 3295 |
| Q17 | 38.6 | 1154 | 486 | 1321 | 966 | – |
| Q18 | 53.4 | 527 | 453 | 1096 | 1557 | 17245 |
| Q19 | 6.8 | 1140 | 44.1 | 1285 | 764 | 1873 |
| Q20 | 171 | 1134 | 458 | 1419 | 895 | 5210 |
| Q21 | 57.6 | 1353 | 430 | 1201 | 3191 | 26456 |
| Q22 | 8.6 | 179 | 54.9 | 175 | 368 | 2715 |

- **jitSQL GPU from files** is the better of `STREAMED` (host decode, overlapped copies) and `DEVICE`
  (libcudf decode on the GPU).
- **jitSQL CPU** columns are the current kernels (Vector API row tests, per-worker and run sums) at 128
  threads. Against the earlier scalar kernels they total 4.84 s against 4.92 s resident; Q22 (172 to 55 ms)
  and Q18 (551 to 453 ms) gained most, while Q13 (384 to 450 ms) and Q7 (121 to 142 ms) are slower.
- Q2 on the GPU at SF100 was refused by an overflow guard at the time of measurement; see the note at the
  top. Spark's Q17 failed with an executor timeout.

What the numbers say:

- **Resident on the GPU** only the kernels and the host work after the aggregate remain: 18 of the 21
  queries take 4 to 90 ms, and Q7, Q11 and Q20 take 150 to 300 ms.
- **From files** the time is decoding and moving data: mostly 0.5 to 1.4 s per query whether the decoding
  is on the host or on the GPU, which is DuckDB's range. jitSQL wins where the work after decoding is heavy
  (joins and group-bys: Q9, Q13, Q18, Q21) and loses on the light scans (Q1, Q6, Q12, Q19).
- **On the CPU** with data in memory, the same kernels are 2 to 19 times faster than DuckDB on 20 of the
  22 queries. From files they are as fast as DuckDB at SF10 (3.0 s against 3.1 s for all 22) and 13% slower
  at SF100; the Parquet decoder is the bottleneck there, not the kernels.
- Spark on the CPU is 2 to 25 times slower than DuckDB on the same files.

The raw tables for both scale factors are in `spike/results/all22-summary.md` (baselines) and come from the
runners in `scripts/` and `spike/scripts/`.

## Integrating jitSQL with other systems

jitSQL has no SQL parser and no adapters for other engines yet. It is built to be the execution layer
under a system that already parses, plans and optimises queries. The interface is small: a `Catalog`, a
directory of Parquet files per table, a `PlanNode` tree in, and a `Result` out. Being plain Java, it runs
in the same JVM as the engine that calls it, with no native bridge and no copy of the plan across a
process boundary.

### The contract

1. **Schema.** Declare each table in a `Catalog`, with its columns as `INTEGER`, `DATE`, `DECIMAL(s)` or
   `STRING`. Point the `Engine` at a directory with one folder of Parquet files per table. jitSQL reads
   the footers, statistics and dictionaries at prepare, and sizes every column from them.
2. **Plan.** Build the `PlanNode` tree from the engine's physical plan:
   - scans with pushed-down filters become `scan(...).filter(...)`;
   - hash joins become `join`, `semiJoin`, `antiJoin`, `leftJoin` or `fullJoin`, with the smaller side as
     the build;
   - aggregations become `aggregate`; window functions become `window`; `UNION ALL` becomes `unionAll`;
   - sorts with limits become `orderBy(...).limit(...)`.

   Correlated subqueries become joins against aggregates, `EXISTS` a semi join, `INTERSECT` and `EXCEPT`
   semi and anti joins of distinct results, and `ROLLUP` a union of aggregates. `Tpch.java` and
   `Tpcds.java` show each of these on real queries.
3. **Refusal and fallback.** jitSQL runs a plan exactly or not at all. `prepare` throws an unchecked
   exception (`UnsupportedOperationException`, `IllegalArgumentException`, `IllegalStateException` or
   `ArithmeticException`) for a shape it cannot run or a sum that could overflow. `execute` throws when the data breaks an assumption, such as
   repeated keys in an inner join's build or a value outside its column's range. The calling engine
   catches the exception and runs that query, or that subtree, itself.
4. **Mode.** `RESIDENT` or `CPU_RESIDENT` for dashboards and repeated queries over the same tables;
   `DEVICE` or `STREAMED` for one-off scans of cold files on a GPU machine; `CPU` where there is no GPU.
   One `Engine` can prepare many queries, and in the resident modes they share one copy of each column:
   eight TPC-H queries at SF100 hold 18.6 GB of GPU memory together instead of 55.3 GB.
5. **Result.** A `Result` is a list of column names and rows of `Object[]`: numbers as `Long`,
   `BigInteger` or `BigDecimal`, averages as `Double`, dates as `LocalDate`, strings as `String`, NULL as
   `null`.

### Where it fits

- **Calcite-based systems** (and anything that emits Calcite relational algebra) are the most direct fit:
  a rule set that matches the supported operators and converts them to `PlanNode`s, with Calcite's own
  enumerable operators as the fallback for the rest.
- **Substrait** gives one translation for every system that can export Substrait plans (DataFusion and
  DuckDB's Substrait extension among them): a reader producing `PlanNode` trees, refusing the relations
  jitSQL lacks.
- **Spark** can offload whole stages in the way Gluten offloads to Velox: a physical-plan rule replaces a
  supported subtree with a node that calls jitSQL in the executor's JVM. Since jitSQL is Java, the
  results return as rows without a JNI or Arrow boundary, although a columnar return would serve Spark's
  vectorized readers better.
- **Trino, Presto and Flink** can do the same from their own plan rewrites, for aggregation-heavy
  fragments over Parquet.

### What integration still needs

- **Input other than Parquet directories.** Columns are read from Parquet files only. Taking Arrow
  vectors or an engine's in-memory batches would let a host engine pass data it already holds.
- **Columnar results.** Results are rows. An Arrow or column-batch result would avoid boxing large outputs.
- **Partial plans.** A plan is run whole. Running a subtree and returning its rows to the host engine's
  operators works through the exceptions above, but there is no streaming interface for it yet.
- **Statistics.** jitSQL sizes each column from the files' statistics, and a value outside that range
  fails the query rather than widen the column. Sources without trustworthy statistics need a first pass
  to compute them.

## Design choices

- **Generated, fused kernels rather than a library of operators.** One kernel per pipeline avoids
  writing intermediate columns to memory, which matters because these kernels are bound by memory
  bandwidth. Generating code also lets each column keep its own narrow width without one pre-written
  kernel per combination of widths. It also compiles literals and dictionary codes in as constants, and it
  avoids interpreting expressions inside a GPU kernel. Steps that do not depend on the query stay
  hand-written (`jitsql-kernels`).
- **Kernel cache.** Kernels are named by a hash of their source, the JDK, and the jitSQL and TornadoVM
  builds they link against. Their bytecode is kept in `~/.cache/jitsql/kernels`, so a later JVM preparing
  the same plan skips javac. The `jitsql.kernelCache`
  property moves the cache, and `off` turns it off. javac compiles against only TornadoVM's API and
  jitSQL, not the application's class path. TornadoVM's own compile for the device is not cached.
- **No compare-and-swap.** TornadoVM's array atomics return no value, so hash tables are filled in
  claim-and-verify rounds. The GPU runs a fixed number of rounds and the CPU stops as soon as every row has
  a slot. A check kernel fails the query if any row was left out.
- **One code generator for both backends.** The CPU runs the GPU kernels, rewritten at the source level,
  rather than a second set of operators. A new operator works on both at once, and the CPU modes double as
  a check of the GPU kernels' logic.
- **Results on the host.** Everything after the first aggregate (joins of results, windows, unions,
  rollups, division) runs on the host over result rows, which are few. This keeps the kernels simple and
  is what lets all 99 TPC-DS queries run.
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
  - Wide strings (names, comments: string columns without a dictionary in tables of more than 65,536 rows)
    can be tested, or joined after the aggregate. They can be grouped by or carried through a join only in
    tables of at most 262,144 rows, where every value is read into a dictionary at prepare.
- **Values and expressions:**
  - NULLs are read in the CPU and GPU modes, but not yet in device mode, which refuses such columns.
  - `MIN`, `COUNT(DISTINCT)` and `SINGLE` over a value that may be NULL work only as join builds (`MIN`)
    or not at all. A sum or average over such a value moves the aggregate's `HAVING`, sort and limit to the
    host.
  - No division on the device.
  - No `MAX` as a build.
  - `MIN` and `MIXED` only as join builds over 32-bit values.
- **Collecting every group** (no limit) keeps at most 2M groups, and fails rather than drop any.
- **Hash group-by:** its group columns must pack into 62 bits, and it holds at most 2^24 (16.7M) groups,
  failing rather than dropping any. It is checked in the CPU modes; its GPU run is not yet verified.
- **Repeated subplans:** a plan that uses one result twice (a rollup, a self-join) computes it each time.
  This makes a few TPC-DS queries slow: at SF10 on 128 cores q67 takes 178 s, q75 59 s and q14 31 s, and
  q72 runs for hours; DuckDB takes 11.5 s for all of TPC-DS at SF10.
- **Checked scale:** TPC-DS answers are checked at SF1 in the CPU modes and at SF10 with the data resident
  on the CPU; the GPU modes are not checked yet.
- **NULL integers** need Parquet statistics whose largest value is below 2^31 - 1, so that one value is
  left above it for NULL; otherwise the column is refused.
- **Joins of results** on the host keep the probe side's column where both sides have a column of the same
  name; give non-key columns distinct names.
- **Platforms:**
  - The GPU modes are measured on NVIDIA GPUs through TornadoVM's CUDA (PTX) backend. TornadoVM's OpenCL
    and Metal backends are not tested.
  - Device mode is CUDA only and needs libcudf 26.08.
- **CPU vectorization:** only row tests are vectorized; hash probes and the rest of a kernel's body are
  scalar. The vector code needs more warm-up runs than scalar code.
- **Memory:** eight resident TPC-H queries at SF100 in one engine need a 96 GB heap and 72 GB of GPU
  memory.

## Building and running

```bash
mvn -q install                    # builds and runs the unit tests
mvn -q package -DskipTests        # jitsql-bench/target/lib holds the runtime class path
```

Run TPC-H with the bench runner. It prints one JSON line per run with timings and the answer check:

```bash
java --add-modules jdk.incubator.vector -cp "jitsql-bench/target/lib/*" ai.beestream.jitsql.bench.Bench \
    --query 6 --sf 10 --data /data/tpch/sf10 --answers /data/answers/sf10 --mode cpu --warmup 3 --runs 9
```

TPC-DS runs the same way with `--suite tpcds`. `spike/scripts/gen_tpcds.py` writes its Parquet tables
with DuckDB's `dsdgen`, and with `--answers` DuckDB's answers to all 99 queries.

On a CUDA machine, `scripts/jitsql.sh` runs the bench under a TornadoVM SDK, and `scripts/core-check.sh`
runs every query in every mode against DuckDB's answers. Both scripts describe their environment
variables at the top. `--mode` takes `resident`, `streamed`, `device`, `cpu` or `cpu_resident`.

## Repository layout

- `jitsql-*`: the engine library.
- `scripts/`: run and check scripts for the library.
- `index.html`, `jitsql.pdf`: the original architecture write-up.
- `plan/`, `jitsql-plan.pdf`: the implementation plan.
- `spike/`: the measurement harness that preceded the library.
  - `results/all22-summary.md`: DuckDB, Spark and earlier baselines on all 22 TPC-H queries at SF10 and
    SF100.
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
