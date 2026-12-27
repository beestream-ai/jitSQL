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

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/logo-dark.svg">
    <img src="docs/logo.svg" alt="jitSQL" width="440">
  </picture>
</p>

# jitSQL: a JIT-compiled columnar query engine for GPUs and CPUs, in Java

jitSQL runs analytical queries over Parquet files, Arrow batches or any other table source. It turns each query plan into Java kernels: one fused
kernel per pipeline that filters, joins and aggregates in a single pass, specialised to the query's
expressions and to the storage width of each column. [TornadoVM](https://github.com/beehive-lab/TornadoVM)
compiles these kernels for the GPU. On the CPU the same kernels run on every core, with their row tests
vectorized through the Java Vector API.

It is a library, not a database server, and it is meant to run under a SQL engine. Four integrations ship
with it, for Apache Calcite, Apache Flink, Apache Spark and Apache Kylin: the host engine parses and plans
the SQL, hands jitSQL the parts of the plan it can run, and runs the rest itself. A plan can also be built
directly as a tree of plan nodes (`scan`, `filter`, `join`, `aggregate`, `orderBy`, ...), prepared once and
executed as often as needed. Answers are exact: decimals are carried as scaled 64-bit integers, and any
expression that could overflow is refused at prepare.

What it runs, every answer checked against DuckDB:

- **TPC-H, all 22 queries,** as hand-written plans: in the CPU modes at SF1, SF10 and SF100, and in the
  three GPU modes at SF10. At SF100 the GPU modes are checked on 21 queries; Q2 was refused there by an
  overflow guard that has since been narrowed, and has not been measured on the GPU at SF100 again.
- **TPC-H from SQL text** at SF1: all 22 through Calcite and through Spark, 20 through Flink. jitSQL runs
  11 to 13 of them whole and parts of 3 to 4 more; the host engine runs the rest.
- **TPC-DS, all 99 queries,** as hand-written plans: in the CPU modes at SF1, and with the data resident on
  the CPU at SF10 (98 of 99: q67 differs only by DuckDB's rounding of double sums). All 99 take 96 s at
  SF10 on a 12-core Mac.
- **TPC-H on an Apple GPU,** all 22 queries at SF1 through TornadoVM's Metal backend, in `RESIDENT` and
  `STREAMED` mode (see [On an Apple GPU](#on-an-apple-gpu)).
- **TPC-H on an AMD GPU,** all 22 queries at SF10 through TornadoVM's HIP backend, in `RESIDENT` mode (see
  [On an AMD GPU](#on-an-amd-gpu)).

Headline numbers, TPC-H SF100 on an NVIDIA A100 with a 128-core Arm host (DuckDB 2.0.1 with 128 threads, the
same Parquet files; details in [Performance](#performance)):

- With the tables resident on the GPU, jitSQL is faster than DuckDB on 20 of the 21 measured queries, and
  more than 10× faster on 17. Q6 takes 4.5 ms against 431 ms, and Q21 58 ms against 3.2 s.
- Reading the files on every run, as DuckDB does, it is faster on 13 of 21.
- On the CPU alone, with the data decoded in memory, it is faster than DuckDB on 20 of 22 queries and takes
  4.8 s for all 22 against DuckDB's 21.2 s. Reading the files every run, it takes 23.7 s.

## Contents

- [Architecture](#architecture)
- [Getting started](#getting-started)
- [Integrations](#integrations)
- [Supported operators](#supported-operators)
- [Execution modes](#execution-modes)
- [How the CPU runs GPU kernels](#how-the-cpu-runs-gpu-kernels)
- [Reading Parquet](#reading-parquet)
- [Other table sources](#other-table-sources)
- [Performance](#performance)
- [Design choices](#design-choices)
- [Limits](#limits)
- [Building and running](#building-and-running)
- [Repository layout](#repository-layout)

## Architecture

### From a SQL engine to jitSQL

![jitSQL integration architecture](docs/integration-architecture.svg)

Every integration goes through Calcite's relational algebra and one translator, `jitsql-calcite`, so a
plan shape jitSQL learns to run is learnt by every integration at once:

1. **The host plans the query.** Spark's optimizer, Flink's planner, Calcite or Kylin's model checks
   produce a logical plan. `jitsql-spark` converts Spark's Catalyst plan into Calcite's algebra; Flink's
   planner already uses Calcite; `jitsql-kylin` rewrites the query onto one of the model's cuboid layouts.
2. **Normalize.** Sub-queries are decorrelated, the markers that decorrelated `EXISTS`, `NOT EXISTS` and
   `IN` leave become semi and anti joins, terms shared by every branch of an `OR` are pulled out so they can
   become join keys, and joins are ordered by row counts.
3. **Translate.** `PlanTranslator` turns the Calcite plan into a `PlanNode` tree: tables read twice, and
   columns whose name another table also has, are aliased, and each inner join builds on its smaller side, or on the other side once a run has shown that
   the build's keys repeat.
4. **Run or refuse.** `Engine.prepare` either compiles the plan or refuses it with an exception; `execute`
   may also fail when the data breaks an assumption. Calcite, Flink and Spark then run that part
   themselves, so every query gets an answer; the Kylin module throws, where Kylin would push the query
   down to its own engine. jitSQL's results come back to the host as rows.

Being plain Java, jitSQL runs in the host engine's JVM, with no native bridge and no copy of the plan
across a process boundary.

### Inside the engine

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
| `jitsql-parquet` | Parquet footers, statistics and dictionaries; a page decoder that checks and narrows each value to its column's width; the `Table` interface the engine reads, and `TableSource` with `MemorySource` for tables that are not Parquet |
| `jitsql-runtime` | The `PlanNode` API, the NULL rewrites, the planner, the GPU and CPU executors, and the host operators over results |
| `jitsql-bench` | The TPC-H and TPC-DS schemas, all 22 and all 99 queries as plans, and a runner that times them and checks every answer |
| `jitsql-calcite` | SQL through Apache Calcite: plan normalization, the translator from Calcite's algebra to `PlanNode`s, and Calcite running what jitSQL refuses |
| `jitsql-flink` | Apache Flink batch Table API: the largest parts of a query that jitSQL runs, the rest on Flink |
| `jitsql-spark` | Apache Spark SQL: a planner strategy that runs subtrees of a query on jitSQL |
| `jitsql-kylin` | Apache Kylin models: aggregate SQL answered from the cuboid layouts' Parquet files |
| `jitsql-arrow` | Tables read from Apache Arrow batches (`ArrowSource`), and results as Arrow vectors |

## Getting started

Requirements:

- JDK 22 or later.
- `tornado-api` 8.2.0 or later on the class path. The CPU modes need nothing more. The build takes TornadoVM from
  Maven Central, which publishes it per JDK line: `8.2.0-jdk22plus` by default, or another with
  `-Dtornadovm.version=8.3.0-jdk22plus` (or a `-jdk21` build).
- For the GPU modes, a TornadoVM 8.2.0 SDK.
- For device mode, TornadoVM's CUDA backend with `tornado-cudf` and libcudf.

Run the JVM with `--add-modules jdk.incubator.vector`.

The data directory holds one folder of Parquet files per table: `<data>/<table>/*.parquet`. Tables are
declared in a `Catalog` with their columns as `INTEGER`, `DATE`, `DECIMAL(s)` or `STRING`.

### From SQL

The shortest way in is SQL through Calcite (`jitsql-calcite`):

```java
try (Engine engine = new Engine(catalog, Path.of("/data/tpch-sf10"), Options.defaults());
     JitsqlCalcite sql = new JitsqlCalcite(engine, Path.of("/data/tpch-sf10"), Engine.Mode.CPU_RESIDENT)) {
    Result r = sql.query("""
            SELECT l_returnflag, l_linestatus, sum(l_quantity) AS qty
            FROM lineitem WHERE l_shipdate <= DATE '1998-09-02'
            GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus""");
}
```

Spark, Flink and Kylin users start from [Integrations](#integrations).

### From a plan

A host engine with its own planner, or an application that knows its queries, builds the plan directly:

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

## Integrations

| Module | Host | What it does |
|---|---|---|
| `jitsql-calcite` | Apache Calcite 1.36 | Plans SQL with Calcite and runs every largest subtree jitSQL can run on jitSQL; Calcite runs the rest. Also the translator the other three use. |
| `jitsql-flink` | Apache Flink 2.3 (batch Table API) | Runs a query on jitSQL when jitSQL runs its whole plan; otherwise runs the largest parts it can and puts their results into Flink's plan as values. |
| `jitsql-spark` | Apache Spark 4.2 (Spark SQL) | A planner strategy: every largest subtree of a query's plan that aggregates or ends in a limit, and that jitSQL runs, becomes one jitSQL node; Spark plans the rest. |
| `jitsql-kylin` | Apache Kylin 5 cubes | Answers aggregate SQL over a Kylin model from the model's Parquet cuboid layouts, as Kylin answers it from its index. |

None of them needs a modified host: they build against the released Apache artifacts. Calcite is pinned to
1.36 because Flink 2.3 bundles that release.

TPC-H at SF1 on an Apple M-series laptop, from SQL text, `CPU_RESIDENT`, every answer checked against
DuckDB's:

| Integration | Answers match | Run whole on jitSQL | Run partly on jitSQL | Run by the host |
|---|---|---|---|---|
| Calcite | 22 of 22 | 14 (Q1, Q3–Q9, Q11, Q12, Q14, Q15, Q17, Q19) | 3 (Q16, Q20, Q22) | 5 |
| Flink | 20 of 22 | 12 (Q1, Q3–Q9, Q12, Q14, Q17, Q19) | — | 8 |
| Spark | 22 of 22 | 11 (Q1, Q3–Q9, Q12, Q14, Q19) | 6 (Q11, Q15, Q17, Q18, Q20, Q22) | 5 |

Flink's own parser and validator reject the text of Q11 (`value` is reserved in its dialect) and Q15 (it
reads a view), before jitSQL sees them. In Spark, Q15's sort is refused when it runs, and Spark runs that part;
the rest of Q15 runs on jitSQL. The Kylin module answers TPC-H Q1 and three other aggregate queries from cuboid layouts built from
TPC-H, with the same answers as DuckDB on the source tables.

### Calcite

```java
try (Engine engine = new Engine(catalog, data, Options.defaults());
     JitsqlCalcite sql = new JitsqlCalcite(engine, data, Engine.Mode.CPU_RESIDENT)) {
    Result r = sql.query("SELECT l_returnflag, sum(l_quantity) FROM lineitem GROUP BY l_returnflag");
    JitsqlCalcite.Report where = sql.report();   // the subtrees jitSQL ran, and why it refused the rest
}
```

Calcite parses and validates the query. `JitsqlCalcite.normalize` then makes the plan one jitSQL can
translate:

- sub-queries are removed by Calcite's rules and decorrelated, without value generators;
- the outer join with a set of distinct keys and a `TRUE` marker that a decorrelated `EXISTS`, `NOT EXISTS`
  or `IN` leaves becomes a semi or an anti join;
- conditions shared by every branch of an `OR` are pulled out, so a shared equality becomes a join key;
- filters move into joins, and each `FROM` list's joins are ordered by row counts.

`PlanTranslator` turns the plan into a `PlanNode` tree. A table read twice is aliased, and so is a
column whose name another table also has, so `a.x` and `b.x` stay apart. An `INNER` join
builds on the smaller side, and a build key that turns out to repeat at run time makes the next run
build on the other side. Every largest subtree that translates and that jitSQL prepares runs on jitSQL;
its result becomes a table Calcite scans. Calcite runs the rest, reading the Parquet files row by row, so
a query jitSQL refuses still runs, slowly.

### Flink

```java
TableEnvironment env = TableEnvironment.create(EnvironmentSettings.inBatchMode());
JitsqlFlink jit = new JitsqlFlink(env, engine, data, Engine.Mode.CPU_RESIDENT);
jit.sqlQuery("SELECT ...").execute().print();
```

The engine's tables are declared in the table environment with the `jitsql` connector, which reads them
row by row for Flink's own operators. `sqlQuery` parses the query with Flink's planner and passes Flink's
Calcite plan through the same normalization and translator, with jitSQL's row counts in place of the
statistics Flink's tables lack. When jitSQL runs the whole plan, the result comes back as a table of
values. Otherwise jitSQL runs every largest subtree it can, each result goes into Flink's plan as a
`VALUES` node, and Flink plans and runs the rest; if Flink does not plan the changed tree, it runs the query
itself. On TPC-H no subtree of the 10 queries jitSQL does not run whole is one it runs: Flink's
decorrelation leaves joins that do not end in an aggregate. Flink 2.3 bundles Calcite 1.36, which is why `jitsql-calcite` is
built against that release.

### Spark

```java
JitsqlSpark.install(spark, engine, data, Engine.Mode.CPU_RESIDENT);
spark.sql("SELECT ...").show();
```

`install` declares each table as a temporary view of its Parquet files, with decimal columns at the
scale jitSQL keeps, and adds a planner strategy (`JitsqlExtensions` adds it through
`spark.sql.extensions`). The strategy converts a subtree of Spark's optimized logical plan to Calcite's
algebra, normalizes and translates it, and plans it as a `JitsqlExec` leaf when jitSQL prepares it. Only
subtrees that aggregate or end in a limit are tried, so a result handed back to Spark stays small. The
query runs when Spark executes the node; if jitSQL fails then, Spark runs the subtree itself and plans it
so from then on.

### Kylin

```java
KylinModel model = KylinModel.read(Path.of("model.json"), Path.of("index_plan.json"));
try (KylinCube cube = new KylinCube(model, sourceCatalog, segmentDir, Engine.Mode.CPU_RESIDENT)) {
    Result r = cube.query("SELECT l_returnflag, sum(l_quantity) FROM lineitem GROUP BY l_returnflag");
}
```

`KylinModel` reads a Kylin 5 model and index plan JSON: the fact table and its joins, the dimensions,
computed columns and measures by id, and the layouts. A segment directory holds one directory of Parquet
files per layout, with columns named by id, as Kylin stores them. `KylinCube` plans the query over the
model's source tables with Calcite and checks that its joins are the model's, that every column it groups
or filters by is a dimension, and that every aggregate is a measure: `COUNT(*)` becomes the sum of the
count measure, `SUM` the sum of a sum measure (of a column or of a computed column), `AVG` a sum over the
count, `MIN` and `MAX` of theirs. The query is rewritten to aggregate the smallest layout with all of them,
and jitSQL runs it on that layout's files. A query no layout answers throws
`UnsupportedOperationException`, where Kylin would push it down to its query engine.

### Arrow

Arrow record batches can be a table's input: `engine.register(new ArrowSource(def, batches))` reads each
batch as one split (see [Other table sources](#other-table-sources)). Results can be Arrow too:

```java
try (BufferAllocator a = new RootAllocator(); VectorSchemaRoot batch = ArrowResults.toArrow(query.execute(), a)) {
    ...
}
```

`jitsql-arrow` turns a `Result` into Arrow vectors, typed by their values: integers and counts `BIGINT`,
exact sums `DECIMAL(38, s)` at the column's largest scale, averages `FLOAT8`, dates `DATE` and strings
`UTF8`, with NULLs as Arrow nulls.

A group-by returns its result as columns rather than rows: one primitive array per output column
(`Result.values(c)`: integers, dates and exact decimals as `long[]`, averages as `double[]`, strings as
dictionary codes), and `Result.columnar()` says so. `rows()` builds row objects only when called, and a sort,
limit or column selection over the result reorders the arrays instead. `toArrow` copies such a result
straight from its arrays: at 1.5 million groups on a 12-core Mac it takes 10 ms, where building the rows and
converting them took about 30 ms and 45 to 60 ms.

### The plan contract

A host engine with its own planner can also build `PlanNode` trees directly:

1. **Schema.** Declare each table in a `Catalog`, with its columns as `INTEGER`, `DATE`, `DECIMAL(s)` or
   `STRING`. Point the `Engine` at a directory with one folder of Parquet files per table, or register a
   `TableSource` for a table held elsewhere. jitSQL reads the footers, statistics and dictionaries (or the
   source's ranges and values) at prepare, and sizes every column from them.
2. **Plan.** Scans with pushed-down filters become `scan(...).filter(...)`; hash joins `join`,
   `semiJoin`, `antiJoin`, `leftJoin` or `fullJoin`, with the smaller side as the build; aggregations
   `aggregate`; window functions `window`; `UNION ALL` `unionAll`; sorts with limits
   `orderBy(...).limit(...)`. `Tpch.java` and `Tpcds.java` show each on real queries.
3. **Refusal and fallback.** jitSQL runs a plan exactly or not at all. `prepare` throws an unchecked
   exception (`UnsupportedOperationException`, `IllegalArgumentException`, `IllegalStateException` or
   `ArithmeticException`) for a shape it cannot run or a sum that could overflow. `execute` throws when
   the data breaks an assumption, such as repeated keys in an inner join's build or a value outside its
   column's range. The calling engine runs that query, or that subtree, itself.
4. **Mode.** `RESIDENT` or `CPU_RESIDENT` for dashboards and repeated queries over the same tables;
   `DEVICE` or `STREAMED` for one-off scans of cold files on a GPU machine; `CPU` where there is no GPU.
5. **Result.** A list of column names and rows of `Object[]`: numbers as `Long`, `BigInteger` or
   `BigDecimal`, averages as `Double`, dates as `LocalDate`, strings as `String`, NULL as `null`.

### What integration still needs

- **More plan shapes from SQL.** The hand-written TPC-H plans run all 22 queries; from SQL, jitSQL runs
  the shapes the translator knows. The rest are refused and run by the host: a join whose result is not
  aggregated, a `GROUP BY` of a key and the string columns it determines (Q10, Q18), a left join whose
  build side is not an aggregate on its key (Q13), a group key computed as a string (Q22's
  `SUBSTRING(c_phone, 1, 2)`), and semi and anti joins with a non-equality condition (Q16, Q21).
  An `AVG` in a join's build that the join only compares (Q17, Q22) becomes a sum and a count, with the
  comparison multiplied out by the count, and a scalar sub-query's `SINGLE_VALUE` over one row is that
  row's value.
- **Table sources in the integrations.** The engine reads any `TableSource` (see
  [Other table sources](#other-table-sources)), but the Calcite, Flink, Spark and Kylin modules still
  point it at Parquet directories; passing the host's own batches through a source is not wired in yet.
- **Columnar results after host steps.** A group-by's result stays as columns through a sort, limit or
  column selection; any other step over it on the host (expressions, filters, joins of results, windows)
  works on rows, built on first use.
- **Statistics.** jitSQL sizes each column from the files' statistics, and a value outside that range
  fails the query rather than widen the column.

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

`INTERSECT` and `EXCEPT` are semi and anti joins of distinct results. `ROLLUP` is a union of aggregates,
one per prefix of its keys, each summing the level below it; `Tpcds.rollup` builds it.

Aggregates over a result do only their own function's work, and keep sums of integers in a `long` until one
would overflow.

### Aggregates (`Agg`)

| Function | Where |
|---|---|
| `sum`, `count`, `avg` | Everywhere: per thread for few groups, per key for wide keys (atomics on the GPU, per-worker sums on the CPU) |
| `min`, `max` | In a group-by beside sums and counts: integers, decimals, dates and strings, NULLs skipped. With few groups, in every mode, kept per thread and reduced by maximum. With many (per key or per hash slot), by a 32-bit atomic maximum when the value's range fits 31 bits, in the CPU modes and resident mode; a wider range only in the CPU modes, by a 64-bit compare-and-swap. `min` also as a join build over 32-bit values, in every mode (TPC-H Q2: a part's lowest supply cost) |
| `mixed` | As a join build: 1 where a key's values differ (Q21: orders with several suppliers) |
| `countDistinct` | Alone in its aggregate, up to 16M groups, through a hash set on the device (Q16) |
| `single` | A value every row of a group shares, checked (Q2's supplier at the lowest cost) |
| `stddev` | On the host, over a result (and `max`, `min` there too) |

Grouping by columns that are neither one key nor columns a join on it brings in uses a hash group-by on the
device: the group columns pack into one 64-bit key, and each group's count and sums add up atomically.

### Expressions (`Expr`)

- **Values:** `col`, `lit` (integer), `dec` (decimal), `date`, `str`.
- **Arithmetic:** `add`, `sub`, `mul`, `neg`, exact on integers, dates and decimals; a date plus or minus
  whole days is a date. `div` only on the host, in `project`.
- **Comparisons:** `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `between`, `in`.
- **Logic:** `and`, `or`, `not`, and `when(cond, then, otherwise)` for `CASE`.
- **Strings:** `like` with `%` and `_`. Equality and `IN` work on any string column, and `lt`, `le`, `gt`
  and `ge` compare a string column with a literal in string order (by Unicode code point, the order of the
  UTF-8 bytes): a column's dictionary codes are numbered in that order, so each test is one code bound.
- **NULL:** `isNull`, `isNotNull`, `coalesce`, and `nullValue()` for a NULL literal.
- **On the host only:** `substr`, `lower`, `upper`, `concat`, `abs`, `round`, `sqrt`.
- **Over the whole result, on the host:** `sumOver`, `maxOver`, for Q11's share of the total and Q15's top
  supplier.

### Types

`INTEGER` (32- or 64-bit in the file), `DATE`, `DECIMAL(scale)` and `STRING`.

A `DECIMAL` column may be a Parquet `DECIMAL` on `INT32`, `INT64`, `FIXED_LEN_BYTE_ARRAY` or `BINARY`, as
DuckDB, Spark, Hive and Iceberg write them, or a `DOUBLE`. A Parquet `DECIMAL` is read as its unscaled
integer, with no conversion and no rounding check, and its unscaled values must fit 64 bits. Its file
scale may differ from the declared one: a coarser file scale is multiplied up, and a finer one must leave
every value exact at the declared scale (TPC-H's `l_quantity` is `DECIMAL(15,2)` in DuckDB's files and
declared at scale 0). A `DOUBLE` is scaled and checked exact value by value.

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

## Reading Parquet

jitSQL reads Parquet with its own decoder (`jitsql-parquet`), or with libcudf on the GPU in `DEVICE` mode.
The decoder reads footers, statistics and dictionaries at prepare, then decodes each column chunk:
pages compressed with Snappy, ZSTD, GZIP or LZ4 (`LZ4_RAW`) or not at all, `PLAIN` and dictionary encodings,
Parquet `DECIMAL`s on every physical type, and optional columns with their definition levels. Each value is checked and narrowed to its column's width as it is decoded, so a value that does not
fit fails the query rather than be cut.

- **Dictionary pages are converted once.** For a column with no NULLs and every row wanted, each dictionary
  entry is checked, scaled and narrowed once per page, and the page's values are written straight into the
  column's memory, with no temporary array of decoded values.
- **No string per row for lookups.** Where a result reads strings from a scan by row (names, addresses),
  pages without a wanted row are skipped and rows not asked for get no `String`.
- **NULL-free pages stay cheap.** An optional column whose page has no NULLs does not expand its
  definition levels.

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

## Other table sources

A table need not be a Parquet directory. `Engine.register(TableSource)` reads a table from anything that can
hand over its rows a column at a time; the catalog still declares the table, and the source's columns must
match it.

```java
Catalog catalog = new Catalog().add(TableDef.table("sales")
        .col("id", SqlType.INTEGER).col("day", SqlType.DATE).col("amount", SqlType.decimal(2)).col("region", SqlType.STRING).build());
try (Engine engine = new Engine(catalog, null, Options.defaults())) {
    engine.register(new MemorySource(catalog.table("sales"), 1 << 20)
            .longs("id", ids, null)
            .longs("day", epochDays, null)
            .longs("amount", cents, amountIsNull)
            .strings("region", regions));
    Result r = engine.prepare(PlanNode.scan("sales").aggregate(List.of("region"), Agg.sum("total", col("amount"))), Engine.Mode.CPU_RESIDENT).execute();
}
```

- **`TableSource`** is the interface to implement. It splits its rows into consecutive splits, the unit
  the engine reads, skips and spreads over threads, and reads one column of one split at a time: integers
  as `long`, dates as days since 1970-01-01, decimals as unscaled `long`s at the declared scale, strings as
  `String`, with NULLs marked. A source that knows each split's smallest and largest value can report them
  (`range`); the engine then sizes columns without a first pass and skips splits a filter excludes.
- **`MemorySource`** (`jitsql-parquet`) reads Java arrays, one per column. `MemorySource.copyOf(table, rows)`
  copies any table into memory once.
- **`ArrowSource`** (`jitsql-arrow`) reads Arrow record batches, one split per batch: integer vectors,
  `DateDayVector`, `DecimalVector` and `VarCharVector`/`LargeVarCharVector`, with Arrow nulls as NULL.

Without ranges from the source, the engine reads each column once at prepare to find its range, its NULLs
and, for strings, its dictionary. A string column of a table of more than 65,536 rows with more than 65,536
distinct values counts as wide, as a Parquet column without a dictionary does: it is read through predicates
on it, not as dictionary codes. Every value is checked against its column's range as it is decoded, as for
Parquet. The CPU modes, and `RESIDENT` and `STREAMED`, which decode on the host the same way, read sources; `DEVICE` mode, which reads files with
libcudf, refuses them.

The engine's TPC-H and TPC-DS checks run the same way with every table copied into memory first
(`Bench --source memory`).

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

### On an Apple GPU

TPC-H at SF1 on a Mac's GPU through TornadoVM 8.2's Metal backend, medians of 9 runs after 2 warm-ups, in
milliseconds. Every answer matches DuckDB's.

| Query | `RESIDENT` | `STREAMED` | Query | `RESIDENT` | `STREAMED` |
|---|---|---|---|---|---|
| Q1 | 3.4 | 16.4 | Q12 | 2.7 | 11.9 |
| Q2 | 10.9 | 18.6 | Q13 | 5.2 | 38.8 |
| Q3 | 3.1 | 17.0 | Q14 | 1.8 | 14.9 |
| Q4 | 2.3 | 10.1 | Q15 | 30.5 | 17.7 |
| Q5 | 3.9 | 17.3 | Q16 | 8.9 | 15.1 |
| Q6 | 1.3 | 10.7 | Q17 | 3.0 | 19.1 |
| Q7 | 8.4 | 26.6 | Q18 | 8.3 | 16.8 |
| Q8 | 4.2 | 23.9 | Q19 | 2.3 | 16.2 |
| Q9 | 5.4 | 43.6 | Q20 | 15.2 | 35.1 |
| Q10 | 2.6 | 16.1 | Q21 | 9.6 | 24.8 |
| Q11 | 8.4 | 13.3 | Q22 | 2.8 | 12.5 |

All 22 take 144 ms resident and 437 ms streamed. Q1, Q16, Q18 and Q20 varied by 20% to 75% between runs.
Preparing a query takes 0.6 to 1.0 s. `DEVICE` mode needs NVIDIA's libcudf and does not run on Metal.

The kernels are the same as on NVIDIA except for the size of the aggregate kernels' work-groups. A partial
aggregate keeps every group's sums for every thread of a work-group in local memory: Q1's 36 sums at 128
threads need 36 KB, and Metal allows 32 KB. Each aggregate kernel takes the largest work-group from 128
down to 32 threads whose sums fit the device's local memory, and keeps them in global memory if none does.
Devices with 48 KB or more, such as NVIDIA's, keep 128 threads.

### On an AMD GPU

TPC-H at SF10 on an AMD Radeon AI PRO R9700 through TornadoVM 8.3.1's HIP backend, `RESIDENT` mode, medians
of 9 warm runs in milliseconds. "GPU" is the part spent on the device; the rest is host work after the
aggregate. Every answer matches DuckDB's.

| Query | Total | GPU | Query | Total | GPU |
|---|---|---|---|---|---|
| Q1 | 3.6 | 3.4 | Q12 | 1.7 | 1.7 |
| Q2 | 15.2 | 6.6 | Q13 | 4.5 | 3.9 |
| Q3 | 7.0 | 4.6 | Q14 | 1.0 | 1.0 |
| Q4 | 1.8 | 1.8 | Q15 | 10.4 | 2.4 |
| Q5 | 2.4 | 2.4 | Q16 | 9.0 | 3.6 |
| Q6 | 0.9 | 0.9 | Q17 | 2.6 | 2.6 |
| Q7 | 8.8 | 8.3 | Q18 | 16.2 | 9.1 |
| Q8 | 2.6 | 2.6 | Q19 | 1.1 | 1.1 |
| Q9 | 21.1 | 20.8 | Q20 | 18.5 | 9.4 |
| Q10 | 5.3 | 3.6 | Q21 | 18.0 | 11.4 |
| Q11 | 22.8 | 2.2 | Q22 | 1.0 | 1.0 |

The totals of Q11 and Q15 varied by up to a factor of two between sets of runs; their GPU times did not.
Resident mode replays its plans as HIP graphs, as it does with CUDA graphs on NVIDIA. `DEVICE` mode needs
NVIDIA's libcudf and does not run on AMD.

The raw tables for both scale factors are in `spike/results/all22-summary.md` (baselines) and come from the
runners in `scripts/` and `spike/scripts/`.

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
  - Inner joins need a unique build side. The first run of a prepared query counts the build's rows and
    keys, and fails if a key repeats; later runs skip the count, and fail with the same error if the first
    run found a repeat. In the modes that read the files on every run, a file changed between runs is not
    checked again.
  - Key-indexed builds allocate the key's whole range.
  - A multi-key build must be a scan with filters.
  - Left joins work only with an aggregate as the build.
  - String keys must be the same column on both sides, so that their dictionary codes compare.
- **Strings:**
  - Strings are dictionary codes, so every distinct value is read at prepare. Codes are in string order,
    so a string column can be ordered against a literal. A test between two different string columns
    (`a.x < b.y`, or `a.x = b.y` outside a join key) is refused.
  - Device mode matches at most 256 distinct values per column.
  - Wide strings (names, comments: string columns without a dictionary in tables of more than 65,536 rows)
    can be tested, or joined after the aggregate. They can be grouped by or carried through a join only in
    tables of at most 262,144 rows, where every value is read into a dictionary at prepare.
  - `SUBSTRING` runs on the host. In a filter on a scan, a test of `SUBSTRING` of one string column (`=`,
    `IN`, `LIKE`) is computed while decoding, once per distinct value; as a group key it is refused.
- **Values and expressions:**
  - NULLs are read in the CPU and GPU modes, but not yet in device mode, which refuses such columns.
  - Device mode reads decimals stored as `DOUBLE` only; it refuses a Parquet `DECIMAL` column, and any table
    registered as a `TableSource`.
  - `COUNT(DISTINCT)` and `SINGLE` over a value that may be NULL are refused; `MIN` over one works in a
    group-by and as a join build. A sum or average over such a value moves the aggregate's `HAVING`, sort and limit to the
    host.
  - No division on the device.
  - `MIN` and `MAX` over many groups (keyed or hashed) run on the GPU in resident mode only, and only for
    values whose range fits 31 bits (TornadoVM's atomic maximum is 32-bit); other such plans run in the CPU
    modes. With few groups they run in every mode. A `HAVING`, or an `ORDER BY ... LIMIT` on one of them, with many
    groups on one integer key uses the hash group-by.
  - No `MAX` as a build; `MIN` and `MIXED` as join builds over 32-bit values only.
- **Collecting every group** (no limit) keeps at most 2M groups, and fails rather than drop any.
- **Hash group-by:** its group columns must pack into 62 bits, and it holds at most 2^24 (16.7M) groups.
  With more, it fails within seconds with "has more groups than its hash table of ... slots holds", rather
  than dropping any: a row that walks more than 1,024 slots marks the table full. It is checked in the CPU
  modes; its GPU run is not yet verified.
- **Repeated subplans:** a result used more than once (equal plan parts, such as a rollup's levels or a
  self-join of a result) is computed once per run. Parts inside one device pipeline are not shared. A few
  TPC-DS queries stay slow, mostly in host work over large results: on a 12-core Mac at SF10 with data
  resident q78 takes 9.5 s, q67 9.4 s, q75 8.8 s and q51 6.1 s; DuckDB takes 11.5 s for all of TPC-DS at
  SF10 on 128 cores.
- **Checked scale:** TPC-DS answers are checked at SF1 in the CPU modes and at SF10 with the data resident
  on the CPU; the GPU modes are not checked yet.
- **NULL integers** need Parquet statistics, and a range that leaves room for NULL: a largest value below
  2^31 - 1, or a smallest value above -2^31. Integers decode through 32 bits, and a NULL of 2^31 passes
  through them as -2^31.
- **Joins of results** on the host keep the probe side's column where both sides have a column of the same
  name; give non-key columns distinct names.
- **Platforms:**
  - The GPU modes are measured on NVIDIA GPUs through TornadoVM's CUDA (PTX) backend at SF10 and SF100,
    on Apple GPUs through its Metal backend for TPC-H at SF1 only, and on an AMD GPU through its HIP backend
    for TPC-H at SF10 only, with `STREAMED` mode checked on Q17 and Q20. The OpenCL backend is not tested.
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

The integrations run SQL files and write each answer as CSV, from their test classes:
`ai.beestream.jitsql.calcite.SqlBench`, `ai.beestream.jitsql.flink.FlinkBench` and
`ai.beestream.jitsql.spark.SparkBench` take `--suite tpch --data DIR --sql DIR --out DIR --mode cpu_resident
q1 q2 ...`; `ai.beestream.jitsql.kylin.KylinBench` takes `--model JSON --index JSON --segment DIR --sql DIR
--out DIR`. Put the module's `target/classes`, `target/test-classes` and `target/lib/*` on the class path.
Flink and Spark also need `java.base` opened to them (`--add-opens java.base/java.lang=ALL-UNNAMED` and the
other packages they name).

On a Mac, the GPU modes run under TornadoVM's Metal SDK, and on an AMD GPU under its HIP SDK. Resident mode
replays its plans as execution graphs on CUDA and HIP devices and runs without them elsewhere, so no flag is
needed:

```bash
java @$TORNADOVM_HOME/tornado-argfile -Xmx16g -Dtornado.device.memory=8GB --add-modules jdk.incubator.vector \
    -cp "jitsql-bench/target/jitsql-bench-0.1.0-SNAPSHOT.jar:jitsql-bench/target/lib/*" ai.beestream.jitsql.bench.Bench \
    --query 1 --sf 1 --data /data/tpch/sf1 --answers /data/answers/sf1 --mode resident
```

On a CUDA machine, `scripts/jitsql.sh` runs the bench under a TornadoVM SDK, and `scripts/core-check.sh`
runs every query in every mode against DuckDB's answers. Both scripts describe their environment
variables at the top. `--mode` takes `resident`, `streamed`, `device`, `cpu` or `cpu_resident`.

## Repository layout

- `jitsql-*`: the engine library and its integrations (see [Modules](#modules)).
- `docs/`: figures for this README.
- `scripts/`: run and check scripts for the library.
- `index.html`, `jitsql.pdf`: the original architecture write-up.
- `plan/`, `jitsql-plan.pdf`: the implementation plan.
- `spike/`: the measurement harness that preceded the library.
  - `results/all22-summary.md`: DuckDB, Spark and earlier baselines on all 22 TPC-H queries at SF10 and
    SF100.
  - `harness/src/vxspike/`: hand-written TPC-H Q1, Q3, Q6 and Q12 on TornadoVM 8.2.0.
  - `scripts/`: build, run and campaign scripts, including the baselines (`all22.sh` runs them on all 22
    queries).
  - `results/`: logs, trace summaries, raw JSON lines and reference answers.
  - `REPORT-week1.md` … `REPORT-week4.md`, `report-week4.html`: the measurement reports.

```bash
bash spike/scripts/harness.sh build
bash spike/scripts/harness.sh run 10 6                  # SF10 Q6, host Parquet decode
bash spike/scripts/harness.sh run 10 6 --decode cudf    # Parquet decoded on the GPU (needs libcudf 26.08)
```

## License

Copyright (c) 2026 Beestream Ltd. Licensed under the [Apache License, Version 2.0](LICENSE).
