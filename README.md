# Velox-class engine on TornadoVM

A columnar SQL engine whose operators are Java kernels compiled for the GPU by TornadoVM, measured on
TPC-H Q1, Q3, Q6 and Q12 against DuckDB, Velox CPU and Velox with cuDF.

- `index.html`, `velox-on-tornadovm.pdf`: architecture.
- `plan/`, `velox-on-tornadovm-plan.pdf`: implementation plan.
- `jitexec-*`: the engine library (below).
- `spike/`: the measurement spike.
  - `harness/src/vxspike/`: the engine harness (Java, TornadoVM 8.2.0).
  - `scripts/`: build, run and campaign scripts.
  - `results/`: logs, trace summaries, raw JSON lines and reference answers.
  - `REPORT-week1.md` … `REPORT-week4.md`: findings per week; `report-week4.html` is the week-4 report
    as a page.

## Library

Java 22, TornadoVM 8.2.0, no Spark.

| Module | Contents |
|---|---|
| `jitexec-columnar` | Logical types, table definitions, dictionaries, device column batches |
| `jitexec-kernels` | Fixed kernels: chunked slot reduction, device residency |
| `jitexec-expr` | Expression IR with exact decimal typing and range checks; generates fused filter + group + sum kernels and compiles them at run time |
| `jitexec-parquet` | Parquet footers, statistics and dictionaries; a page decoder that narrows each value to its column's device width |
| `jitexec-runtime` | The `PlanNode` API, the planner, and the GPU and CPU executors |
| `jitexec-bench` | TPC-H schema and queries as plans; a runner that checks every answer |

Kernels are generated per plan, compiled with the JDK's compiler and then by TornadoVM. Their bytecode is
kept in `~/.cache/jitexec/kernels` (the `jitexec.kernelCache` property moves it, `off` turns it off), so a
later JVM preparing the same plan skips javac. TornadoVM's own compile for the device is not cached.

Every value travels as an exact integer: decimals unscaled, dates as days, strings as dictionary codes.
Each column gets the narrowest width its statistics allow, and the decoder rejects any value outside that
range or not exact at its scale. Expressions that could overflow 64 bits are refused when the plan is built.

```java
PlanNode q6 = PlanNode.scan("lineitem")
        .filter(and(ge(col("l_shipdate"), date("1994-01-01")), lt(col("l_shipdate"), date("1995-01-01")),
                between(col("l_discount"), dec("0.05"), dec("0.07")), lt(col("l_quantity"), lit(24))))
        .aggregate(List.of(), Agg.sum("revenue", mul(col("l_extendedprice"), col("l_discount"))));
try (Engine engine = new Engine(Tpch.catalog(), Path.of("/data/tpch-sf100"), Options.defaults())) {
    Result r = engine.prepare(q6, Engine.Mode.RESIDENT).execute();
}
```

All 22 TPC-H queries run as plans, each checked against DuckDB at SF10 and SF100. Supported:

- scans with filters, and inner equi-joins on one integer key whose build side is unique (a primary key).
  A build stores its rows in an array indexed by the key, the array-mode hash table of Velox; builds may
  themselves probe other builds. Filters may compare columns of different joined tables.
- semi and anti joins (`semiJoin`, `antiJoin`: `EXISTS` and `NOT EXISTS`) on one integer key. Their build
  stores only which keys exist, so its keys may repeat (Q4 keeps the orders that have a late line).
- inner joins on several integer keys (`join(build, probeKeys, buildKeys)`), such as lineitem with
  partsupp on part and supplier (Q9, Q20). The build side, a scan with filters, becomes a hash table of its
  row ids; probes compare the keys and read the payload from the build table's rows.
- a table may join itself (Q21 probes lineitem against aggregates of lineitem), and the same table may be
  joined twice under different column names: `derive("supp_nation", col("n_name"))` aliases a column
  (Q7, Q8).
- an aggregate as a build: `join(scan.aggregate(List.of(key), ...), probeKey, key)` joins per-key `SUM`
  and `COUNT` (Q17: a part's average quantity), `MIN` of a 32-bit column (Q2: a part's lowest supply cost)
  or `MIXED`, 1 where a key's values of a column differ (Q21: an order with more than one supplier).
  `crossJoin` joins an aggregate without groups to every row (Q22: the average balance), and `leftJoin`
  keeps the probe rows without a match, reading 0 for the build's columns (Q13: customers without orders).
- derived columns: `derive(name, year(date))` or `derive(name, digits(col, from, length))` (Q22's country
  code from a phone number) adds a column computed while decoding. A test of a wide
  string column (one stored without a dictionary, in a table of more than 65,536 rows, such as part names)
  is computed the same way, as a 0/1 column, so `p_name LIKE '%green%'` filters part without a dictionary.
- comparisons, `AND`, `OR`, `NOT`, `IN`, `LIKE` on string columns, `CASE`, and exact `+ - *` on
  integers, dates and decimals.
- `SUM`, `COUNT`, `AVG`, grouped by string columns or small integer ranges (summed per thread), or by one
  wide integer key plus columns a join on that key brings in (summed atomically per key, then
  `ORDER BY ... LIMIT` on the device), or by a multi-key join's keys and other columns of its build rows
  (summed per build row). A filter right after the aggregate is its `HAVING` condition, applied on the
  device; without `ORDER BY ... LIMIT` every group that passes is returned.
- `COUNT(DISTINCT column)` (`Agg.countDistinct`) grouped by up to 16M combinations of small columns, through
  a device hash set of (group, value) pairs (Q16), and `Agg.single`, a column's value that every row of a
  group shares, checked on the host (Q2: the supplier at a part's lowest cost).
- `ORDER BY`, `LIMIT`, and `select` to order the output columns.
- on the result, on the host: `project` (expressions over the output columns, division included),
  filters over sums or maxima of all result rows (`sumOver`, `maxOver`: Q11's share of the total, Q15's top
  supplier), a
  join after the aggregate, which looks up only the result's keys, and filters, aggregates (such as a
  distinct list of keys), sorts and limits of the result rows. Wide columns such as names, addresses
  and comments join a top-N this way (Q10) without ever reaching the GPU.

Each mode runs every plan:
- **resident** decodes and uploads the tables once; each run works on device-resident columns. An engine
  keeps one copy of each column on the device for all its resident queries: the eight TPC-H plans at
  SF100 hold 18.6 GB between them in one engine, against 55.3 GB in eight.
- **streamed** decodes on the host on every run: the build tables whole, the probe table in batches, one
  decoding while the GPU probes the other.
- **device** decodes on the GPU on every run: libcudf reads batches of files, and generated kernels narrow
  each column to its device width with the host decoder's checks (strings matched against the column's
  dictionary). Several plans read batches at once. It needs TornadoVM's CUDA backend with its cudf library
  (`tornado-cudf`, and libcudf on `LD_LIBRARY_PATH`).
- **cpu** runs the same plan on the host's cores, with no GPU: it decodes the files on every run, as
  DuckDB does, then runs the generated kernels as Java, each grid-stride loop rewritten into one
  contiguous range of rows per thread, with real atomics on the arrays' memory. Hash inserts stop as soon
  as every row has a slot. **cpu_resident** decodes once and keeps the columns in host memory. The
  decoder checks and narrows values with the Vector API, so the JVM needs `--add-modules
  jdk.incubator.vector` (`scripts/jitexec.sh` passes it). Like device mode, both lower every plan, joins
  or not, through the join planner.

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

```bash
mvn -q package
scripts/jitexec.sh run 10 6 --mode resident      # on the GPU machine, after copying jitexec-bench/target/lib
```

## Spike harness

Build and run on a CUDA machine with TornadoVM 8.2.0:

```bash
bash spike/scripts/harness.sh build
bash spike/scripts/harness.sh run 10 6                  # SF10 Q6, CPU Parquet decode
bash spike/scripts/harness.sh run 10 6 --decode cudf    # Parquet decoded on the GPU (needs libcudf 26.08)
```
