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
| `jitexec-runtime` | The `PlanNode` API, the planner, and resident and streamed executors |
| `jitexec-bench` | TPC-H schema and queries as plans; a runner that checks every answer |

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

Supported so far: plans of the shape `[Sort] Aggregate [Filter...] Scan` (TPC-H Q1 and Q6); `SUM`, `COUNT`,
`AVG`; grouping by string columns or small integer ranges.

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
