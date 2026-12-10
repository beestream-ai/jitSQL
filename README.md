# Velox-class engine on TornadoVM

A columnar SQL engine whose operators are Java kernels compiled for the GPU by TornadoVM, measured on
TPC-H Q1, Q3, Q6 and Q12 against DuckDB, Velox CPU and Velox with cuDF.

- `index.html`, `velox-on-tornadovm.pdf`: architecture.
- `plan/`, `velox-on-tornadovm-plan.pdf`: implementation plan.
- `spike/`: the measurement spike.
  - `harness/src/vxspike/`: the engine harness (Java, TornadoVM 8.2.0).
  - `scripts/`: build, run and campaign scripts.
  - `results/`: logs, trace summaries, raw JSON lines and reference answers.
  - `REPORT-week1.md` … `REPORT-week4.md`: findings per week; `report-week4.html` is the week-4 report
    as a page.

Build and run on a CUDA machine with TornadoVM 8.2.0:

```bash
bash spike/scripts/harness.sh build
bash spike/scripts/harness.sh run 10 6                  # SF10 Q6, CPU Parquet decode
bash spike/scripts/harness.sh run 10 6 --decode cudf    # Parquet decoded on the GPU (needs libcudf 26.08)
```
