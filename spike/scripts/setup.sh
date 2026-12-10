#!/bin/bash
# DuckDB (data generation, answer checking, CPU baseline) in a private venv.
set -euo pipefail; . "$(dirname "$0")/env.sh"
[ -x "$VX_PY" ] || uv venv -p 3.12 "$VX/venv"
uv pip install -p "$VX_PY" duckdb pyarrow
"$VX_PY" -c 'import duckdb,pyarrow;print("duckdb",duckdb.__version__,"pyarrow",pyarrow.__version__)'
