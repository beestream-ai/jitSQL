#!/bin/bash
# jitsql (Spark + TornadoVM) on the same Parquet files, for context only.
#   run_jitsql.sh <sf>    env: JITSQL_HOME (default ~/jitsql)
# Uses jitsql's own runner, which times Spark CPU and jitsql and diffs their results.
set -uo pipefail; . "$(dirname "$0")/env.sh"
SF=$1; JITSQL_HOME=${JITSQL_HOME:-$HOME/jitsql}
QS=$(for q in $VX_QUERIES; do printf 'q%s,' "$q"; done); QS=${QS%,}
source "${JITSQL_ENV:-$HOME/jitsql-run/env.sh}"
cd "$JITSQL_HOME"
git rev-parse --short HEAD > "$VX_LOG/jitsql.sha"
scripts/run-bench.sh tpch run "$VX_DATA/sf$SF" "$VX_RUNS" "$QS" > "$VX_LOG/jitsql-sf$SF.log" 2>&1 || echo "jitsql runner exited $? (non-zero also when results differ)"
grep -E '^q[0-9]+: cpu|^\| q' "$VX_LOG/jitsql-sf$SF.log" > "$VX_LOG/jitsql-sf$SF.summary" || true
