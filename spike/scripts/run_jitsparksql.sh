#!/bin/bash
# jitSparkSql (Spark + TornadoVM) on the same Parquet files, for context only.
#   run_jitsparksql.sh <sf>    env: JITSPARKSQL_HOME (default ~/jitSparkSql)
# Uses jitSparkSql's own runner, which times Spark CPU and jitSparkSql and diffs their results.
set -uo pipefail; . "$(dirname "$0")/env.sh"
SF=$1; JITSPARKSQL_HOME=${JITSPARKSQL_HOME:-$HOME/jitSparkSql}
QS=$(for q in $VX_QUERIES; do printf 'q%s,' "$q"; done); QS=${QS%,}
source "${JITSPARKSQL_ENV:-$HOME/jitSparkSql-run/env.sh}"
cd "$JITSPARKSQL_HOME"
git rev-parse --short HEAD > "$VX_LOG/jitsparksql.sha"
scripts/run-bench.sh tpch run "$VX_DATA/sf$SF" "$VX_RUNS" "$QS" > "$VX_LOG/jitsparksql-sf$SF.log" 2>&1 || echo "jitSparkSql runner exited $? (non-zero also when results differ)"
grep -E '^q[0-9]+: cpu|^\| q' "$VX_LOG/jitsparksql-sf$SF.log" > "$VX_LOG/jitsparksql-sf$SF.summary" || true
