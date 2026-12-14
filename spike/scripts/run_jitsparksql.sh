#!/bin/bash
# Copyright (c) 2026 Beestream Ltd.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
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
