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
# Velox CPU, Velox cuDF and Spark CPU (with jitSparkSql) on all 22 TPC-H queries, one query per process so a failure
# costs only that query. Holds the machine lock throughout.
#   all22.sh [sf...]    env: ENGINES (default "velox cudf spark"), QUERIES (default 1-22)
# Results in $VX/results/all22 (velox.jsonl, logs/), summarized with summarize.py.
set -uo pipefail; . "$(dirname "$0")/env.sh"; D=$(dirname "$0")
export VX_RES=$VX/results/all22 VX_LOG=$VX/results/all22/logs
mkdir -p "$VX_LOG"; [ -e "$VX_RES/answers" ] || ln -s "$VX/results/answers" "$VX_RES/answers"
cp "$VX/results/duckdb.jsonl" "$VX_RES/duckdb.jsonl"
QS=${QUERIES:-$(seq -s ' ' 1 22)}
exec 9>"$GPU_LOCK"; flock 9
for SF in ${*:-10 100}; do
  for e in ${ENGINES:-velox cudf spark}; do
    for q in $QS; do
      echo "== $e sf$SF q$q $(date +%T)"
      case $e in
        velox) "$D/machine_idle.sh" cpu >/dev/null
               VX_QUERIES=$q DRIVERS_LIST=64 LOGTAG=-q$q "$D/run_velox.sh" "$SF" ;;
        cudf)  "$D/machine_idle.sh" gpu >/dev/null
               VX_QUERIES=$q DRIVERS_LIST=8 LOGTAG=-q$q ENGINE=velox-cudf "$D/run_velox.sh" "$SF" _build/release-cudf ;;
        spark) "$D/machine_idle.sh" gpu >/dev/null
               VX_QUERIES=$q "$D/run_jitsparksql.sh" "$SF"
               mv "$VX_LOG/jitsparksql-sf$SF.log" "$VX_LOG/jitsparksql-sf$SF-q$q.log"
               cat "$VX_LOG/jitsparksql-sf$SF.summary" >> "$VX_LOG/jitsparksql-sf$SF.all" 2>/dev/null ;;
      esac
    done
  done
  [ -f "$VX_LOG/jitsparksql-sf$SF.all" ] && cp "$VX_LOG/jitsparksql-sf$SF.all" "$VX_LOG/jitsparksql-sf$SF.summary"
done
echo "== done $(date +%T)"
