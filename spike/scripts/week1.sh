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
# Week 1 campaign, one experiment at a time, holding the machine lock:
#   data (if missing) -> DuckDB answers + baseline -> Velox CPU -> Velox cuDF (if built) -> jitSparkSql.
#   week1.sh <sf> [step...]    steps: gen duckdb velox cudf jitSparkSql (default: all)
set -uo pipefail; . "$(dirname "$0")/env.sh"; D=$(dirname "$0")
SF=$1; shift; STEPS=${*:-gen duckdb velox cudf jitSparkSql}
exec 9>"$GPU_LOCK"; flock 9
for s in $STEPS; do
  echo "== $s sf$SF $(date +%T)"
  case $s in
    gen)    [ -f "$VX_DATA/sf$SF/_SPEC" ] || "$VX_PY" "$D/gen_tpch.py" --sf "$SF" --out "$VX_DATA/sf$SF" ${GEN_FLAGS:-} ;;
    duckdb) "$D/machine_idle.sh" cpu; "$VX_PY" "$D/run_duckdb.py" --sf "$SF" --data "$VX_DATA/sf$SF" --res "$VX_RES" --queries "$VX_QUERIES" --runs "$VX_RUNS" ;;
    velox)  "$D/machine_idle.sh" cpu; "$D/run_velox.sh" "$SF" ;;
    cudf)   B=$(find "$VELOX_SRC/_build/release-cudf" -name velox_cudf_tpch_benchmark -type f -perm -u+x 2>/dev/null | head -1)
            if [ -n "$B" ]; then "$D/machine_idle.sh" gpu; ENGINE=velox-cudf EXTRA_FLAGS=${CUDF_FLAGS:-} "$D/run_velox.sh" "$SF" _build/release-cudf; else echo "no cuDF build, skipped"; fi ;;
    jitSparkSql) "$D/machine_idle.sh" gpu; "$D/run_jitsparksql.sh" "$SF" ;;
  esac
done
echo "== done $(date +%T)"; touch "$VX_LOG/week1-sf$SF.done"
