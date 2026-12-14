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
# Gate campaign on one machine: every engine, every query, in rounds so drift hits all engines alike.
#   w4.sh <sf...>        env: ROUNDS (3), RUNS per engine per round (3), ENGINES ("duckdb velox cudf ours")
# Our engine per round: resident (all four queries sharing the device tables), batched end to end (Q1, Q6),
# pipelined end to end (Q3, Q12). Round 1 adds the profiled resident run for the time breakdown.
set -uo pipefail; . "$(dirname "$0")/env.sh"; D=$(dirname "$0"); cd "$VX"
ROUNDS=${ROUNDS:-3}; RUNS=${RUNS:-3}; ENGINES=${ENGINES:-duckdb velox cudf ours}
for SF in "$@"; do
  if [ "$SF" -ge 100 ]; then export DEVMEM=${DEVMEM_BIG:-56GB} HEAP=24g; else export DEVMEM=${DEVMEM_SMALL:-12GB} HEAP=16g; fi
  for r in $(seq 1 "$ROUNDS"); do
    echo "== sf$SF round $r $(date +%T)"
    for e in $ENGINES; do
      case $e in
        duckdb) "$D/machine_idle.sh" cpu; "$VX_PY" "$D/run_duckdb.py" --sf "$SF" --data "$VX_DATA/sf$SF" --res "$VX_RES" --queries "$VX_QUERIES" --runs "$RUNS" | tail -4 ;;
        velox)  "$D/machine_idle.sh" cpu; SKIP_RESULTS=1 MIN_ITERS=$RUNS DRIVERS_LIST=${CPU_DRIVERS:-64 128} "$D/run_velox.sh" "$SF" ;;
        cudf)   "$D/machine_idle.sh" gpu; SKIP_RESULTS=1 MIN_ITERS=$RUNS DRIVERS_LIST=8 ENGINE=velox-cudf "$D/run_velox.sh" "$SF" _build/release-cudf ;;
        ours)
          "$D/machine_idle.sh" gpu
          if [ -z "${NO_RESIDENT:-}" ]; then
            bash "$D/harness.sh" run "$SF" 1 --mode shared --queries 1,3,6,12 --runs "$RUNS" 2>&1 | grep -E "engine|Exception|shared tables"
            [ "$r" = 1 ] && bash "$D/harness.sh" run "$SF" 1 --mode shared --queries 1,3,6,12 --cuda-graph false --profile --runs "$RUNS" 2>&1 | grep -E "engine|Exception"
          fi
          for q in 1 6; do bash "$D/harness.sh" run "$SF" $q --runs "$RUNS" 2>&1 | grep -E "engine|Exception"; done
          [ "$r" = 1 ] && for q in 1 6; do bash "$D/harness.sh" run "$SF" $q --runs "$RUNS" --profile 2>&1 | grep -E "engine|Exception"; done
          for q in 3 12; do bash "$D/harness.sh" run "$SF" $q --mode pipelined --warmup 3 --runs "$RUNS" 2>&1 | grep -E "engine|Exception"; done ;;
      esac
    done
  done
done
echo CAMPAIGN-DONE
