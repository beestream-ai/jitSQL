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
# Q1 kernel fix and shared tables: Q1 batched + resident, shared mode (all four), separate resident runs, with peak GPU memory.
. "$(dirname "$0")/env.sh"; cd "$VX"
export DEVMEM=56GB HEAP=24g
peak() {  # peak <label> <cmd...>: runs the command while sampling GPU memory every 100 ms
  local label=$1; shift; local f=$(mktemp)
  ( while :; do nvidia-smi --query-gpu=memory.used --format=csv,noheader,nounits >> "$f"; sleep 0.1; done ) & local s=$!
  "$@"; kill $s 2>/dev/null; wait $s 2>/dev/null
  echo "PEAK $label $(sort -n "$f" | tail -1) MiB"; rm -f "$f"
}
for sf in 10 100; do
  bash scripts/machine_idle.sh gpu
  for q in 1; do
    bash scripts/harness.sh run $sf 1 --runs 9 2>&1 | grep -E "engine|Exception"
    bash scripts/harness.sh run $sf 1 --runs 3 --profile 2>&1 | grep -E "engine|Exception"
  done
  for q in 1 3 6 12; do
    bash scripts/machine_idle.sh gpu
    peak "sf$sf resident q$q" bash scripts/harness.sh run $sf $q --mode resident --runs 9 2>&1 | grep -E "engine|Exception|PEAK"
  done
  bash scripts/harness.sh run $sf 1 --mode resident --cuda-graph false --profile --runs 3 2>&1 | grep -E "engine|Exception"
  bash scripts/machine_idle.sh gpu
  peak "sf$sf shared q1,3,6,12" bash scripts/harness.sh run $sf 1 --mode shared --queries 1,3,6,12 --runs 9 2>&1 | grep -E "engine|Exception|shared tables|PEAK"
  bash scripts/harness.sh run $sf 1 --mode shared --queries 1,3,6,12 --cuda-graph false --profile --runs 3 2>&1 | grep -E "engine|Exception|shared tables"
done
echo CAMPAIGN-DONE
