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
# Velox TPC-H baseline, run inside the image it was built in.
#   run_velox.sh <sf> [build-dir]   env: VX_QUERIES, DRIVERS_LIST (default "64 128"), MIN_ITERS (default 10), LOGTAG,
#                                        ENGINE (velox-cpu | velox-cudf), EXTRA_FLAGS, IMAGE, SKIP_RESULTS (skip the answer runs)
# Timing: Velox's benchmark mode, at least MIN_ITERS iterations per query inside one process (folly time/iter).
# Results: one --run_query_verbose --include_results run per query, kept for the answer check.
set -euo pipefail; . "$(dirname "$0")/env.sh"
SF=$1; BDIR=${2:-_build/release}
IMAGE=${IMAGE:-velox-dev:centos9-n1}; ENGINE=${ENGINE:-velox-cpu}; MIN_ITERS=${MIN_ITERS:-10}
BENCH=velox_tpch_benchmark; GPU=()
if [[ $ENGINE == *cudf* ]]; then BENCH=velox_cudf_tpch_benchmark; IMAGE=${CUDF_IMAGE:-velox-dev:cudf-n1}; GPU=(--gpus all); fi
SHA=$(git -C "$VELOX_SRC" rev-parse --short HEAD)
BIN=$(cd "$VELOX_SRC" && find "$BDIR" -name "$BENCH" -type f -perm -u+x | head -1)
[ -n "$BIN" ] || { echo "no $BENCH under $VELOX_SRC/$BDIR"; exit 1; }
RX="^q($(echo $VX_QUERIES | tr ' ' '|'))\$"
run() { docker run --rm "${GPU[@]}" --network none --user "$(id -u):$(id -g)" \
          -v "$VELOX_SRC:/velox:ro" -v "$VX_DATA:/data:ro" "$IMAGE" "/velox/$BIN" --data_path=/data/sf$SF "$@"; }
for d in ${DRIVERS_LIST:-64 128}; do
  LOG="$VX_LOG/$ENGINE-sf$SF-d$d${LOGTAG:-}-bench.log"
  run --num_drivers=$d --bm_regex="$RX" --bm_min_iters=$MIN_ITERS ${EXTRA_FLAGS:-} > "$LOG" 2>&1 || echo "$ENGINE d$d bench FAILED: $LOG"
  grep -E '^q[0-9]+ ' "$LOG" | while read -r q t _; do
    printf '{"engine":"%s","commit":"%s","host":"%s","sf":%s,"query":%s,"drivers":%s,"time_per_iter":"%s","min_iters":%s,"log":"%s","ts":"%s"}\n' \
      "$ENGINE" "$SHA" "$(hostname)" "$SF" "${q#q}" "$d" "$t" "$MIN_ITERS" "$LOG" "$(date +%FT%T)" >> "$VX_RES/velox.jsonl"
    echo "$ENGINE sf$SF d$d $q: $t"
  done
done
[ -n "${SKIP_RESULTS:-}" ] && exit 0
for q in $VX_QUERIES; do
  run --num_drivers=64 --run_query_verbose=$q --include_results ${EXTRA_FLAGS:-} > "$VX_LOG/$ENGINE-sf$SF-q$q-results.log" 2>&1 \
    || echo "$ENGINE q$q results run FAILED"
done
