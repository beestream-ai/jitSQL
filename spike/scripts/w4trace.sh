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
# One Nsight Systems trace per query and timing scope: resident (CUDA graph off, so kernels show) and end to end.
#   w4trace.sh <sf>      traces in $VX/traces/<host>-sf<N>-q<Q>-<mode>.nsys-rep, plus a cuda_gpu_sum/cuda_api_sum text report
set -uo pipefail; . "$(dirname "$0")/env.sh"; D=$(dirname "$0"); cd "$VX"
SF=$1; T=$VX/traces; mkdir -p "$T"; H=$(hostname -s)
if [ "$SF" -ge 100 ]; then export DEVMEM=${DEVMEM_BIG:-56GB} HEAP=24g; else export DEVMEM=${DEVMEM_SMALL:-12GB} HEAP=16g; fi
NSYS=${NSYS:-/usr/local/cuda/bin/nsys}   # profile and stats must use the same Nsight version
NS="$NSYS profile -t cuda,osrt --sample=none --cpuctxsw=none --force-overwrite=true"
for q in 1 3 6 12; do
  for m in resident e2e; do
    o=$T/$H-sf$SF-q$q-$m; "$D/machine_idle.sh" gpu
    if [ $m = resident ]; then args=(--mode resident --cuda-graph false --runs 3)
    elif [ $q = 1 ] || [ $q = 6 ]; then args=(--runs 3)
    else args=(--mode pipelined --warmup 1 --runs 2); fi
    [ $m = resident ] && [ -n "${NO_RESIDENT:-}" ] && continue
    PREFIX="$NS -o $o" bash "$D/harness.sh" run "$SF" $q "${args[@]}" --out /dev/null 2>&1 | grep -E "engine|Exception" | cut -c1-160
    "$NSYS" stats -q --force-export=true --force-overwrite=true -r cuda_gpu_sum,cuda_api_sum,cuda_gpu_mem_time_sum -f csv -o "$o" "$o.nsys-rep" > /dev/null 2>&1
    echo "traced $o"
  done
done
echo TRACE-DONE
