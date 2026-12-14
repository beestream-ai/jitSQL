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
# Decode/GPU overlap for Q3 and Q12 end to end: unpipelined (e2e) against pipelined, 3 warm-up runs each.
. "$(dirname "$0")/env.sh"; cd "$VX"
export DEVMEM=56GB HEAP=24g
for sf in 10 100; do
  for q in 3 12; do
    for m in e2e pipelined; do
      bash scripts/machine_idle.sh gpu
      bash scripts/harness.sh run $sf $q --mode $m --warmup 3 --runs 9 2>&1 | grep -E "engine|Exception"
    done
  done
done
echo CAMPAIGN-DONE
