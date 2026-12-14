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
# Q3 and Q12 with GPU decode, build loads overlapped with the lineitem reads: lineitem batch, plans, build batch.
. "$(dirname "$0")/env.sh"; cd "$VX"
for sf in 10 100; do
  if [ $sf -ge 100 ]; then export DEVMEM=56GB HEAP=32g; else export DEVMEM=24GB HEAP=16g; fi
  for q in 3 12; do
    for cfg in "8 3 1" "8 3 2" "16 3 2" "16 4 2" "16 3 4"; do
      set -- $cfg
      bash scripts/machine_idle.sh gpu
      echo "CFG sf$sf q$q $cfg"
      bash scripts/harness.sh run $sf $q --decode cudf --batch-files $1 --plans $2 --build-batch-files $3 --warmup 3 --runs 9 2>&1 | grep -E "engine|Exception"
    done
  done
done
echo CAMPAIGN-DONE
