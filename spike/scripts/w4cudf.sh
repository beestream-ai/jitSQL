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
# Q6 with Parquet decoded on the GPU (libcudf through TornadoVM): batch size and concurrent plans, SF10 and SF100.
. "$(dirname "$0")/env.sh"; cd "$VX"
export DEVMEM=24GB HEAP=16g
for sf in 10 100; do
  for cfg in "4 2" "8 1" "8 2" "8 3" "16 2"; do
    set -- $cfg
    bash scripts/machine_idle.sh gpu
    bash scripts/harness.sh run $sf 6 --decode cudf --batch-files $1 --plans $2 --warmup 2 --runs 9 2>&1 | grep -E "engine|Exception|batches"
  done
done
echo CAMPAIGN-DONE
