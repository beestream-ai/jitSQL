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
# jitSQL on the TPC-H plans (QUERIES) in each mode (MODES, default all three), at SF10 and SF100 (SFS).
# Streamed runs warm up longer: the host decoder needs a few runs before the JIT has compiled it.
set -u
VX=${VX:-$HOME/vx}
QUERIES=${QUERIES:-"$(seq -s " " 1 22)"}
MODES=${MODES:-"resident streamed device"}
SFS=${SFS:-"10 100"}
for sf in $SFS; do
  if [ $sf -ge 100 ]; then export DEVMEM=56GB HEAP=48g; else export DEVMEM=24GB HEAP=16g; fi
  for q in $QUERIES; do
    for mode in $MODES; do
      bash "$VX/scripts/machine_idle.sh" gpu > /dev/null
      if [ $mode = resident ]; then w=2; else w=6; fi
      echo "CFG sf$sf q$q $mode"
      bash "$VX/jitsql/scripts/jitsql.sh" run $sf $q --mode $mode --warmup $w --runs 9 --threads 128 2>&1 | grep -E '^\{|Exception|Error'
    done
  done
done
echo CAMPAIGN-DONE
