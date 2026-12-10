#!/bin/bash
# jitexec against the spike's numbers: Q1 and Q6, resident and streamed, SF10 and SF100.
set -u
VX=${VX:-$HOME/vx}
for sf in 10 100; do
  if [ $sf -ge 100 ]; then export DEVMEM=56GB HEAP=32g; else export DEVMEM=24GB HEAP=16g; fi
  for q in 1 6; do
    for mode in resident streamed; do
      bash "$VX/scripts/machine_idle.sh" gpu > /dev/null
      echo "CFG sf$sf q$q $mode"
      bash "$VX/jitexec/scripts/jitexec.sh" run $sf $q --mode $mode --warmup 2 --runs 9 --threads 128 2>&1 | grep -E '^\{|Exception|Error'
    done
  done
done
echo CAMPAIGN-DONE
