#!/bin/bash
# jitexec against the spike's numbers: Q1, Q3, Q6 and Q12, resident and streamed, SF10 and SF100.
# Streamed runs warm up longer: the host decoder needs a few runs before the JIT has compiled it.
set -u
VX=${VX:-$HOME/vx}
QUERIES=${QUERIES:-"1 3 6 12"}
for sf in 10 100; do
  if [ $sf -ge 100 ]; then export DEVMEM=56GB HEAP=32g; else export DEVMEM=24GB HEAP=16g; fi
  for q in $QUERIES; do
    for mode in resident streamed; do
      bash "$VX/scripts/machine_idle.sh" gpu > /dev/null
      if [ $mode = streamed ]; then w=6; else w=2; fi
      echo "CFG sf$sf q$q $mode"
      bash "$VX/jitexec/scripts/jitexec.sh" run $sf $q --mode $mode --warmup $w --runs 9 --threads 128 2>&1 | grep -E '^\{|Exception|Error'
    done
  done
done
echo CAMPAIGN-DONE
