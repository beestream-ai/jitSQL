#!/bin/bash
# jitexec against the spike's numbers: Q1, Q3, Q6 and Q12 in each mode (MODES, default all three), SF10 and SF100.
# Streamed runs warm up longer: the host decoder needs a few runs before the JIT has compiled it.
set -u
VX=${VX:-$HOME/vx}
QUERIES=${QUERIES:-"1 3 4 5 6 10 12 14 19"}
MODES=${MODES:-"resident streamed device"}
for sf in 10 100; do
  if [ $sf -ge 100 ]; then export DEVMEM=56GB HEAP=32g; else export DEVMEM=24GB HEAP=16g; fi
  for q in $QUERIES; do
    for mode in $MODES; do
      bash "$VX/scripts/machine_idle.sh" gpu > /dev/null
      if [ $mode = resident ]; then w=2; else w=6; fi
      echo "CFG sf$sf q$q $mode"
      bash "$VX/jitexec/scripts/jitexec.sh" run $sf $q --mode $mode --warmup $w --runs 9 --threads 128 2>&1 | grep -E '^\{|Exception|Error'
    done
  done
done
echo CAMPAIGN-DONE
