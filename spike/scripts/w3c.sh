#!/bin/bash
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
