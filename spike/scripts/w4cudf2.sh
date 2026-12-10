#!/bin/bash
# GPU Parquet decode (--decode cudf) for Q1, Q3 and Q12: batch size and concurrent plans, SF10 and SF100.
. "$(dirname "$0")/env.sh"; cd "$VX"
for sf in 10 100; do
  if [ $sf -ge 100 ]; then export DEVMEM=56GB HEAP=24g; else export DEVMEM=24GB HEAP=16g; fi
  for q in 1 3 12; do
    for cfg in "8 2" "8 3" "8 4" "16 3"; do
      set -- $cfg
      bash scripts/machine_idle.sh gpu
      bash scripts/harness.sh run $sf $q --decode cudf --batch-files $1 --plans $2 --warmup 2 --runs 9 2>&1 | grep -E "engine|Exception|batches"
    done
  done
done
echo CAMPAIGN-DONE
