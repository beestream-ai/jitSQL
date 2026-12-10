#!/bin/bash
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
