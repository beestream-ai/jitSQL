#!/bin/bash
# Waits until caprica is quiet enough for a timing run.
#   machine_idle.sh cpu   1-min load under LOAD_MAX
#   machine_idle.sh gpu   also GPU utilisation under GPU_MAX % (resident processes allowed: they hold memory, not time)
LOAD_MAX=${LOAD_MAX:-4}; GPU_MAX=${GPU_MAX:-5}
while :; do
  load=$(cut -d' ' -f1 /proc/loadavg); util=$(nvidia-smi --query-gpu=utilization.gpu --format=csv,noheader,nounits | head -1)
  okl=$(awk -v l="$load" -v m="$LOAD_MAX" 'BEGIN{print (l<m)}')
  if [ "$okl" = 1 ] && { [ "${1:-cpu}" = cpu ] || [ "$util" -lt "$GPU_MAX" ]; }; then echo "idle: load $load gpu ${util}%"; exit 0; fi
  echo "$(date +%T) busy: load $load gpu ${util}%; waiting"; sleep 60
done
