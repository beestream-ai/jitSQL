# Spike week 1 environment on caprica. Source from any script: . ~/vx/scripts/env.sh
export VX=${VX:-$HOME/vx}
export VX_DATA=${VX_DATA:-$VX/data}          # $VX_DATA/sf<N>/<table>/part-0.parquet
export VX_RES=${VX_RES:-$VX/results}
export VX_LOG=${VX_LOG:-$VX/logs}
export VELOX_SRC=${VELOX_SRC:-$VX/velox}
export VELOX_BUILD=${VELOX_BUILD:-$VELOX_SRC/_build/release}
export VX_PY=${VX_PY:-$VX/venv/bin/python}
export VX_QUERIES=${VX_QUERIES:-"1 3 6 12"}
export VX_RUNS=${VX_RUNS:-9}
export GPU_LOCK=/tmp/christos-gpu.lock
mkdir -p "$VX_DATA" "$VX_RES" "$VX_LOG"
