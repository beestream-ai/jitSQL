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
