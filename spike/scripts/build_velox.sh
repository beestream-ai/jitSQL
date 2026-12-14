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
# Build Velox release (velox_tpch_benchmark) inside Velox's own dev container; no sudo needed.
#   build_velox.sh             CPU build in $VELOX_SRC/_build/release
#   CUDF=1 build_velox.sh      also -DVELOX_ENABLE_CUDF=ON, in _build/release-cudf
# Env: JOBS (default 48), IMAGE (default ghcr.io/facebookincubator/velox-dev:centos9).
set -euo pipefail; . "$(dirname "$0")/env.sh"
IMAGE=${IMAGE:-velox-dev:centos9-n1}; TARGET=velox_tpch_benchmark
JOBS=${JOBS:-48}
DIR=_build/release; EXTRA="-DVELOX_ENABLE_ARROW=ON"
if [ "${CUDF:-0}" = 1 ]; then DIR=_build/release-cudf; EXTRA="$EXTRA -DVELOX_ENABLE_CUDF=ON -DCMAKE_CUDA_ARCHITECTURES=80 ${CUDF_CMAKE:-}"; TARGET=velox_cudf_tpch_benchmark
  [ "$IMAGE" = velox-dev:centos9-n1 ] && IMAGE=velox-dev:cudf-n1; fi
SHA=$(git -C "$VELOX_SRC" rev-parse HEAD); echo "velox $SHA image $IMAGE dir $DIR" | tee "$VX_LOG/velox-build-$(basename $DIR).info"
docker image inspect "$IMAGE" --format '{{.Id}}' >> "$VX_LOG/velox-build-$(basename $DIR).info"
GPU=(); [ "${CUDF:-0}" = 1 ] && GPU=(--gpus all)
# Root inside the container (its cmake lives under /root); files are handed back to this user at the end.
U="$(id -u):$(id -g)"
docker run --rm "${GPU[@]}" -e CCACHE_DISABLE=1 \
  -v "$VELOX_SRC:/velox" -w /velox "$IMAGE" bash -c "
  trap 'chown -R $U /velox' EXIT
  set -e
  cmake -B $DIR -GNinja -DCMAKE_BUILD_TYPE=Release -DVELOX_ENABLE_BENCHMARKS=ON -DVELOX_BUILD_TESTING=OFF \
        -DVELOX_ENABLE_PARQUET=ON $EXTRA
  cmake --build $DIR -j $JOBS --target $TARGET"
BIN=$(find "$VELOX_SRC/$DIR" -name "$TARGET" -type f -perm -u+x | head -1)
echo "binary $BIN"
