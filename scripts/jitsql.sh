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
# Runs the jitSQL benchmark on a CUDA machine without Maven. Build on a machine with Maven, then copy the jars:
#   mvn -q package                                   (here)
#   jitsql.sh ship HOST_SSH_COMMAND                 copies jitsql-bench/target/{*.jar,lib} to $JX/lib on the host
# On the host:
#   jitsql.sh run <sf> <query> [Bench args...]      appends JSON lines to $VX_RES/jitsql.jsonl
# Env: VX (~/vx), VX_DATA ($VX/data, holding sf<N>/<table>/*.parquet), VX_RES ($VX/results, answers in
# answers/sf<N>), JX ($VX/jitsql), TVM_SDK (TornadoVM SDK; default the 8.2.0 CUDA release), JITSPARKSQL_ENV (a script
# that sets JAVA_HOME and TORNADOVM_HOME from SDK), HEAP (16g), DEVMEM (24GB), PREFIX (a command to run java under),
# CUDF_LIBS ($VX/cudf2608/lib: libcudf for --mode device).
set -euo pipefail
VX=${VX:-$HOME/vx}; VX_DATA=${VX_DATA:-$VX/data}; VX_RES=${VX_RES:-$VX/results}; JX=${JX:-$VX/jitsql}
case ${1:-} in
  ship)
    root=$(cd "$(dirname "$0")/.." && pwd)
    COPYFILE_DISABLE=1 tar czf - -C "$root/jitsql-bench/target" lib jitsql-bench-0.1.0-SNAPSHOT.jar | $2 "mkdir -p \$HOME/vx/jitsql && rm -rf \$HOME/vx/jitsql/lib && tar xzf - -C \$HOME/vx/jitsql && mv \$HOME/vx/jitsql/jitsql-bench-0.1.0-SNAPSHOT.jar \$HOME/vx/jitsql/lib/"
    echo "shipped" ;;
  run)
    export SDK=${TVM_SDK:-$HOME/tornadovm-8.2.0/tornadovm-8.2.0-cuda}
    source "${JITSPARKSQL_ENV:-$HOME/jitSparkSql-run/env.sh}" > /dev/null
    # Device mode loads libcudf (the version TornadoVM 8.2.0's cudf library links), staged in $CUDF_LIBS.
    export LD_LIBRARY_PATH=${CUDF_LIBS:-$VX/cudf2608/lib}:/usr/local/cuda/lib64${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
    SF=$2; Q=$3; shift 3
    ${PREFIX:-} java @"$TORNADOVM_HOME/tornado-argfile" -Xmx${HEAP:-16g} -Dtornado.device.memory=${DEVMEM:-24GB} --add-modules jdk.incubator.vector ${JVM_OPTS:-} \
      -cp "$JX/lib/*" ai.beestream.jitsql.bench.Bench \
      --query "$Q" --sf "$SF" --data "$VX_DATA/sf$SF" --answers "$VX_RES/answers/sf$SF" --out "$VX_RES/jitsql.jsonl" "$@" ;;
  *) echo "usage: jitsql.sh ship 'ssh ... host' | run <sf> <query> [args]" >&2; exit 2 ;;
esac
