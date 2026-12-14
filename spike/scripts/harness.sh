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
# Spike harness (standalone Q1/Q6 on TornadoVM): build, then run.
#   harness.sh build
#   harness.sh run <sf> <query> [extra Main args...]     appends JSON lines to $VX_RES/harness.jsonl
# Env: PREFIX (a command to run java under, e.g. nsys profile ...), JITSPARKSQL_HOME (default ~/jitSparkSql), JITSPARKSQL_ENV (jitSparkSql env script), TVM_SDK (TornadoVM SDK dir), HEAP (16g), DEVMEM (24GB)
set -euo pipefail; . "$(dirname "$0")/env.sh"
# TornadoVM SDK: 8.2.0 release by default; TVM_SDK=<dir> picks another (jitSparkSql's env honours SDK).
export SDK=${TVM_SDK:-$HOME/tornadovm-8.2.0/tornadovm-8.2.0-cuda}
source "${JITSPARKSQL_ENV:-$HOME/jitSparkSql-run/env.sh}" > /dev/null
TVM_NAME=$(basename "$TORNADOVM_HOME")
JITSPARKSQL_HOME=${JITSPARKSQL_HOME:-$HOME/jitSparkSql}
H=$VX/harness; KJAR=$JITSPARKSQL_HOME/jitsparksql-kernels/target/jitsparksql-kernels-0.1.0-SNAPSHOT.jar
DEPS=$(cat "$JITSPARKSQL_HOME/jitsparksql-bench/target/classpath.txt")   # Parquet, Hadoop and their logging, as jitSparkSql uses them
CP="$H/build:$KJAR:$DEPS"
case $1 in
  build)
    rm -rf "$H/build"; mkdir -p "$H/build"
    javac --release 22 -d "$H/build" -cp "$(ls $TORNADOVM_HOME/share/java/tornado/tornado-api-*.jar):$(ls $TORNADOVM_HOME/share/java/tornado/tornado-cudf-*.jar):$KJAR:$DEPS" "$H"/src/vxspike/*.java
    echo "built $H/build" ;;
  run)
    # libcudf for the GPU Parquet decode (--decode cudf): libcudf 26.08 (what TornadoVM 8.2.0's shim links), staged in $VX/cudf2608/lib.
    export LD_LIBRARY_PATH=${CUDF_LIBS:-$VX/cudf2608/lib}:/usr/local/cuda/lib64${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
    SF=$2; Q=$3; shift 3
    ${PREFIX:-} java @"$TORNADOVM_HOME/tornado-argfile" -Xmx${HEAP:-16g} -Dtornado.device.memory=${DEVMEM:-24GB} -Dvx.tornadovm=$TVM_NAME ${JVM_OPTS:-} -cp "$CP" vxspike.Main \
      --query "$Q" --sf "$SF" --data "$VX_DATA/sf$SF" --answers "$VX_RES/answers/sf$SF" --out "$VX_RES/harness.jsonl" "$@" ;;
esac
