#!/bin/bash
# Runs the jitexec benchmark on a CUDA machine without Maven. Build on a machine with Maven, then copy the jars:
#   mvn -q package                                   (here)
#   jitexec.sh ship HOST_SSH_COMMAND                 copies jitexec-bench/target/{*.jar,lib} to $JX/lib on the host
# On the host:
#   jitexec.sh run <sf> <query> [Bench args...]      appends JSON lines to $VX_RES/jitexec.jsonl
# Env: VX (~/vx), VX_DATA ($VX/data, holding sf<N>/<table>/*.parquet), VX_RES ($VX/results, answers in
# answers/sf<N>), JX ($VX/jitexec), TVM_SDK (TornadoVM SDK; default the 8.2.0 CUDA release), JITSPARKSQL_ENV (a script
# that sets JAVA_HOME and TORNADOVM_HOME from SDK), HEAP (16g), DEVMEM (24GB), PREFIX (a command to run java under),
# CUDF_LIBS ($VX/cudf2608/lib: libcudf for --mode device).
set -euo pipefail
VX=${VX:-$HOME/vx}; VX_DATA=${VX_DATA:-$VX/data}; VX_RES=${VX_RES:-$VX/results}; JX=${JX:-$VX/jitexec}
case ${1:-} in
  ship)
    root=$(cd "$(dirname "$0")/.." && pwd)
    COPYFILE_DISABLE=1 tar czf - -C "$root/jitexec-bench/target" lib jitexec-bench-0.1.0-SNAPSHOT.jar | $2 "mkdir -p \$HOME/vx/jitexec && rm -rf \$HOME/vx/jitexec/lib && tar xzf - -C \$HOME/vx/jitexec && mv \$HOME/vx/jitexec/jitexec-bench-0.1.0-SNAPSHOT.jar \$HOME/vx/jitexec/lib/"
    echo "shipped" ;;
  run)
    export SDK=${TVM_SDK:-$HOME/tornadovm-8.2.0/tornadovm-8.2.0-cuda}
    source "${JITSPARKSQL_ENV:-$HOME/jitSparkSql-run/env.sh}" > /dev/null
    # Device mode loads libcudf (the version TornadoVM 8.2.0's cudf library links), staged in $CUDF_LIBS.
    export LD_LIBRARY_PATH=${CUDF_LIBS:-$VX/cudf2608/lib}:/usr/local/cuda/lib64${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}
    SF=$2; Q=$3; shift 3
    ${PREFIX:-} java @"$TORNADOVM_HOME/tornado-argfile" -Xmx${HEAP:-16g} -Dtornado.device.memory=${DEVMEM:-24GB} --add-modules jdk.incubator.vector ${JVM_OPTS:-} \
      -cp "$JX/lib/*" ai.beestream.jitexec.bench.Bench \
      --query "$Q" --sf "$SF" --data "$VX_DATA/sf$SF" --answers "$VX_RES/answers/sf$SF" --out "$VX_RES/jitexec.jsonl" "$@" ;;
  *) echo "usage: jitexec.sh ship 'ssh ... host' | run <sf> <query> [args]" >&2; exit 2 ;;
esac
