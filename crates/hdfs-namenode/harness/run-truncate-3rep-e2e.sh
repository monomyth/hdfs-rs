#!/bin/bash
# 3-replica Java 3.5.0 client E2E test for mid-block truncate (in-place and
# copy-on-truncate with snapshots), restart/replay, and Java OfflineEditsViewer
# verification of OP_TRUNCATE edit-log segments.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_JARS="${HADOOP_JARS:-/workspace/se116/jars}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/trunc3rep.XXXXXX)}"
export JAVA_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
mkdir -p "$ROOT"/{classes,conf,nn,jn,dn1,dn2,dn3,dn1-conf,dn2-conf,dn3-conf,logs}

CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/Truncate3RepE2E.java" "$HERE/DiffBenchFindings.java"

NN_BIN="${NN_BIN:-$REPO/target/release/hdfs-namenode}"
DN_BIN="${DN_BIN:-$REPO/target/release/hdfs-datanode}"
if [ ! -x "$NN_BIN" ] || [ ! -x "$DN_BIN" ]; then
  (cd "$REPO" && cargo build --release -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode)
fi

PIDS=()
stop_all() {
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait "${PIDS[@]:-}" 2>/dev/null || true
  PIDS=()
}
trap stop_all EXIT

wait_port() {
  python3 - "$1" "$2" <<'PY'
import socket, sys, time
host, port = sys.argv[1], int(sys.argv[2])
deadline = time.time() + 30
while time.time() < deadline:
    s = socket.socket()
    s.settimeout(0.2)
    try:
        s.connect((host, port))
        s.close()
        sys.exit(0)
    except OSError:
        s.close()
        time.sleep(0.2)
print(f"{host}:{port} did not listen", file=sys.stderr)
sys.exit(1)
PY
}

write_site() {
  local dir="$1" dn_dir="$2" xfer="$3" http="$4" ipc="$5"
  cat > "$dir/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:25220</value></property>
  <property><name>hadoop.tmp.dir</name><value>$ROOT/tmp</value></property>
</configuration>
XML
  cat > "$dir/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:25220</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:25270</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://$ROOT/nn</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$dn_dir</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:$xfer</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:$http</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:$ipc</value></property>
  <property><name>dfs.replication</name><value>3</value></property>
  <property><name>dfs.heartbeat.interval</name><value>1</value></property>
  <property><name>dfs.namenode.heartbeat.recheck-interval</name><value>10000</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.min.datanodes</name><value>0</value></property>
  <property><name>dfs.hosts</name><value>$ROOT/conf/hosts</value></property>
</configuration>
XML
}

printf '127.0.0.1\nlocalhost\n' > "$ROOT/conf/hosts"
write_site "$ROOT/conf" "$ROOT/dn1" 25266 25264 25267
write_site "$ROOT/dn1-conf" "$ROOT/dn1" 25266 25264 25267
write_site "$ROOT/dn2-conf" "$ROOT/dn2" 25276 25274 25277
write_site "$ROOT/dn3-conf" "$ROOT/dn3" 25286 25284 25287

java "${JOPTS[@]}" -cp "$ROOT/conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-trunc3rep >"$ROOT/logs/format.log" 2>&1
python3 - "$ROOT/nn/current/VERSION" "$ROOT/jn/current/VERSION" <<'PY'
from pathlib import Path
import sys
src, dst = Path(sys.argv[1]), Path(sys.argv[2])
fields = dict(line.split("=", 1) for line in src.read_text().splitlines() if "=" in line and not line.startswith("#"))
dst.parent.mkdir(parents=True, exist_ok=True)
dst.write_text(
    "storageType=JOURNAL_NODE\n"
    f"namespaceID={fields['namespaceID']}\n"
    f"clusterID={fields['clusterID']}\n"
    f"cTime={fields['cTime']}\n"
    f"layoutVersion={fields['layoutVersion']}\n"
)
PY

start_nn() {
  HADOOP_LOG_DIR="$ROOT/logs" "$NN_BIN" --allow-xml --no-drop-in \
    --core-site "$ROOT/conf/core-site.xml" \
    --hdfs-site "$ROOT/conf/hdfs-site.xml" \
    --journal "$ROOT/jn" \
    >"$ROOT/logs/$1" 2>&1 &
  NN_PID=$!
  PIDS+=($NN_PID)
  wait_port 127.0.0.1 25220
  java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" DiffBenchFindings activate 127.0.0.1:25220
}

start_nn nn.log
for i in 1 2 3; do
  HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/logs" "$DN_BIN" --allow-xml --no-drop-in \
    --core-site "$ROOT/dn${i}-conf/core-site.xml" \
    --hdfs-site "$ROOT/dn${i}-conf/hdfs-site.xml" \
    >"$ROOT/logs/dn${i}.log" 2>&1 &
  PIDS+=($!)
done

java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" Truncate3RepE2E wait-dn 3
java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" Truncate3RepE2E run

echo "=== Restarting Rust NameNode for edit-log replay ==="
kill "$NN_PID" 2>/dev/null || true
wait "$NN_PID" 2>/dev/null || true
start_nn nn-restart.log
java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" Truncate3RepE2E verify-restart

echo "=== Verifying OP_TRUNCATE segments with Java 3.5.0 OfflineEditsViewer ==="
FOUND_TRUNC=0
for seg in "$ROOT"/jn/current/edits_*; do
  [ -f "$seg" ] || continue
  out="$ROOT/logs/$(basename "$seg").xml"
  java "${JOPTS[@]}" -cp "$CP" org.apache.hadoop.hdfs.tools.offlineEditsViewer.OfflineEditsViewer -i "$seg" -o "$out"
  cnt=$(grep -c "<OPCODE>OP_TRUNCATE</OPCODE>" "$out" || true)
  FOUND_TRUNC=$((FOUND_TRUNC + cnt))
  echo "OEV parsed $(basename "$seg"): OP_TRUNCATE count=$cnt"
done
if [ "$FOUND_TRUNC" -lt 3 ]; then
  echo "ERROR: expected at least 3 OP_TRUNCATE records in Java OEV output, got $FOUND_TRUNC" >&2
  exit 1
fi
echo "ALL_3REP_E2E_AND_OEV_PASSED (OP_TRUNCATE=$FOUND_TRUNC)"
