#!/bin/bash
# Ported Hadoop 3.5.0 TestFileTruncate + TestBlockRecovery/TestBlockRecovery2
# scenarios run with the real Java 3.5.0 DistributedFileSystem client against a
# 3-replica Rust cluster (including DN death mid-recovery, NN restart during
# recovery, and Active->Standby NN failover during recovery).
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_JARS="${HADOOP_JARS:-/workspace/se116/jars}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/trunc-scenarios.XXXXXX)}"
export JAVA_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
mkdir -p "$ROOT"/{classes,conf,nn1,nn2,jn,dn1,dn2,dn3,dn1-conf,dn2-conf,dn3-conf,nn2-conf,logs}

CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/TruncateHadoopScenarios.java" "$HERE/DiffBenchFindings.java"

NN_BIN="${NN_BIN:-$REPO/target/release/hdfs-namenode}"
DN_BIN="${DN_BIN:-$REPO/target/release/hdfs-datanode}"
if [ ! -x "$NN_BIN" ] || [ ! -x "$DN_BIN" ]; then
  (cd "$REPO" && cargo build --release -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode)
fi

NN1_PID=""
NN2_PID=""
DN1_PID=""
DN2_PID=""
DN3_PID=""

stop_all() {
  for pid in "$NN1_PID" "$NN2_PID" "$DN1_PID" "$DN2_PID" "$DN3_PID"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  for pid in "$NN1_PID" "$NN2_PID" "$DN1_PID" "$DN2_PID" "$DN3_PID"; do
    [ -n "$pid" ] && wait "$pid" 2>/dev/null || true
  done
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
  local dir="$1" nn_dir="$2" nn_rpc="$3" nn_http="$4" dn_dir="$5" xfer="$6" http="$7" ipc="$8"
  cat > "$dir/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:$nn_rpc</value></property>
  <property><name>hadoop.tmp.dir</name><value>$ROOT/tmp</value></property>
</configuration>
XML
  cat > "$dir/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:$nn_rpc</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:$nn_http</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://$nn_dir</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$dn_dir</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:$xfer</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:$http</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:$ipc</value></property>
  <property><name>dfs.replication</name><value>3</value></property>
  <property><name>dfs.heartbeat.interval</name><value>1</value></property>
  <property><name>dfs.namenode.heartbeat.recheck-interval</name><value>5000</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.min.datanodes</name><value>0</value></property>
  <property><name>dfs.hosts</name><value>$ROOT/conf/hosts</value></property>
</configuration>
XML
}

printf '127.0.0.1\nlocalhost\n' > "$ROOT/conf/hosts"
write_site "$ROOT/conf" "$ROOT/nn1" 25320 25370 "$ROOT/dn1" 25366 25364 25367
write_site "$ROOT/nn2-conf" "$ROOT/nn2" 25321 25371 "$ROOT/dn1" 25366 25364 25367
write_site "$ROOT/dn1-conf" "$ROOT/nn1" 25320 25370 "$ROOT/dn1" 25366 25364 25367
write_site "$ROOT/dn2-conf" "$ROOT/nn1" 25320 25370 "$ROOT/dn2" 25376 25374 25377
write_site "$ROOT/dn3-conf" "$ROOT/nn1" 25320 25370 "$ROOT/dn3" 25386 25384 25387

java "${JOPTS[@]}" -cp "$ROOT/conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-truncsc >"$ROOT/logs/format.log" 2>&1
cp -a "$ROOT/nn1/current" "$ROOT/nn2/current"
python3 - "$ROOT/nn1/current/VERSION" "$ROOT/jn/current/VERSION" <<'PY'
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

start_nn1() {
  HADOOP_LOG_DIR="$ROOT/logs" "$NN_BIN" --allow-xml --no-drop-in \
    --core-site "$ROOT/conf/core-site.xml" \
    --hdfs-site "$ROOT/conf/hdfs-site.xml" \
    --journal "$ROOT/jn" \
    >"$ROOT/logs/$1" 2>&1 &
  NN1_PID=$!
  wait_port 127.0.0.1 25320
  java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" DiffBenchFindings activate 127.0.0.1:25320
}

start_dn() {
  local idx="$1" conf_dir="$2" log="$3"
  HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/logs" "$DN_BIN" --allow-xml --no-drop-in \
    --core-site "$conf_dir/core-site.xml" \
    --hdfs-site "$conf_dir/hdfs-site.xml" \
    >"$ROOT/logs/$log" 2>&1 &
  eval "DN${idx}_PID=$!"
}

stop_dns() {
  for idx in 1 2 3; do
    eval "local pid=\$DN${idx}_PID"
    if [ -n "$pid" ]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      eval "DN${idx}_PID=''"
    fi
  done
}

start_all_dns() {
  local suffix="$1"
  start_dn 1 "$ROOT/dn1-conf" "dn1-$suffix.log"
  start_dn 2 "$ROOT/dn2-conf" "dn2-$suffix.log"
  start_dn 3 "$ROOT/dn3-conf" "dn3-$suffix.log"
}

run_java() {
  java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" TruncateHadoopScenarios "$@"
}

echo "=== Phase 1: Core TestFileTruncate scenarios ==="
start_nn1 nn1-phase1.log
start_all_dns p1
run_java wait-dn 3
run_java core-scenarios

echo "=== Phase 2: DataNode dies mid-recovery ==="
run_java setup-dn-death
kill "$DN1_PID" 2>/dev/null || true
wait "$DN1_PID" 2>/dev/null || true
DN1_PID=""
# Let DN2/DN3 send a fresher heartbeat so a live DN is picked as primary while
# dead DN1 is still in the recovery location list (peer dies mid-recovery).
sleep 2
run_java run-dn-death
start_dn 1 "$ROOT/dn1-conf" "dn1-rejoined.log"
run_java wait-dn 3

echo "=== Phase 3: NameNode restart during pending recovery (in-place + copy-on-truncate) ==="
run_java setup-pending
stop_dns
run_java start-pending
kill "$NN1_PID" 2>/dev/null || true
wait "$NN1_PID" 2>/dev/null || true
NN1_PID=""
start_nn1 nn1-restarted.log
start_all_dns p3
run_java finish-pending

echo "=== Phase 4: Active->Standby NameNode failover during pending recovery ==="
run_java setup-failover
stop_dns
run_java start-failover
# Kill Active NN1 while recovery is in flight
kill "$NN1_PID" 2>/dev/null || true
wait "$NN1_PID" 2>/dev/null || true
NN1_PID=""
# Start Standby NN2 against the shared journal and promote it to Active
HADOOP_LOG_DIR="$ROOT/logs" "$NN_BIN" --allow-xml --no-drop-in \
  --core-site "$ROOT/nn2-conf/core-site.xml" \
  --hdfs-site "$ROOT/nn2-conf/hdfs-site.xml" \
  --journal "$ROOT/jn" \
  >"$ROOT/logs/nn2-failover.log" 2>&1 &
NN2_PID=$!
wait_port 127.0.0.1 25321
java "${JOPTS[@]}" -cp "$ROOT/nn2-conf:$ROOT/classes:$CP" DiffBenchFindings activate 127.0.0.1:25321
# Point DNs at promoted NN2 (25321) and restart them
write_site "$ROOT/dn1-conf" "$ROOT/nn2" 25321 25371 "$ROOT/dn1" 25366 25364 25367
write_site "$ROOT/dn2-conf" "$ROOT/nn2" 25321 25371 "$ROOT/dn2" 25376 25374 25377
write_site "$ROOT/dn3-conf" "$ROOT/nn2" 25321 25371 "$ROOT/dn3" 25386 25384 25387
start_all_dns p4
java "${JOPTS[@]}" -cp "$ROOT/nn2-conf:$ROOT/classes:$CP" TruncateHadoopScenarios finish-failover hdfs://127.0.0.1:25321

echo "ALL_HADOOP_TRUNCATE_SCENARIOS_PASSED"
