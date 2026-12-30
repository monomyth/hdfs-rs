#!/bin/bash
# Differential harness: runs DiffBenchFindings.java against a local single-node
# Java 3.5.0 NameNode + DataNode and a local single-node Rust hdfs-namenode +
# hdfs-datanode (SIMPLE auth, block tokens + ACLs enabled), then restarts each
# NameNode to check edit-log replay (including OP_MKDIR timestamps), and diffs
# the normalized JSON outputs.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_JARS="${HADOOP_JARS:-/workspace/se116/jars}"
if [ ! -d "$HADOOP_JARS/hdfs" ] && [ -n "${HADOOP_HOME:-}" ] && [ -d "$HADOOP_HOME/share/hadoop/hdfs" ]; then
  HADOOP_JARS="$HADOOP_HOME/share/hadoop"
fi
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/diff-bench.XXXXXX)}"
export JAVA_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
mkdir -p "$ROOT"/{classes,java-conf,java-nn,java-dn,java-tmp,java-logs,rust-conf,rust-nn,rust-jn,rust-dn,rust-tmp,rust-logs}

CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffBenchFindings.java"

cd "$REPO"
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  cargo build -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode
fi
NN_BIN="${NN_BIN:-$REPO/target/debug/hdfs-namenode}"
DN_BIN="${DN_BIN:-$REPO/target/debug/hdfs-datanode}"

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
deadline = time.time() + 60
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

write_conf() {
  local conf_dir="$1" nn_dir="$2" dn_dir="$3" tmp_dir="$4" rpc_port="$5" http_port="$6" dn_port="$7" dn_http="$8" dn_ipc="$9"
  cat > "$conf_dir/log4j.properties" <<'LOG4J'
log4j.rootLogger=WARN, console
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.target=System.err
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{ISO8601} %p %c{1}: %m%n
LOG4J
  cat > "$conf_dir/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:$rpc_port</value></property>
  <property><name>hadoop.tmp.dir</name><value>$tmp_dir</value></property>
</configuration>
XML
  cat > "$conf_dir/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>file://$nn_dir</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$dn_dir</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:$rpc_port</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:$http_port</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:$dn_port</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:$dn_http</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:$dn_ipc</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.replication.min</name><value>1</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>dfs.namenode.fs-limits.min-block-size</name><value>65536</value></property>
  <property><name>dfs.blocksize</name><value>65536</value></property>
  <property><name>dfs.namenode.acls.enabled</name><value>true</value></property>
  <property><name>dfs.block.access.token.enable</name><value>true</value></property>
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
</configuration>
XML
}

# --- 1. Java 3.5.0 single-node cluster ---
if [ "${SKIP_JAVA:-0}" != "1" ]; then
echo "=== Starting Java 3.5.0 cluster ==="
write_conf "$ROOT/java-conf" "$ROOT/java-nn" "$ROOT/java-dn" "$ROOT/java-tmp" 24120 24170 24166 24164 24167
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP"   org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-diff-java   >"$ROOT/java-logs/format.log" 2>&1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffBenchFindings run-java-nn unused >"$ROOT/java-logs/nn.log" 2>&1 &
JAVA_NN_PID=$!
PIDS+=($JAVA_NN_PID)
wait_port 127.0.0.1 24120
wait_port 127.0.0.1 24170

java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP"   org.apache.hadoop.hdfs.server.datanode.DataNode   >"$ROOT/java-logs/dn.log" 2>&1 &
JAVA_DN_PID=$!
PIDS+=($JAVA_DN_PID)
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP"   DiffBenchFindings wait-dn 1

echo "=== Running DiffBenchFindings against Java ==="
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP"   DiffBenchFindings main "$ROOT/java-main.json" "http://127.0.0.1:24170"

echo "=== Restarting Java NameNode for edit-log replay check ==="
kill "$JAVA_NN_PID" 2>/dev/null || true
wait "$JAVA_NN_PID" 2>/dev/null || true
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffBenchFindings run-java-nn unused >"$ROOT/java-logs/nn-restart.log" 2>&1 &
JAVA_NN_PID=$!
PIDS+=($JAVA_NN_PID)
wait_port 127.0.0.1 24120
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP"   DiffBenchFindings post-restart "$ROOT/java-replay.json"

stop_all

fi
# --- 2. Rust single-node cluster ---
echo "=== Starting Rust cluster ==="
write_conf "$ROOT/rust-conf" "$ROOT/rust-nn" "$ROOT/rust-dn" "$ROOT/rust-tmp" 24220 24270 24266 24264 24267
printf '127.0.0.1\nlocalhost\n' > "$ROOT/rust-conf/hosts"
sed -i "s|</configuration>|  <property><name>dfs.hosts</name><value>$ROOT/rust-conf/hosts</value></property>\n</configuration>|" "$ROOT/rust-conf/hdfs-site.xml"
# Format initial fsimage + VERSION using Java format, then seed local journal VERSION
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$CP"   org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-diff-rust   >"$ROOT/rust-logs/format.log" 2>&1
python3 - "$ROOT/rust-nn/current/VERSION" "$ROOT/rust-jn/current/VERSION" <<'PY'
from pathlib import Path
import sys
src, dst = Path(sys.argv[1]), Path(sys.argv[2])
fields = {}
for line in src.read_text().splitlines():
    if "=" in line and not line.startswith("#"):
        k, v = line.split("=", 1)
        fields[k] = v
dst.parent.mkdir(parents=True, exist_ok=True)
dst.write_text(
    "storageType=JOURNAL_NODE\n"
    f"namespaceID={fields['namespaceID']}\n"
    f"clusterID={fields['clusterID']}\n"
    f"cTime={fields['cTime']}\n"
    f"layoutVersion={fields['layoutVersion']}\n"
)
PY

HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in   --core-site "$ROOT/rust-conf/core-site.xml"   --hdfs-site "$ROOT/rust-conf/hdfs-site.xml"   --journal "$ROOT/rust-jn"   >"$ROOT/rust-logs/nn.log" 2>&1 &
RUST_NN_PID=$!
PIDS+=($RUST_NN_PID)
wait_port 127.0.0.1 24220
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings save-standby 127.0.0.1:24220
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings activate 127.0.0.1:24220
wait_port 127.0.0.1 24270

HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in   --core-site "$ROOT/rust-conf/core-site.xml"   --hdfs-site "$ROOT/rust-conf/hdfs-site.xml"   >"$ROOT/rust-logs/dn.log" 2>&1 &
RUST_DN_PID=$!
PIDS+=($RUST_DN_PID)
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings wait-dn 1

echo "=== Running DiffBenchFindings against Rust ==="
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings main "$ROOT/rust-main.json" "http://127.0.0.1:24270"

echo "=== Restarting Rust NameNode for edit-log replay check ==="
kill "$RUST_NN_PID" 2>/dev/null || true
wait "$RUST_NN_PID" 2>/dev/null || true
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in   --core-site "$ROOT/rust-conf/core-site.xml"   --hdfs-site "$ROOT/rust-conf/hdfs-site.xml"   --journal "$ROOT/rust-jn"   >"$ROOT/rust-logs/nn-restart.log" 2>&1 &
RUST_NN_PID=$!
PIDS+=($RUST_NN_PID)
wait_port 127.0.0.1 24220
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings activate 127.0.0.1:24220
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings post-restart "$ROOT/rust-replay.json"

stop_all

# Merge main + replay into single files for diffing
python3 - "$ROOT" <<'PY'
import json, sys
from pathlib import Path
root = Path(sys.argv[1])
for side in ("java", "rust"):
    m = json.loads((root / f"{side}-main.json").read_text())
    r = json.loads((root / f"{side}-replay.json").read_text())
    m["post_restart_replay"] = r
    (root / f"{side}.json").write_text(json.dumps(m, indent=2) + "\n")
PY

echo "=== Comparing Java vs Rust ==="
echo "Artifacts in: $ROOT"
python3 "$HERE/compare-diff-bench.py" "$ROOT/java.json" "$ROOT/rust.json"
