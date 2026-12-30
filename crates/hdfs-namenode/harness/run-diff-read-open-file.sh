#!/bin/bash
# Differential harness: runs DiffReadOpenFile.java against a local single-node
# Java 3.5.0 NameNode + DataNode and a local single-node Rust hdfs-namenode +
# hdfs-datanode (SIMPLE auth, block tokens + ACLs enabled). Reads files that are
# still open for writing through the Java client, WebHDFS and the Rust CLI,
# then diffs the normalized JSON outputs.
set -eu
BLOCK_TOKENS="${BLOCK_TOKENS:-true}"
export BLOCK_TOKENS
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_JARS="${HADOOP_JARS:-/workspace/se116/jars}"
if [ ! -d "$HADOOP_JARS/hdfs" ] && [ -n "${HADOOP_HOME:-}" ] && [ -d "$HADOOP_HOME/share/hadoop/hdfs" ]; then
  HADOOP_JARS="$HADOOP_HOME/share/hadoop"
fi
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/diff-open-file.XXXXXX)}"
export JAVA_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
mkdir -p "$ROOT"/{classes,java-conf,java-nn,java-dn,java-tmp,java-logs,rust-conf,rust-nn,rust-jn,rust-dn,rust-tmp,rust-logs}

CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffBenchFindings.java" "$HERE/DiffReadOpenFile.java"

cd "$REPO"
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  cargo build -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode -p hdfs-cli --bin hdfs
fi


TARGET_DIR="${CARGO_TARGET_DIR:-$REPO/target}"
case "$TARGET_DIR" in /*) ;; *) TARGET_DIR="$REPO/$TARGET_DIR";; esac
NN_BIN="${NN_BIN:-$TARGET_DIR/debug/hdfs-namenode}"
DN_BIN="${DN_BIN:-$TARGET_DIR/debug/hdfs-datanode}"
export HDFS_CLI_BIN="${HDFS_CLI_BIN:-$TARGET_DIR/debug/hdfs}"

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
  <property><name>dfs.block.access.token.enable</name><value>$BLOCK_TOKENS</value></property>
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
</configuration>
XML
}

# --- 1. Java 3.5.0 single-node cluster ---
if [ "${SKIP_JAVA:-0}" != "1" ]; then
echo "=== Starting Java 3.5.0 cluster ==="
write_conf "$ROOT/java-conf" "$ROOT/java-nn" "$ROOT/java-dn" "$ROOT/java-tmp" 25120 25170 25166 25164 25167
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP"   org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-diff-java   >"$ROOT/java-logs/format.log" 2>&1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffBenchFindings run-java-nn unused >"$ROOT/java-logs/nn.log" 2>&1 &
JAVA_NN_PID=$!
PIDS+=($JAVA_NN_PID)
wait_port 127.0.0.1 25120
wait_port 127.0.0.1 25170

java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP"   org.apache.hadoop.hdfs.server.datanode.DataNode   >"$ROOT/java-logs/dn.log" 2>&1 &
JAVA_DN_PID=$!
PIDS+=($JAVA_DN_PID)
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP"   DiffBenchFindings wait-dn 1

echo "=== Running DiffReadOpenFile against Java ==="
# The Rust CLI does not implement Hadoop DIGEST-MD5 SASL, which Java DataNodes
# require for getReplicaVisibleLength when block tokens are enabled. Keep
# tokens enabled for the main test and compare the Rust CLI on the Rust
# cluster with the Java client's reads of Java Hadoop. Use BLOCK_TOKENS=false
# to also run the Rust CLI directly against Java Hadoop.
JAVA_RUN_RUST_CLI=1
if [ "$BLOCK_TOKENS" = "true" ]; then JAVA_RUN_RUST_CLI=0; fi
RUN_RUST_CLI="$JAVA_RUN_RUST_CLI" timeout 240 java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP"   DiffReadOpenFile main "$ROOT/java.json" "http://127.0.0.1:25170" "$ROOT/java-conf" >"$ROOT/java-client.log" 2>&1

stop_all

fi
# --- 2. Rust single-node cluster ---
echo "=== Starting Rust cluster ==="
write_conf "$ROOT/rust-conf" "$ROOT/rust-nn" "$ROOT/rust-dn" "$ROOT/rust-tmp" 25220 25270 25266 25264 25267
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
wait_port 127.0.0.1 25220
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings save-standby 127.0.0.1:25220
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings activate 127.0.0.1:25220
wait_port 127.0.0.1 25270

HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in   --core-site "$ROOT/rust-conf/core-site.xml"   --hdfs-site "$ROOT/rust-conf/hdfs-site.xml"   >"$ROOT/rust-logs/dn.log" 2>&1 &
RUST_DN_PID=$!
PIDS+=($RUST_DN_PID)
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffBenchFindings wait-dn 1

echo "=== Running DiffReadOpenFile against Rust ==="
timeout 240 java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP"   DiffReadOpenFile main "$ROOT/rust.json" "http://127.0.0.1:25270" "$ROOT/rust-conf" >"$ROOT/rust-client.log" 2>&1

stop_all

echo "=== Comparing Java vs Rust ==="
echo "Artifacts in: $ROOT"
python3 - "$ROOT" <<'PY'
import hashlib, json, os, sys
from pathlib import Path
root = Path(sys.argv[1])
java = json.loads((root / "java.json").read_text())
rust = json.loads((root / "rust.json").read_text())
skip_java_cli = os.environ.get("BLOCK_TOKENS", "true") == "true"
diff = errors = bad = 0

def has_error(v):
    if isinstance(v, dict):
        return "error" in v or any(has_error(x) for x in v.values())
    if isinstance(v, list):
        return any(has_error(x) for x in v)
    return False

def data(n):
    return bytes(ord("a") + (i * 7 + i // 251) % 26 for i in range(n))

def summary(b):
    return {"bytes": len(b), "sha256_prefix": hashlib.sha256(b).hexdigest()[:16]}

keys = set(java) | set(rust)
for key in sorted(keys):
    if skip_java_cli and ".rust_cli_" in key:
        stage, method = key.rsplit(".", 1)
        if method == "rust_cli_tail":
            left = summary(data(1731)[-1024:])
        else:
            left = java.get(stage + ".cat")
        missing = key not in rust or left is None
    else:
        left = java.get(key)
        missing = key not in java or key not in rust
    if missing or left != rust.get(key):
        diff += 1
        print(f"DIFF {key}\n  java: {json.dumps(left)}\n  rust: {json.dumps(rust.get(key))}")
    if has_error(java.get(key)) or has_error(rust.get(key)):
        errors += 1
        print(f"ERROR {key}")

expected = {
    "empty.open": 0, "flushed.hflush": 700, "flushed.hsync": 1731,
    "flushed.closed": 1731, "flushed.append_open": 1731,
    "flushed.append_hflush": 2500, "flushed.append_closed": 2500,
    "multi.hflush": 65536 * 2 + 1234, "boundary.hflush": 65536,
    "boundary.next_block": 65536 + 33, "unflushed.small_write": 0,
    "partial.hflush": 65030, "partial.closed": 65030,
}
checks = {}
for stage, n in expected.items():
    for method in ("cat", "webhdfs", "rust_cli_cat"):
        checks[stage + "." + method] = summary(data(n))
for method in ("cat", "webhdfs", "rust_cli_cat"):
    checks["partial.packet_sent." + method] = True
checks["flushed.hsync.rust_cli_tail"] = summary(data(1731)[-1024:])

for side, result in (("java", java), ("rust", rust)):
    for key, want in checks.items():
        if side == "java" and skip_java_cli and ".rust_cli_" in key:
            continue
        if result.get(key) != want:
            bad += 1
            print(f"UNEXPECTED {side} {key}: expected {want}, got {result.get(key)}")
print(f"{len(keys)} checks, {diff} differences, {errors} errors, {bad} unexpected contents")
sys.exit(1 if diff or errors or bad else 0)
PY
