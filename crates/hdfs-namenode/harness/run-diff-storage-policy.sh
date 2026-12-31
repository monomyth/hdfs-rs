#!/bin/bash
# Differential harness for HDFS storage policies (Java 3.5.0 vs Rust):
#   1. Runs DiffStoragePolicy against real Java 3.5.0 NN + 2 DNs ([DISK] + [ARCHIVE]), saves fsimage.
#   2. Runs DiffStoragePolicy against Rust NN + 2 Rust DNs ([DISK] + [ARCHIVE]), restarts (edit replay), saves fsimage.
#   3. Cross-loads Java 3.5.0 fsimage into Rust NN and verifies.
#   4. Cross-loads Rust fsimage into Java 3.5.0 NN and verifies.
#   5. Diffs all JSON outputs against Java 3.5.0 ground truth.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_JARS="${HADOOP_JARS:-/tmp/hdp/hadoop-3.5.0/share/hadoop}"
if [ ! -d "$HADOOP_JARS/hdfs" ] && [ -n "${HADOOP_HOME:-}" ] && [ -d "$HADOOP_HOME/share/hadoop/hdfs" ]; then
  HADOOP_JARS="$HADOOP_HOME/share/hadoop"
fi
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/diff-sp.XXXXXX)}"
export JAVA_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$HOME/.rustup/toolchains/stable-x86_64-unknown-linux-gnu/bin:$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
ip link set lo up 2>/dev/null || true
rm -rf "$ROOT"
mkdir -p "$ROOT"/{classes,java-conf,java-dn1-conf,java-dn2-conf,java-nn,java-dn1,java-dn2,java-tmp,java-logs,rust-conf,rust-dn1-conf,rust-dn2-conf,rust-nn,rust-jn,rust-dn1,rust-dn2,rust-tmp,rust-logs,cross-r-conf,cross-r-nn,cross-r-jn,cross-j-conf,cross-j-nn}

CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$HADOOP_JARS/client/*:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffStoragePolicy.java"

cd "$REPO"
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  cargo build -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode -p hdfs-cli --bin hdfs
fi
NN_BIN="${NN_BIN:-$REPO/target/debug/hdfs-namenode}"
DN_BIN="${DN_BIN:-$REPO/target/debug/hdfs-datanode}"

PIDS=()
stop_all() {
  for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  wait "${PIDS[@]:-}" 2>/dev/null || true
  PIDS=()
}
trap stop_all EXIT

wait_port() {
  for i in $(seq 1 120); do
    (echo > "/dev/tcp/$1/$2") 2>/dev/null && return 0
    sleep 0.25
  done
  echo "$1:$2 did not listen" >&2
  return 1
}

seed_jn_version() {
  python3 - "$1" "$2" <<'PY'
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
}

write_conf() {
  local conf_dir="$1" nn_dir="$2" dn_dir_spec="$3" tmp_dir="$4" rpc_port="$5" http_port="$6" dn_port="$7" dn_http="$8" dn_ipc="$9"
  printf '127.0.0.1\nlocalhost\n' > "$conf_dir/hosts"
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
  <property><name>dfs.datanode.data.dir</name><value>$dn_dir_spec</value></property>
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
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
  <property><name>dfs.hosts</name><value>$conf_dir/hosts</value></property>
</configuration>
XML
}

echo "=== 1. Java 3.5.0 cluster (mixed DISK + ARCHIVE DNs) ==="
write_conf "$ROOT/java-conf" "$ROOT/java-nn" "[DISK]file://$ROOT/java-dn1" "$ROOT/java-tmp" 24620 24670 24666 24664 24667
write_conf "$ROOT/java-dn2-conf" "$ROOT/java-nn" "[ARCHIVE]file://$ROOT/java-dn2" "$ROOT/java-tmp" 24620 24670 24676 24674 24677
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-diff-sp-java >"$ROOT/java-logs/format.log" 2>&1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffStoragePolicy run-java-nn unused >"$ROOT/java-logs/nn.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24620
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP" org.apache.hadoop.hdfs.server.datanode.DataNode >"$ROOT/java-logs/dn1.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/java-dn2-conf:$CP" org.apache.hadoop.hdfs.server.datanode.DataNode >"$ROOT/java-logs/dn2.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffStoragePolicy wait-dn 2
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffStoragePolicy main "$ROOT/java-main.json" 127.0.0.1:24670
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffStoragePolicy save-namespace 127.0.0.1:24620
stop_all

echo "=== 2. Rust cluster (mixed DISK + ARCHIVE DNs) ==="
write_conf "$ROOT/rust-conf" "$ROOT/rust-nn" "[DISK]file://$ROOT/rust-dn1" "$ROOT/rust-tmp" 24720 24770 24766 24764 24767
write_conf "$ROOT/rust-dn2-conf" "$ROOT/rust-nn" "[ARCHIVE]file://$ROOT/rust-dn2" "$ROOT/rust-tmp" 24720 24770 24776 24774 24777
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-diff-sp-rust >"$ROOT/rust-logs/format.log" 2>&1
seed_jn_version "$ROOT/rust-nn/current/VERSION" "$ROOT/rust-jn/current/VERSION"
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" --journal "$ROOT/rust-jn" >"$ROOT/rust-logs/nn1.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24720
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffStoragePolicy activate 127.0.0.1:24720
HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" >"$ROOT/rust-logs/dn1.log" 2>&1 &
PIDS+=($!)
HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-dn2-conf/core-site.xml" --hdfs-site "$ROOT/rust-dn2-conf/hdfs-site.xml" >"$ROOT/rust-logs/dn2.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffStoragePolicy wait-dn 2
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffStoragePolicy main "$ROOT/rust-main.json" 127.0.0.1:24770
stop_all

echo "=== 2b. Rust restart (edit-log replay check) + saveNamespace ==="
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" --journal "$ROOT/rust-jn" >"$ROOT/rust-logs/nn2.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24720
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffStoragePolicy activate 127.0.0.1:24720
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffStoragePolicy verify "$ROOT/rust-replay.json"
echo "=== 2c. Rust hdfs storagepolicies CLI check ==="
HDFS_BIN="${HDFS_BIN:-$REPO/target/debug/hdfs}"
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" storagepolicies -listPolicies | grep -q "BlockStoragePolicy{HOT:7"
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" storagepolicies -getStoragePolicy -path /d1 | grep -q "BlockStoragePolicy{COLD:2"
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" storagepolicies -getStoragePolicy -path /adm | grep -q "is unspecified"
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" storagepolicies -setStoragePolicy -path /adm -policy WARM | grep -q "Set storage policy WARM on /adm"
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" storagepolicies -getStoragePolicy -path /adm | grep -q "BlockStoragePolicy{WARM:5"
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" storagepolicies -unsetStoragePolicy -path /adm | grep -q "Unset storage policy from /adm"
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" storagepolicies -getStoragePolicy -path /adm | grep -q "is unspecified"
echo "PASS: Rust hdfs storagepolicies CLI"
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffStoragePolicy save-namespace 127.0.0.1:24720
stop_all

echo "=== 3. Cross-read: Java 3.5.0 fsimage -> Rust NN ==="
write_conf "$ROOT/cross-r-conf" "$ROOT/cross-r-nn" "[DISK]file://$ROOT/java-dn1" "$ROOT/java-tmp" 24620 24670 24666 24664 24667
mkdir -p "$ROOT/cross-r-nn/current"
JAVA_IMG="$(ls -1 "$ROOT/java-nn/current"/fsimage_[0-9]* | grep -v md5 | sort | tail -1)"
cp "$ROOT/java-nn/current/VERSION" "$ROOT/cross-r-nn/current/"
cp "$JAVA_IMG" "$JAVA_IMG.md5" "$ROOT/cross-r-nn/current/"
cp "$ROOT/java-nn/current/seen_txid" "$ROOT/cross-r-nn/current/"
seed_jn_version "$ROOT/cross-r-nn/current/VERSION" "$ROOT/cross-r-jn/current/VERSION"
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/cross-r-conf/core-site.xml" --hdfs-site "$ROOT/cross-r-conf/hdfs-site.xml" --journal "$ROOT/cross-r-jn" >"$ROOT/rust-logs/cross-r-nn.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24620
java "${JOPTS[@]}" -cp "$ROOT/cross-r-conf:$ROOT/classes:$CP" DiffStoragePolicy activate 127.0.0.1:24620
java "${JOPTS[@]}" -cp "$ROOT/cross-r-conf:$ROOT/classes:$CP" DiffStoragePolicy verify "$ROOT/rust-from-java.json"
stop_all

echo "=== 4. Cross-read: Rust fsimage -> Java 3.5.0 NN ==="
write_conf "$ROOT/cross-j-conf" "$ROOT/cross-j-nn" "[DISK]file://$ROOT/rust-dn1" "$ROOT/rust-tmp" 24820 24870 24866 24864 24867
sed -i 's|<name>dfs.namenode.safemode.threshold-pct</name><value>0</value>|<name>dfs.namenode.safemode.threshold-pct</name><value>0.5</value>|' "$ROOT/cross-j-conf/hdfs-site.xml"
mkdir -p "$ROOT/cross-j-nn/current"
RUST_IMG="$(ls -1 "$ROOT/rust-nn/current"/fsimage_[0-9]* | grep -v md5 | sort | tail -1)"
cp "$ROOT/rust-nn/current/VERSION" "$ROOT/cross-j-nn/current/"
cp "$RUST_IMG" "$RUST_IMG.md5" "$ROOT/cross-j-nn/current/"
RUST_TXID="$(basename "$RUST_IMG" | sed 's/fsimage_0*//')"
echo "${RUST_TXID:-1}" > "$ROOT/cross-j-nn/current/seen_txid"
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$ROOT/classes:$CP" DiffStoragePolicy run-java-nn unused >"$ROOT/java-logs/cross-j-nn.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24820
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$CP" org.apache.hadoop.hdfs.server.datanode.DataNode >"$ROOT/java-logs/cross-j-dn.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$ROOT/classes:$CP" DiffStoragePolicy wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$ROOT/classes:$CP" DiffStoragePolicy verify "$ROOT/java-from-rust.json"
stop_all

echo "=== 5. Comparing all outputs ==="
python3 - "$ROOT" <<'PY'
import json, sys, difflib
root = sys.argv[1]
j_main = json.load(open(f"{root}/java-main.json"))
r_main = json.load(open(f"{root}/rust-main.json"))
r_replay = json.load(open(f"{root}/rust-replay.json"))["state"]
r_from_j = json.load(open(f"{root}/rust-from-java.json"))["state"]
j_from_r = json.load(open(f"{root}/java-from-rust.json"))["state"]

def norm_webhdfs_body(b):
    try:
        return json.loads(b)
    except Exception:
        return b

def norm(v):
    if isinstance(v, dict):
        out = {}
        for k, val in v.items():
            if k == "body" and isinstance(val, str):
                out[k] = norm_webhdfs_body(val)
            else:
                out[k] = norm(val)
        return out
    if isinstance(v, list):
        return [norm(x) for x in v]
    return v

j_main = norm(j_main)
r_main = norm(r_main)
j_state = j_main["state"]

checks = [
    ("main (Java vs Rust)", j_main, r_main),
    ("edit-log replay (Java vs Rust restart)", j_state, r_replay),
    ("cross-load Java fsimage -> Rust NN", j_state, r_from_j),
    ("cross-load Rust fsimage -> Java NN", j_state, j_from_r),
]
fails = 0
for label, exp, got in checks:
    if exp == got:
        print(f"PASS: {label}")
    else:
        fails += 1
        print(f"FAIL: {label}")
        e_lines = json.dumps(exp, indent=2, sort_keys=True).splitlines()
        g_lines = json.dumps(got, indent=2, sort_keys=True).splitlines()
        for line in difflib.unified_diff(e_lines, g_lines, fromfile="java", tofile="rust", lineterm=""):
            print("  ", line)
sys.exit(1 if fails else 0)
PY
