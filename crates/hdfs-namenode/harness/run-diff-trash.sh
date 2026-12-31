#!/bin/bash
# Differential harness for HDFS trash (Java 3.5.0 vs Rust):
#   1. Runs DiffTrash against real Java 3.5.0 NN+DN, saves fsimage.
#   2. Runs DiffTrash against Rust hdfs-namenode+hdfs-datanode, restarts (edit replay), saves fsimage.
#   3. Cross-loads Java 3.5.0 fsimage (with INodeReferenceSection) into Rust NN and verifies.
#   4. Cross-loads Rust fsimage (with INodeReferenceSection) into Java 3.5.0 NN and verifies.
#   5. Diffs all JSON outputs against Java 3.5.0 ground truth (must be identical).
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_JARS="${HADOOP_JARS:-/tmp/hdp/hadoop-3.5.0/share/hadoop}"
if [ ! -d "$HADOOP_JARS/hdfs" ] && [ -n "${HADOOP_HOME:-}" ] && [ -d "$HADOOP_HOME/share/hadoop/hdfs" ]; then
  HADOOP_JARS="$HADOOP_HOME/share/hadoop"
fi
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/diff-trash.XXXXXX)}"
export JAVA_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$HOME/.rustup/toolchains/stable-x86_64-unknown-linux-gnu/bin:$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
ip link set lo up 2>/dev/null || true
rm -rf "$ROOT"
mkdir -p "$ROOT"/{classes,java-conf,java-nn,java-dn,java-tmp,java-logs,rust-conf,rust-nn,rust-jn,rust-dn,rust-tmp,rust-logs,cross-r-conf,cross-r-nn,cross-r-jn,cross-j-conf,cross-j-nn}

CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$HADOOP_JARS/client/*:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffTrash.java"

cd "$REPO"
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  cargo build -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode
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
  local conf_dir="$1" nn_dir="$2" dn_dir="$3" tmp_dir="$4" rpc_port="$5" http_port="$6" dn_port="$7" dn_http="$8" dn_ipc="$9"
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
  <property><name>fs.trash.interval</name><value>3</value></property>
  <property><name>fs.trash.checkpoint.interval</name><value>1</value></property>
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
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
  <property><name>dfs.hosts</name><value>$conf_dir/hosts</value></property>
</configuration>
XML
}

echo "=== 1. Java 3.5.0 cluster ==="
write_conf "$ROOT/java-conf" "$ROOT/java-nn" "$ROOT/java-dn" "$ROOT/java-tmp" 24320 24370 24366 24364 24367
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-diff-trash-java >"$ROOT/java-logs/format.log" 2>&1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffTrash run-java-nn unused >"$ROOT/java-logs/nn.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24320
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP" org.apache.hadoop.hdfs.server.datanode.DataNode >"$ROOT/java-logs/dn.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffTrash wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffTrash main "$ROOT/java-main.json"
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffTrash save-namespace 127.0.0.1:24320
stop_all

echo "=== 2. Rust cluster (live) ==="
write_conf "$ROOT/rust-conf" "$ROOT/rust-nn" "$ROOT/rust-dn" "$ROOT/rust-tmp" 24420 24470 24466 24464 24467
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-diff-trash-rust >"$ROOT/rust-logs/format.log" 2>&1
seed_jn_version "$ROOT/rust-nn/current/VERSION" "$ROOT/rust-jn/current/VERSION"
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" --journal "$ROOT/rust-jn" >"$ROOT/rust-logs/nn1.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24420
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffTrash activate 127.0.0.1:24420
HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" >"$ROOT/rust-logs/dn1.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffTrash wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffTrash main "$ROOT/rust-main.json"
stop_all

echo "=== 2b. Rust restart (edit-log replay check) + saveNamespace ==="
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" --journal "$ROOT/rust-jn" >"$ROOT/rust-logs/nn2.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24420
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffTrash activate 127.0.0.1:24420
HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" >"$ROOT/rust-logs/dn2.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffTrash wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffTrash verify "$ROOT/rust-replay.json"
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffTrash save-namespace 127.0.0.1:24420
stop_all

echo "=== 3. Cross-read: Java 3.5.0 fsimage -> Rust NN ==="
write_conf "$ROOT/cross-r-conf" "$ROOT/cross-r-nn" "$ROOT/java-dn" "$ROOT/java-tmp" 24320 24370 24366 24364 24367
mkdir -p "$ROOT/cross-r-nn/current"
JAVA_IMG="$(ls -1 "$ROOT/java-nn/current"/fsimage_[0-9]* | grep -v md5 | sort | tail -1)"
cp "$ROOT/java-nn/current/VERSION" "$ROOT/cross-r-nn/current/"
cp "$JAVA_IMG" "$JAVA_IMG.md5" "$ROOT/cross-r-nn/current/"
cp "$ROOT/java-nn/current/seen_txid" "$ROOT/cross-r-nn/current/"
seed_jn_version "$ROOT/cross-r-nn/current/VERSION" "$ROOT/cross-r-jn/current/VERSION"
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/cross-r-conf/core-site.xml" --hdfs-site "$ROOT/cross-r-conf/hdfs-site.xml" --journal "$ROOT/cross-r-jn" >"$ROOT/rust-logs/cross-r-nn.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24320
java "${JOPTS[@]}" -cp "$ROOT/cross-r-conf:$ROOT/classes:$CP" DiffTrash activate 127.0.0.1:24320
HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/cross-r-conf/core-site.xml" --hdfs-site "$ROOT/cross-r-conf/hdfs-site.xml" >"$ROOT/rust-logs/cross-r-dn.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/cross-r-conf:$ROOT/classes:$CP" DiffTrash wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/cross-r-conf:$ROOT/classes:$CP" DiffTrash verify "$ROOT/rust-from-java.json"
stop_all

echo "=== 4. Cross-read: Rust fsimage -> Java 3.5.0 NN ==="
write_conf "$ROOT/cross-j-conf" "$ROOT/cross-j-nn" "$ROOT/rust-dn" "$ROOT/rust-tmp" 24520 24570 24566 24564 24567
mkdir -p "$ROOT/cross-j-nn/current"
RUST_IMG="$(ls -1 "$ROOT/rust-nn/current"/fsimage_[0-9]* | grep -v md5 | sort | tail -1)"
cp "$ROOT/rust-nn/current/VERSION" "$ROOT/cross-j-nn/current/"
cp "$RUST_IMG" "$RUST_IMG.md5" "$ROOT/cross-j-nn/current/"
RUST_TXID="$(basename "$RUST_IMG" | sed 's/fsimage_0*//')"
echo "${RUST_TXID:-1}" > "$ROOT/cross-j-nn/current/seen_txid"
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$ROOT/classes:$CP" DiffTrash run-java-nn unused >"$ROOT/java-logs/cross-j-nn.log" 2>&1 &
PIDS+=($!)
wait_port 127.0.0.1 24520
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$CP" org.apache.hadoop.hdfs.server.datanode.DataNode >"$ROOT/java-logs/cross-j-dn.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$ROOT/classes:$CP" DiffTrash wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$ROOT/classes:$CP" DiffTrash verify "$ROOT/java-from-rust.json"
echo "=== 5. Comparing all outputs ==="
python3 - "$ROOT" <<'PY'
import json, sys, difflib
root = sys.argv[1]
j_main = json.load(open(f"{root}/java-main.json"))
r_main = json.load(open(f"{root}/rust-main.json"))
def tree_of(path):
    v = json.load(open(path))
    return v["tree"] if isinstance(v, dict) else v

def norm(v):
    # Ports differ by harness design. Java RPC exception messages carry the
    # server stack trace, so FsShell keeps only the first line and drops the
    # ". Consider using -skipTrash option" suffix that follows the stack.
    if isinstance(v, str):
        v = v.replace(":24320", ":PORT").replace(":24420", ":PORT")
        if "Permission denied" in v:
            v = v.replace(". Consider using -skipTrash option", "")
        return v
    if isinstance(v, list):
        return [norm(x) for x in v]
    if isinstance(v, dict):
        return {k: norm(x) for k, x in v.items()}
    return v

r_replay = tree_of(f"{root}/rust-replay.json")
r_from_j = tree_of(f"{root}/rust-from-java.json")
j_from_r = tree_of(f"{root}/java-from-rust.json")
j_main = norm(j_main)
r_main = norm(r_main)
r_replay = norm(r_replay)
r_from_j = norm(r_from_j)
j_from_r = norm(j_from_r)
ok = True
for name, a, b in [
    ("java-main vs rust-main", j_main, r_main),
    ("java-verify vs rust-replay", j_main["final_tree"], r_replay),
    ("java-verify vs rust-from-java", j_main["final_tree"], r_from_j),
    ("java-verify vs java-from-rust", j_main["final_tree"], j_from_r),
]:
    sa = json.dumps(a, indent=2, sort_keys=True).splitlines()
    sb = json.dumps(b, indent=2, sort_keys=True).splitlines()
    if sa != sb:
        ok = False
        print(f"DIFF in {name}:")
        for line in difflib.unified_diff(sa, sb, fromfile="java", tofile="actual", lineterm=""):
            print(line)
    else:
        print(f"PASS {name}")
sys.exit(0 if ok else 1)
PY
