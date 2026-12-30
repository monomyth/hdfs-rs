#!/bin/bash
# Side-by-side differential harness for Hadoop 3.5.0 vs Rust HDFS invalidation:
#   1. deleted file
#   2. excess replica after replication drop
#   3. corrupt replica (reportBadBlocks -> re-replicate -> invalidate corrupt)
#   4. append restamp + replication drop
#   5. stray replica written directly to dn1 via OP_WRITE_BLOCK
#
# Deterministic queued-invalidate races that Java cannot pause deterministically
# (stray id reallocated before heartbeat send, restamp during recovery while an
# invalidate is queued, stamp-0 non-wildcard) are covered by unit tests in
# hdfs-namenode (blockmap::tests::queued_invalidates_keep_queue_time_stamp_*)
# and hdfs-datanode (runtime::command_worker_tests::*).
#
# usage: run-diff-invalidate.sh [ROOT]
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_JARS="${HADOOP_JARS:-/workspace/se116/jars}"
if [ ! -d "$HADOOP_JARS/hdfs" ] && [ -n "${HADOOP_HOME:-}" ] && [ -d "$HADOOP_HOME/share/hadoop/hdfs" ]; then
  HADOOP_JARS="$HADOOP_HOME/share/hadoop"
fi
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/diff-invalidate.XXXXXX)}"
REPL=3
STRAY_ID=1073749999
STRAY_GS=1001
export JAVA_HOME HADOOP_USER_NAME=hdfs
export PATH="$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
mkdir -p "$ROOT"/{classes,java-conf,java-nn,java-tmp,java-logs,rust-conf,rust-nn,rust-jn,rust-tmp,rust-logs}
CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffBenchFindings.java" "$HERE/DiffInvalidate.java"
cd "$REPO"
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  cargo build -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode
fi
TARGET_DIR="${CARGO_TARGET_DIR:-$REPO/target}"
case "$TARGET_DIR" in /*) ;; *) TARGET_DIR="$REPO/$TARGET_DIR";; esac
NN_BIN=${NN_BIN:-$TARGET_DIR/debug/hdfs-namenode}
DN_BIN=${DN_BIN:-$TARGET_DIR/debug/hdfs-datanode}

PIDS=()
stop_all() {
  for p in "${PIDS[@]:-}"; do kill "$p" 2>/dev/null || true; done
  sleep 0.5
  for p in "${PIDS[@]:-}"; do kill -9 "$p" 2>/dev/null || true; done
  PIDS=()
}
trap stop_all EXIT

wait_port() { python3 -c '
import socket, sys, time
port=int(sys.argv[1]); d=time.time()+60
while time.time()<d:
    s=socket.socket()
    try:
        s.connect(("127.0.0.1",port)); sys.exit(0)
    except OSError: time.sleep(0.2)
sys.exit(1)' "$1"; }

write_conf() {
  local conf_dir="$1" nn_dir="$2" dn_dir="$3" tmp_dir="$4" rpc_port="$5" http_port="$6" dn_port="$7" dn_http="$8" dn_ipc="$9"
  mkdir -p "$conf_dir"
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
  <property><name>dfs.replication</name><value>$REPL</value></property>
  <property><name>dfs.namenode.replication.min</name><value>1</value></property>
  <property><name>dfs.heartbeat.interval</name><value>1</value></property>
  <property><name>dfs.namenode.redundancy.interval.seconds</name><value>1</value></property>
  <property><name>dfs.blockreport.intervalMsec</name><value>2000</value></property>
  <property><name>dfs.blockreport.initialDelay</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>dfs.block.access.token.enable</name><value>false</value></property>
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
  <property><name>dfs.namenode.fs-limits.min-block-size</name><value>65536</value></property>
  <property><name>dfs.blocksize</name><value>65536</value></property>
</configuration>
XML
}

dn_conf() {
  local side=$1 i=$2
  local d="$ROOT/$side-dn$i"; mkdir -p "$d" "$ROOT/$side-conf-dn$i"
  python3 - "$ROOT/$side-conf/hdfs-site.xml" "$ROOT/$side-conf-dn$i/hdfs-site.xml" "$ROOT/$side-dn" "$d" "$(( (i-1)*10 ))" <<'PY2'
import re, sys
src, dst, olddir, newdir, off = sys.argv[1:]
off = int(off)
t = open(src).read().replace(olddir + "<", newdir + "<")
def bump(m):
    v = int(m.group(2))
    if m.group(1).startswith("dfs.datanode."):
        v += off
    return "<name>%s</name><value>127.0.0.1:%d</value>" % (m.group(1), v)
t = re.sub(r"<name>(dfs\.[^<]+)</name><value>127\.0\.0\.1:(\d+)</value>", lambda m: m.group(0) if "namenode" in m.group(0) else bump(m), t)
open(dst, "w").write(t)
PY2
  cp "$ROOT/$side-conf/core-site.xml" "$ROOT/$side-conf/log4j.properties" "$ROOT/$side-conf-dn$i/"
}

for c in java-conf rust-conf; do
  mkdir -p "$ROOT/$c"
  cat > "$ROOT/$c/log4j.properties" <<'L4J'
log4j.rootLogger=WARN, console
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.target=System.err
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{ISO8601} %p %c{1}: %m%n
L4J
done

echo "=== Java ==="
write_conf "$ROOT/java-conf" "$ROOT/java-nn" "$ROOT/java-dn" "$ROOT/java-tmp" 26320 26370 26366 26364 26367
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-inv-java >"$ROOT/java-logs/format.log" 2>&1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffBenchFindings run-java-nn unused >"$ROOT/java-logs/nn.log" 2>&1 &
PIDS+=($!)
wait_port 26320; wait_port 26370
for i in 1 2 3; do
  dn_conf java $i
  java "${JOPTS[@]}" -cp "$ROOT/java-conf-dn$i:$CP" org.apache.hadoop.hdfs.server.datanode.DataNode >"$ROOT/java-logs/dn$i.log" 2>&1 &
  PIDS+=($!)
done
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffBenchFindings wait-dn $REPL
timeout 180 java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffInvalidate "$ROOT/java-conf" "$ROOT/java-dn1" "$ROOT/java-dn2" "$ROOT/java-dn3" 26366 "$STRAY_ID" "$STRAY_GS" >"$ROOT/java.out" 2>"$ROOT/java.err"
cat "$ROOT/java.out"
stop_all

echo "=== Rust ==="
write_conf "$ROOT/rust-conf" "$ROOT/rust-nn" "$ROOT/rust-dn" "$ROOT/rust-tmp" 26420 26470 26466 26464 26467
printf '127.0.0.1\nlocalhost\n' > "$ROOT/rust-conf/hosts"
sed -i "s|</configuration>|  <property><name>dfs.hosts</name><value>$ROOT/rust-conf/hosts</value></property>\n</configuration>|" "$ROOT/rust-conf/hdfs-site.xml"
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-inv-rust >"$ROOT/rust-logs/format.log" 2>&1
python3 - "$ROOT/rust-nn/current/VERSION" "$ROOT/rust-jn/current/VERSION" <<'PY'
from pathlib import Path
import sys
src, dst = Path(sys.argv[1]), Path(sys.argv[2])
fields = dict(l.split("=",1) for l in src.read_text().splitlines() if "=" in l and not l.startswith("#"))
dst.parent.mkdir(parents=True, exist_ok=True)
dst.write_text("storageType=JOURNAL_NODE\n" + "".join(f"{k}={fields[k]}\n" for k in ("namespaceID","clusterID","cTime","layoutVersion")))
PY
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" --journal "$ROOT/rust-jn" >"$ROOT/rust-logs/nn.log" 2>&1 &
PIDS+=($!)
wait_port 26420
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffBenchFindings save-standby 127.0.0.1:26420
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffBenchFindings activate 127.0.0.1:26420
wait_port 26470
for i in 1 2 3; do
  dn_conf rust $i
  HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf-dn$i/core-site.xml" --hdfs-site "$ROOT/rust-conf-dn$i/hdfs-site.xml" >"$ROOT/rust-logs/dn$i.log" 2>&1 &
  PIDS+=($!)
done
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffBenchFindings wait-dn $REPL
timeout 180 java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffInvalidate "$ROOT/rust-conf" "$ROOT/rust-dn1" "$ROOT/rust-dn2" "$ROOT/rust-dn3" 26466 "$STRAY_ID" "$STRAY_GS" >"$ROOT/rust.out" 2>"$ROOT/rust.err"
cat "$ROOT/rust.out"
stop_all

echo "=== Comparing Java vs Rust ==="
if diff -u "$ROOT/java.out" "$ROOT/rust.out" > "$ROOT/diff.txt"; then
  if grep -q '=false' "$ROOT/rust.out"; then
    echo "outputs match but contain false"
    exit 1
  fi
  echo "DIFF: 0 differences (exact match)"
else
  cat "$ROOT/diff.txt"
  echo "$(grep -cE '^[+-][^+-]' "$ROOT/diff.txt") differing lines"
  exit 1
fi
