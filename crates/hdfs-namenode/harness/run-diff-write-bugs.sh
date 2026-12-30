#!/bin/bash
# Side-by-side harness for Java-client writes to the Rust DataNode:
# repeated hsync with no new data, 130,000-byte writes into a file whose block
# size is larger than the DataNode's dfs.blocksize, and append to a
# snapshotted file. Runs DiffWriteBugs.java against a Java 3.5.0 cluster and a
# Rust hdfs-namenode + hdfs-datanode cluster, then compares the client output.
#
# usage: run-diff-write-bugs.sh [ROOT]
#   REPL=3            replicas per file and DataNodes per cluster (default 1)
#   NATIVE_LAYOUT=1   pre-create blocks/ and rbw/ so the Rust DataNode uses the
#                     legacy native layout instead of the Java layout
#   DFS_BLOCKSIZE     cluster dfs.blocksize (default 65536, smaller than the
#                     262144-byte file block size used by the scenarios)
#
# The snapshot-append block layout is a known difference and is reported, not
# counted: Rust starts a new block when the last block is in a snapshot.
set -eu
BLOCK_TOKENS=true
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_JARS="${HADOOP_JARS:-/workspace/se116/jars}"
if [ ! -d "$HADOOP_JARS/hdfs" ] && [ -n "${HADOOP_HOME:-}" ] && [ -d "$HADOOP_HOME/share/hadoop/hdfs" ]; then
  HADOOP_JARS="$HADOOP_HOME/share/hadoop"
fi
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/diff-write-bugs.XXXXXX)}"; REPL="${REPL:-1}"
export JAVA_HOME HADOOP_USER_NAME=hdfs
export PATH="$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
mkdir -p "$ROOT"/{classes,java-conf,java-nn,java-tmp,java-logs,rust-conf,rust-nn,rust-jn,rust-tmp,rust-logs}
CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffBenchFindings.java" "$HERE/DiffWriteBugs.java"
cd "$REPO"
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  cargo build -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode
fi
TARGET_DIR="${CARGO_TARGET_DIR:-$REPO/target}"
case "$TARGET_DIR" in /*) ;; *) TARGET_DIR="$REPO/$TARGET_DIR";; esac
NN_BIN=${NN_BIN:-$TARGET_DIR/debug/hdfs-namenode}
DN_BIN=${DN_BIN:-$TARGET_DIR/debug/hdfs-datanode}
PIDS=()
stop_all() { for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done; wait "${PIDS[@]:-}" 2>/dev/null || true; PIDS=(); }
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
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>dfs.namenode.acls.enabled</name><value>true</value></property>
  <property><name>dfs.block.access.token.enable</name><value>$BLOCK_TOKENS</value></property>
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
    <property><name>dfs.namenode.fs-limits.min-block-size</name><value>65536</value></property>
  <property><name>dfs.blocksize</name><value>${DFS_BLOCKSIZE:-65536}</value></property>
</configuration>
XML
}
dn_conf() { # side i portprefix
  local side=$1 i=$2 base=$3
  local d="$ROOT/$side-dn$i"; mkdir -p "$d" "$ROOT/$side-conf-dn$i"
  if [ "$side" = rust ] && [ "${NATIVE_LAYOUT:-0}" = 1 ]; then mkdir -p "$d/blocks" "$d/rbw"; fi
  python3 - "$ROOT/$side-conf/hdfs-site.xml" "$ROOT/$side-conf-dn$i/hdfs-site.xml" "$ROOT/$side-dn" "$d" "$(( (i-1)*10 ))" <<'PY2'
import sys
src, dst, olddir, newdir, off = sys.argv[1:]
off = int(off)
t = open(src).read().replace(olddir + "<", newdir + "<")
for port in ("66", "64", "67"):
    pass
import re
def bump(m):
    v = int(m.group(2))
    if m.group(1).startswith("dfs.datanode."):
        v += off
    return "<name>%s</name><value>127.0.0.1:%d</value>" % (m.group(1), v)
t = re.sub(r"<name>(dfs\.[^<]+)</name><value>127\.0\.0\.1:(\d+)</value>", lambda m: m.group(0) if "namenode" in m.group(0) else bump(m), t)
open(dst, "w").write(t)
PY2
  cp "$ROOT/$side-conf/core-site.xml" "$ROOT/$side-conf-dn$i/"
}
for c in java-conf rust-conf; do mkdir -p $ROOT/$c; cat > $ROOT/$c/log4j.properties <<'L4J'
log4j.rootLogger=WARN, console
log4j.logger.org.apache.hadoop.hdfs.DFSClient=DEBUG
log4j.logger.org.apache.hadoop.hdfs.DataStreamer=DEBUG
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.target=System.err
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{ISO8601} %p %c{1}: %m%n
L4J
done
echo "=== Java ==="
write_conf "$ROOT/java-conf" "$ROOT/java-nn" "$ROOT/java-dn" "$ROOT/java-tmp" 25320 25370 25366 25364 25367
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-wb-java >"$ROOT/java-logs/format.log" 2>&1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffBenchFindings run-java-nn unused >"$ROOT/java-logs/nn.log" 2>&1 &
PIDS+=($!)
wait_port 25320; wait_port 25370
for i in $(seq 1 $REPL); do
  dn_conf java $i 253
  java "${JOPTS[@]}" -cp "$ROOT/java-conf-dn$i:$CP" org.apache.hadoop.hdfs.server.datanode.DataNode >"$ROOT/java-logs/dn$i.log" 2>&1 &
  PIDS+=($!)
done
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffBenchFindings wait-dn $REPL
timeout 240 java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffWriteBugs "$ROOT/java-conf" $REPL j >"$ROOT/java-client.log" 2>&1 || echo "java client exit $?"
cat "$ROOT/java-client.log"
stop_all

echo "=== Rust ==="
write_conf "$ROOT/rust-conf" "$ROOT/rust-nn" "$ROOT/rust-dn" "$ROOT/rust-tmp" 25420 25470 25466 25464 25467
printf '127.0.0.1\nlocalhost\n' > "$ROOT/rust-conf/hosts"
sed -i "s|</configuration>|  <property><name>dfs.hosts</name><value>$ROOT/rust-conf/hosts</value></property>\n</configuration>|" "$ROOT/rust-conf/hdfs-site.xml"
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-wb-rust >"$ROOT/rust-logs/format.log" 2>&1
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
wait_port 25420
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffBenchFindings save-standby 127.0.0.1:25420
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffBenchFindings activate 127.0.0.1:25420
wait_port 25470
for i in $(seq 1 $REPL); do
  dn_conf rust $i 254
  RUST_LOG=${RUST_LOG:-debug} HDFS_RS_NEW_DATANODE=${LAYOUT_FLAG:-1} HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf-dn$i/core-site.xml" --hdfs-site "$ROOT/rust-conf-dn$i/hdfs-site.xml" >"$ROOT/rust-logs/dn$i.log" 2>&1 &
  PIDS+=($!)
done
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffBenchFindings wait-dn $REPL
timeout 240 java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffWriteBugs "$ROOT/rust-conf" $REPL r >"$ROOT/rust-client.log" 2>&1 || echo "rust client exit $?"
cat "$ROOT/rust-client.log"
stop_all

# Compare. Stack traces and the known snapshot-append layout difference are
# normalized away; everything else must match.
# "partial read while open" reads a file that is still open for writing. That
# is the open-file read path, not a write; it is printed but not compared.
norm() {
  grep -vE '^[0-9]{4}-[0-9]{2}-[0-9]{2} |^\s+(at |\.\.\. [0-9]+ more)' "$1" | grep -v '^partial read while open:' | sed -E 's/^(snap append blocks=)\[[^]]*\]/\1[known-difference]/'
}
norm "$ROOT/java-client.log" > "$ROOT/java.norm"
norm "$ROOT/rust-client.log" > "$ROOT/rust.norm"
echo "=== Read while open (not compared) ==="
grep -h '^partial read while open:' "$ROOT/java-client.log" | sed 's/^/java: /' || true
grep -h '^partial read while open:' "$ROOT/rust-client.log" | sed 's/^/rust: /' || true
echo "=== Snapshot append (known difference, not counted) ==="
grep -h '^snap append' "$ROOT/java-client.log" | sed 's/^/java: /' || true
grep -h '^snap append' "$ROOT/rust-client.log" | sed 's/^/rust: /' || true
if grep -q 'FAIL' "$ROOT/rust.norm"; then
  echo "Rust client output reports a failure"
fi
if diff -u "$ROOT/java.norm" "$ROOT/rust.norm" > "$ROOT/diff.txt"; then
  if grep -q 'FAIL' "$ROOT/rust.norm" "$ROOT/java.norm"; then
    echo "outputs match but contain failures"
    exit 1
  fi
  echo "0 differences (replicas=$REPL native_layout=${NATIVE_LAYOUT:-0})"
else
  cat "$ROOT/diff.txt"
  echo "$(grep -cE '^[+-][^+-]' "$ROOT/diff.txt") differing lines"
  exit 1
fi
