#!/bin/bash
# Java HealthMonitor and ZKFC against the merged Rust standby.
# The Java NameNode stays active and keeps its epoch.
# Does not dial the live cluster and does not run the hdfs CLI.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/standby-ha.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/MergeHa.java"
cd "$REPO"
cargo build -p hdfs-namenode --bin hdfs-namenode
BIN="$REPO/target/debug/hdfs-namenode"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.MergeHa \
  "$ROOT/nn" "$ROOT/ready" "$ROOT/rust-up" >"$ROOT/java.out" 2>"$ROOT/java.err" &
java_pid=$!
cleanup() {
  if [[ -n "${rust_pid:-}" ]]; then
    kill -TERM "$rust_pid" 2>/dev/null || true
    wait "$rust_pid" 2>/dev/null || true
  fi
  kill "$java_pid" 2>/dev/null || true
  wait "$java_pid" 2>/dev/null || true
}
trap cleanup EXIT
for _ in $(seq 1 600); do
  if [[ -f "$ROOT/ready" ]]; then
    break
  fi
  if ! kill -0 "$java_pid" 2>/dev/null; then
    echo "merge walk exited before ready" >&2
    tail -n 40 "$ROOT/java.err" >&2 || true
    exit 1
  fi
  sleep 0.1
done
cat > "$ROOT/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>$ROOT/nn/name3</value></property>
  <property><name>dfs.namenode.shared.edits.dir</name><value>qjournal://127.0.0.1:18691/stns</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:18961</value></property>
  <property><name>dfs.ha.tail-edits.period</name><value>1</value></property>
  <property><name>dfs.ha.tail-edits.in-progress</name><value>true</value></property>
  <property><name>dfs.namenode.checkpoint.period</name><value>3600</value></property>
  <property><name>dfs.namenode.checkpoint.txns</name><value>1000000</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:19962</value></property>
</configuration>
XML
"$BIN" --standby --follow --allow-xml --no-drop-in --hdfs-site "$ROOT/hdfs-site.xml" \
  >"$ROOT/rust.out" 2>"$ROOT/rust.err" &
rust_pid=$!
for _ in $(seq 1 100); do
  if grep -q '^ha-rpc-port ' "$ROOT/rust.out"; then
    break
  fi
  if ! kill -0 "$rust_pid" 2>/dev/null; then
    echo "rust standby exited" >&2
    cat "$ROOT/rust.err" >&2 || true
    exit 1
  fi
  sleep 0.1
done
touch "$ROOT/rust-up"
java_status=0
wait "$java_pid" || java_status=$?
if [[ "$java_status" != "0" ]]; then
  echo "merge walk failed" >&2
  tail -n 60 "$ROOT/java.err" >&2 || true
  cat "$ROOT/rust.err" >&2 || true
  exit "$java_status"
fi
rss="$(awk '/^VmHWM:/ {print $2}' /proc/$rust_pid/status)"
echo "merge rss=${rss:-0}"
kill -TERM "$rust_pid" 2>/dev/null || true
wait "$rust_pid" 2>/dev/null || true
rust_pid=""
steps="$(grep -E '^merge steps=' "$ROOT/java.out" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#merge coverage }")
done < <(grep '^merge coverage ' "$ROOT/java.out")
echo "merge steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" merge --steps "${steps:-0}" "${coverage[@]}"
echo "PASS merge"
trap - EXIT
