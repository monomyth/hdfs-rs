#!/bin/bash
# Local HA cluster: Rust NameNodes, Rust ZKFC, Java ZooKeeper.
# Does not dial the live cluster.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/zkfc-local-ha.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
cd "$REPO"
cargo build -p hdfs-namenode --bin hdfs-namenode -p hdfs-zkfc --bin hdfs-zkfc
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/ZkfcLocalHa.java"
if ! java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.ZkfcLocalHa \
  "$ROOT" "$REPO/target/debug/hdfs-namenode" "$REPO/target/debug/hdfs-zkfc" \
  >"$ROOT/out.txt" 2>"$ROOT/err.txt"; then
  tail -n 80 "$ROOT/err.txt" >&2 || true
  tail -n 40 "$ROOT/nn1.log" >&2 || true
  tail -n 40 "$ROOT/nn2.log" >&2 || true
  tail -n 40 "$ROOT/zkfc-nn1.log" >&2 || true
  tail -n 40 "$ROOT/zkfc-nn2.log" >&2 || true
  cat "$ROOT/out.txt" >&2 || true
  exit 1
fi
cat "$ROOT/out.txt"
grep -qx 'zkfc local-ha=ok' "$ROOT/out.txt"
echo "PASS zkfc-local-ha root=$ROOT"
