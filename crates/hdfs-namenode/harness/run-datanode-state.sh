#!/bin/bash
# A local NameNode and the Rust block manager run the same DataNode protocol
# sequence. Their STATE lines must match. Does not dial the live cluster.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/datanode-state.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" \
  "$HERE/SeedBlocks.java" \
  "$HERE/DnState.java"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.blockmanagement.DnState \
  "$ROOT/nn" >"$ROOT/out.txt" 2>"$ROOT/java.err"
grep '^STATE ' "$ROOT/out.txt" >"$ROOT/java.txt"
cd "$REPO"
HDFS_DN_JAVA="$ROOT/java.txt" \
  cargo test -p hdfs-namenode --lib blockmap::tests::datanode_protocol_matches_java -- --exact --nocapture
lines="$(grep -c '^STATE ' "$ROOT/java.txt")"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.blockmanagement.DnState \
  "$ROOT/rand" random >"$ROOT/random.txt" 2>"$ROOT/random.err"
HDFS_DN_RANDOM="$ROOT/random.txt" \
  cargo test -p hdfs-namenode --lib blockmap::tests::random_sequence_matches_java -- --exact --nocapture
steps="$(grep -E '^random steps=' "$ROOT/random.txt" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#coverage }")
done < <(grep '^coverage ' "$ROOT/random.txt")
echo "datanode lines=${lines:-0}"
echo "random steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" datanode --lines "${lines:-0}" --steps "${steps:-0}" "${coverage[@]}"
echo "PASS datanode"
