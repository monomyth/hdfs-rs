#!/bin/bash
# A local NameNode and the Rust HA model run the same transitions.
# Their STATE lines must match. Does not dial the live cluster and does not
# run the hdfs CLI. ZooKeeper and the failover controllers stay in Java.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/ha-state.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/HaRandom.java"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.HaRandom \
  "$ROOT/nn" >"$ROOT/out.txt" 2>"$ROOT/java.err"
grep -E '^(EVENT|RESULT|STATE|ha )' "$ROOT/out.txt" >"$ROOT/java.txt"
cd "$REPO"
HDFS_HA_JAVA="$ROOT/java.txt" \
  cargo test -p hdfs-namenode --lib hajmx::tests::ha_random_matches_java -- --exact --nocapture
steps="$(grep -E '^ha steps=' "$ROOT/java.txt" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#ha coverage }")
done < <(grep '^ha coverage ' "$ROOT/java.txt")
echo "ha steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" ha --steps "${steps:-0}" "${coverage[@]}"
echo "PASS ha"
