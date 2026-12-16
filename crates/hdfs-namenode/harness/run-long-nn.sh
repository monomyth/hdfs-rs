#!/bin/bash
# Two local NameNodes share one JournalNode. The standby tails, then the
# next active still sees a delete. Rust prints the same lines. Does not dial
# the live cluster and does not run the hdfs CLI. ZooKeeper and the failover
# controllers stay in Java.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/long-nn.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/LongRandom.java"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.LongRandom \
  "$ROOT/nn" >"$ROOT/out.txt" 2>"$ROOT/java.err"
grep -E '^(EVENT|RESULT|STATE|long )' "$ROOT/out.txt" >"$ROOT/java.txt"
cd "$REPO"
HDFS_LONG_JAVA="$ROOT/java.txt" \
  cargo test -p hdfs-namenode --lib longnn::tests::long_random_matches_java -- --exact --nocapture
steps="$(grep -E '^long steps=' "$ROOT/java.txt" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#long coverage }")
done < <(grep '^long coverage ' "$ROOT/java.txt")
echo "long steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" long --steps "${steps:-0}" "${coverage[@]}"
echo "PASS long"
