#!/bin/bash
# Java and the Rust NameNode process run the same 20-seed walk.
# Lines must match. Does not dial the live cluster.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/process-state.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/ProcessRandom.java"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.ProcessRandom \
  "$ROOT/nn" >"$ROOT/java.txt" 2>"$ROOT/java.err"
grep -E '^(PROC |proc )' "$ROOT/java.txt" >"$ROOT/java-clean.txt"
cd "$REPO"
HDFS_PROCESS_JAVA="$ROOT/java-clean.txt" \
  cargo test -p hdfs-namenode --lib process::tests::process_random_matches_java -- --exact --nocapture
HDFS_PROCESS_NAME="$ROOT/nn/name" \
HDFS_PROCESS_JOURNAL="$ROOT/nn/edits/ns1" \
  cargo test -p hdfs-namenode --lib process::tests::process_server_covers_the_review -- --exact --nocapture
steps="$(grep -E '^proc steps=' "$ROOT/java-clean.txt" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#proc coverage }")
done < <(grep '^proc coverage ' "$ROOT/java-clean.txt")
echo "proc steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" process --steps "${steps:-0}" "${coverage[@]}"
echo "PASS process"
