#!/bin/bash
# A local NameNode and the Rust client namesystem run the same calls.
# Their STATE lines must match. Does not dial the live cluster and does not
# run the hdfs CLI.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/client-state.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/ClientState.java"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.ClientState \
  "$ROOT/nn" >"$ROOT/out.txt" 2>"$ROOT/java.err"
grep '^STATE ' "$ROOT/out.txt" >"$ROOT/java.txt"
cd "$REPO"
HDFS_CLIENT_JAVA="$ROOT/java.txt" \
  cargo test -p hdfs-namenode --lib client::tests::client_protocol_matches_java -- --exact --nocapture
lines="$(grep -c '^STATE ' "$ROOT/java.txt")"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/ClientRandom.java"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.ClientRandom \
  "$ROOT/rand" >"$ROOT/random.txt" 2>"$ROOT/random.err"
grep -E '^(EVENT|RESULT|STATE|client )' "$ROOT/random.txt" >"$ROOT/random-clean.txt"
HDFS_CLIENT_RANDOM="$ROOT/random-clean.txt" \
  cargo test -p hdfs-namenode --lib client::tests::client_random_matches_java -- --exact --nocapture
steps="$(grep -E '^client steps=' "$ROOT/random-clean.txt" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#client coverage }")
done < <(grep '^client coverage ' "$ROOT/random-clean.txt")
echo "client lines=${lines:-0}"
echo "client steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" client --lines "${lines:-0}" --steps "${steps:-0}" "${coverage[@]}"
echo "PASS client"
