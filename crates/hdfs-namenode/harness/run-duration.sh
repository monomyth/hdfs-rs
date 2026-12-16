#!/bin/bash
# Java Configuration.getTimeDuration and the Rust parser print the same cases.
# Does not dial the live cluster and does not run the hdfs CLI.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/duration.XXXXXX)}"
export JAVA_HOME HADOOP_HOME
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DurationCases.java"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.conf.DurationCases >"$ROOT/java.txt"
cd "$REPO"
HDFS_DURATION_JAVA="$ROOT/java.txt" \
  cargo test -p hdfs-namenode --lib duration::tests::matches_the_pinned_configuration_cases -- --exact --nocapture
cases="$(grep -c '^duration ' "$ROOT/java.txt")"
echo "duration cases=${cases:-0}"
python3 "$REPO/verify/gate-check.py" duration --tests "${cases:-0}"
echo "PASS duration"
