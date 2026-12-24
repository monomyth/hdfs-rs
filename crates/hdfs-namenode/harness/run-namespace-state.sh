#!/bin/bash
# Java loads one edit log and saves an fsimage. Rust replays that log onto
# the same formatted image and saves its own. The loaded namespaces are
# compared field by field, then the Rust image is saved and loaded again.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/namespace-state.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/StateLog.java"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.StateLog \
  edits "$ROOT/edits"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.StateLog \
  load "$ROOT/edits" "$ROOT/nn" "$ROOT/java.fsimage"
cd "$REPO"
HDFS_STATE_EDITS="$ROOT/edits" \
  HDFS_STATE_JAVA="$ROOT/java.fsimage" \
  HDFS_STATE_BASE="$ROOT/nn/current/fsimage_0000000000000000000" \
  HDFS_STATE_REPORT="$ROOT/report.txt" \
  cargo test -p hdfs-namenode --lib statecheck::tests::namespace_state_gate -- --exact --nocapture
fields="$(sed -n 's/^namespace fields=\([0-9]*\).*/\1/p' "$ROOT/report.txt")"
echo "namespace fields=${fields:-0}"
python3 "$REPO/verify/gate-check.py" namespace --fields "${fields:-0}"
echo "PASS namespace"
"$HERE/run-datanode-state.sh" "$ROOT/datanode"
"$HERE/run-client-state.sh" "$ROOT/client"
"$HERE/run-ha-state.sh" "$ROOT/ha"
"$HERE/run-long-nn.sh" "$ROOT/long"
"$HERE/run-standby-tail.sh" "$ROOT/standby"
"$HERE/run-duration.sh" "$ROOT/duration"
"$HERE/run-standby-ha.sh" "$ROOT/merge"
"$HERE/run-process-state.sh" "$ROOT/process"
"$HERE/run-promotion.sh" "$ROOT/promotion"
"$HERE/run-liveness-state.sh" "$ROOT/liveness"
cargo test -p hdfs-namenode --lib lease_and_block_recovery_end_to_end -- --exact --nocapture
cargo test -p hdfs-namenode --lib replication_and_decommission_end_to_end -- --exact --nocapture
