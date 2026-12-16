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
grep -E '^(EVENT|RESULT|STATE|RPC|JMX|RESOURCE|LEASE|ha )' "$ROOT/out.txt" >"$ROOT/java.txt"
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

# HealthMonitor.doHealthChecks against the Rust HA service.
cargo build -p hdfs-namenode --bin hdfs-namenode
BIN="$REPO/target/debug/hdfs-namenode"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/HealthProbe.java"
"$BIN" --health >"$ROOT/healthy.out" 2>"$ROOT/healthy.err" &
healthy_pid=$!
"$BIN" --health-unhealthy >"$ROOT/unhealthy.out" 2>"$ROOT/unhealthy.err" &
unhealthy_pid=$!
cleanup() {
  kill "$healthy_pid" "$unhealthy_pid" 2>/dev/null || true
  wait "$healthy_pid" "$unhealthy_pid" 2>/dev/null || true
}
trap cleanup EXIT
healthy_port=""
unhealthy_port=""
for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do
  healthy_port="$(sed -n 's/^ha-health-port //p' "$ROOT/healthy.out" | head -1)"
  unhealthy_port="$(sed -n 's/^ha-health-port //p' "$ROOT/unhealthy.out" | head -1)"
  if [[ -n "$healthy_port" && -n "$unhealthy_port" ]]; then
    break
  fi
  sleep 0.25
done
if [[ -z "$healthy_port" || -z "$unhealthy_port" ]]; then
  echo "ha health listen failed" >&2
  exit 1
fi
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.HealthProbe \
  127.0.0.1 "$healthy_port" >"$ROOT/health-ok.txt"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.HealthProbe \
  127.0.0.1 "$unhealthy_port" >"$ROOT/health-bad.txt"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.HealthProbe \
  127.0.0.1 "$healthy_port" noSuchMethod >"$ROOT/health-dead.txt"
grep -qx 'HEALTH HEALTHY' "$ROOT/health-ok.txt"
grep -qx 'HEALTH UNHEALTHY' "$ROOT/health-bad.txt"
grep -qx 'HEALTH NOT_RESPONDING' "$ROOT/health-dead.txt"
echo "PASS ha-health"
cleanup
trap - EXIT
echo "PASS ha"
