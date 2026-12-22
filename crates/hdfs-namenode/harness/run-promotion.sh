#!/bin/bash
# Repeated failovers of two running Rust NameNodes. Java ZKFC and ZooKeeper
# elect the active. Does not dial the live cluster.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/promotion.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
cd "$REPO"
cargo build -p hdfs-namenode --bin hdfs-namenode
BIN="$REPO/target/debug/hdfs-namenode"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/PromotionFailover.java"
if ! java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.PromotionFailover \
  "$ROOT" "$BIN" >"$ROOT/out.txt" 2>"$ROOT/err.txt"; then
  tail -n 80 "$ROOT/err.txt" >&2 || true
  tail -n 40 "$ROOT/nn1.log" >&2 || true
  tail -n 40 "$ROOT/nn2.log" >&2 || true
  tail -n 40 "$ROOT/zkfc-nn1.log" >&2 || true
  tail -n 40 "$ROOT/zkfc-nn2.log" >&2 || true
  exit 1
fi
grep '^promo ' "$ROOT/out.txt"
grep -qx 'promo unclosed=1' "$ROOT/out.txt"
steps="$(grep -E '^promo steps=' "$ROOT/out.txt" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#promo coverage }")
done < <(grep '^promo coverage ' "$ROOT/out.txt")
echo "promo steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" promotion --steps "${steps:-0}" "${coverage[@]}"
echo "PASS promotion"
