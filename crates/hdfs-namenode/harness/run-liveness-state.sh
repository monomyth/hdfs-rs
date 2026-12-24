#!/bin/bash
# Standby live-count and stale-storage walk. Does not dial the live cluster.
set -eu
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/liveness-state.XXXXXX)}"
mkdir -p "$ROOT"
cd "$REPO"
cargo test -p hdfs-namenode --lib liveness::tests -- --nocapture >"$ROOT/out.txt" 2>"$ROOT/err.txt"
steps="$(grep -E '^live steps=' "$ROOT/out.txt" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#live coverage }")
done < <(grep '^live coverage ' "$ROOT/out.txt")
echo "live steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" liveness --steps "${steps:-0}" "${coverage[@]}"
echo "PASS liveness"
