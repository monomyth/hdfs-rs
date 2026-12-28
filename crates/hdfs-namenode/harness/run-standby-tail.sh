#!/bin/bash
# A Java standby and a Rust standby tail one local JournalNode.
# After every step their txid, file count, and checkpoint txid must match.
# The Rust process only reads the journal. It does not take an epoch.
# Does not dial the live cluster and does not run the hdfs CLI.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/standby-tail.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
mkdir -p "$ROOT"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/StandbyTail.java"
cd "$REPO"
cargo build -p hdfs-namenode --bin hdfs-namenode
BIN="$REPO/target/debug/hdfs-namenode"
java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.StandbyTail \
  "$ROOT/nn" "$ROOT/expect" "$ROOT/ack" "$ROOT/ready" "$ROOT/rust-up" \
  >"$ROOT/java.out" 2>"$ROOT/java.err" &
java_pid=$!
cleanup() {
  if [[ -n "${rust_pid:-}" ]]; then
    kill -TERM "$rust_pid" 2>/dev/null || true
    wait "$rust_pid" 2>/dev/null || true
  fi
  kill "$java_pid" 2>/dev/null || true
  wait "$java_pid" 2>/dev/null || true
}
trap cleanup EXIT
for _ in $(seq 1 600); do
  if [[ -f "$ROOT/ready" ]]; then
    break
  fi
  if ! kill -0 "$java_pid" 2>/dev/null; then
    echo "java standby walk exited before ready" >&2
    tail -n 40 "$ROOT/java.err" >&2 || true
    exit 1
  fi
  sleep 0.1
done
if [[ ! -f "$ROOT/ready" ]]; then
  echo "java standby walk did not become ready" >&2
  exit 1
fi
epoch_file="$ROOT/nn/edits/stns/current/last-promised-epoch"
if [[ ! -f "$epoch_file" ]]; then
  echo "journal has no last-promised-epoch" >&2
  exit 1
fi
cp "$epoch_file" "$ROOT/epoch-before"
cat > "$ROOT/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>$ROOT/nn/name3</value></property>
  <property><name>dfs.namenode.shared.edits.dir</name><value>qjournal://127.0.0.1:18689/stns</value></property>
  <property><name>dfs.ha.tail-edits.period</name><value>1</value></property>
  <property><name>dfs.ha.tail-edits.in-progress</name><value>true</value></property>
  <property><name>dfs.namenode.checkpoint.period</name><value>1</value></property>
  <property><name>dfs.namenode.checkpoint.txns</name><value>1</value></property>
  <property><name>dfs.namenode.checkpoint.check.period</name><value>1</value></property>
  <property><name>dfs.namenode.http-address</name><value>0.0.0.0:0</value></property>
</configuration>
XML
"$BIN" --standby --follow --allow-xml --no-drop-in --hdfs-site "$ROOT/hdfs-site.xml" \
  >"$ROOT/rust.out" 2>"$ROOT/rust.err" &
rust_pid=$!
port=""
for _ in $(seq 1 100); do
  port="$(sed -n 's/^standby-http-port //p' "$ROOT/rust.out" | head -1)"
  if [[ -n "$port" ]]; then
    break
  fi
  if ! kill -0 "$rust_pid" 2>/dev/null; then
    echo "rust standby exited during startup" >&2
    cat "$ROOT/rust.err" >&2 || true
    exit 1
  fi
  sleep 0.1
done
if [[ -z "$port" ]]; then
  echo "rust standby did not listen" >&2
  exit 1
fi
touch "$ROOT/rust-up"
python3 - "$port" "$ROOT/expect" "$ROOT/ack" "$java_pid" <<'PY'
import json, os, sys, time, urllib.request
port, expect, ack, java_pid = sys.argv[1:]
java_pid = int(java_pid)
url = f"http://127.0.0.1:{port}/jmx"

def alive():
    try:
        os.kill(java_pid, 0)
    except OSError:
        return False
    return True

def bean():
    with urllib.request.urlopen(url, timeout=2) as resp:
        body = json.load(resp)
    item = body["beans"][0]
    if item.get("State") != "standby":
        raise SystemExit(f"rust state is {item.get('State')}")
    return item

while alive() or os.path.exists(expect):
    if not os.path.exists(expect):
        time.sleep(0.05)
        continue
    text = open(expect).read().strip()
    fields = dict(part.split("=", 1) for part in text.split())
    deadline = time.time() + 25
    matched = False
    last_item = None
    last_err = None
    while time.time() < deadline:
        try:
            item = bean()
            last_item = item
            last_err = None
        except Exception as exc:
            last_err = exc
            time.sleep(0.1)
            continue
        if (str(item["LastAppliedTxId"]) == fields["txid"]
                and str(item["Files"]) == fields["files"]
                and str(item["LastCheckpointTxId"]) == fields["checkpoint"]):
            matched = True
            break
        time.sleep(0.1)
    if not matched:
        if last_item is not None:
            actual = (
                f"txid={last_item.get('LastAppliedTxId')} "
                f"files={last_item.get('Files')} "
                f"checkpoint={last_item.get('LastCheckpointTxId')} "
                f"state={last_item.get('State')}"
            )
        else:
            actual = f"unavailable ({last_err})"
        raise SystemExit(f"rust did not match {text} (rust last observed: {actual})")
    open(ack, "w").write("ok\n")
    while os.path.exists(expect) and (alive() or os.path.exists(expect)):
        time.sleep(0.05)
        if not os.path.exists(expect):
            break
PY
wait "$java_pid"
java_status=$?
if [[ "$java_status" != "0" ]]; then
  echo "java standby walk failed" >&2
  tail -n 50 "$ROOT/java.err" >&2 || true
  exit "$java_status"
fi
if ! cmp -s "$ROOT/epoch-before" "$epoch_file"; then
  echo "rust standby changed the journal epoch" >&2
  exit 1
fi
hwm="$(awk '/^VmHWM:/ {print $2}' /proc/$rust_pid/status)"
kill -TERM "$rust_pid" 2>/dev/null || true
wait "$rust_pid" 2>/dev/null || true
rust_pid=""
rss="$(sed -n 's/^standby rss=//p' "$ROOT/rust.out" | tail -1)"
echo "standby rss=${rss:-$hwm}"
steps="$(grep -E '^standby steps=' "$ROOT/java.out" | tail -1 | cut -d= -f2)"
coverage=()
while IFS= read -r row; do
  coverage+=(--coverage "${row#standby coverage }")
done < <(grep '^standby coverage ' "$ROOT/java.out")
echo "standby steps=${steps:-0}"
python3 "$REPO/verify/gate-check.py" standby --steps "${steps:-0}" "${coverage[@]}"
echo "PASS standby"
trap - EXIT
