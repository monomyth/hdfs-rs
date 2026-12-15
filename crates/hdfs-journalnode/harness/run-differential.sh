#!/bin/bash
# Java 3.5.0 JournalNode beside the Rust JournalNode. Same QJournalProtocol
# sequences, then the same on-disk crash image (a zero-byte segment).
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/jn-differential.XXXXXX)}"
export JAVA_HOME HADOOP_HOME
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
export HADOOP_OPTS="${HADOOP_OPTS:-} -Djava.net.preferIPv4Stack=true"

JAVA_EDITS="$ROOT/java-edits"
RUST_EDITS="$ROOT/rust-edits"
CONF="$ROOT/java-conf"
mkdir -p "$JAVA_EDITS" "$RUST_EDITS" "$CONF"
cat > "$CONF/core-site.xml" <<'XML'
<?xml version="1.0"?>
<configuration>
  <property><name>hadoop.security.authentication</name><value>simple</value></property>
</configuration>
XML
cat > "$CONF/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.journalnode.edits.dir</name><value>$JAVA_EDITS</value></property>
  <property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:11030</value></property>
  <property><name>dfs.journalnode.http-address</name><value>127.0.0.1:11031</value></property>
</configuration>
XML
printf '%s\n' '{"dfs.journalnode.edits.dir":"'"$RUST_EDITS"'","dfs.journalnode.rpc-address":"127.0.0.1:12030","dfs.journalnode.http-address":"127.0.0.1:12031"}' > "$ROOT/rust.json"

cd "$REPO"
cargo build -p hdfs-journalnode
RUST_BIN="$REPO/target/debug/hdfs-journalnode"

JAVA_PID=""
RUST_PID=""
cleanup() {
  if [ -n "${JAVA_PID}" ]; then kill "$JAVA_PID" 2>/dev/null || true; fi
  if [ -n "${RUST_PID}" ]; then kill "$RUST_PID" 2>/dev/null || true; fi
  wait "$JAVA_PID" "$RUST_PID" 2>/dev/null || true
  JAVA_PID=""
  RUST_PID=""
}
trap cleanup EXIT

wait_ports() {
  python3 - <<'PY'
import socket, time, sys
deadline = time.time() + 40
while time.time() < deadline:
    ok = True
    for port in (11030, 12030):
        s = socket.socket()
        s.settimeout(0.2)
        try:
            s.connect(("127.0.0.1", port))
        except OSError:
            ok = False
        finally:
            s.close()
    if ok:
        sys.exit(0)
    time.sleep(0.2)
sys.exit(1)
PY
}

start_nodes() {
  cleanup
  export HADOOP_CONF_DIR="$CONF"
  "$HADOOP_HOME/bin/hdfs" journalnode >> "$ROOT/java.log" 2>&1 &
  JAVA_PID=$!
  env -u HADOOP_CONF_DIR -u HADOOP_OPTS "$RUST_BIN" --config "$ROOT/rust.json" --no-drop-in >> "$ROOT/rust.log" 2>&1 &
  RUST_PID=$!
  wait_ports
}

CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob):$HERE"
javac --release 17 -cp "$CP" -d "$ROOT" "$HERE/Differential.java"

export DIFF_SEED_LOG="${DIFF_SEED_LOG:-$ROOT/seeds.log}"
exec > >(tee -a "$ROOT/differential.log") 2>&1
echo "differential root $ROOT"
start_nodes
java -cp "$ROOT:$CP" Differential plant 127.0.0.1:11030 127.0.0.1:12030 "$JAVA_EDITS" "$RUST_EDITS"
java -cp "$ROOT:$CP" Differential rpc 127.0.0.1:11030 127.0.0.1:12030 "$JAVA_EDITS" "$RUST_EDITS"
cleanup

# Crash image: zero-byte segment beside a real VERSION from format.
# Java scanStorageForLatestEdits moves it to .empty.
for edits in "$JAVA_EDITS" "$RUST_EDITS"; do
  : > "$edits/zero/current/edits_inprogress_0000000000000000001"
done
start_nodes
java -cp "$ROOT:$CP" Differential empty 127.0.0.1:11030 127.0.0.1:12030 "$JAVA_EDITS" "$RUST_EDITS"

# The four recovery gaps. RPC cases talk to both daemons. The embedded
# start cases stop the Rust daemon, then call Journal::start_segment on the
# same directory Java's startLogSegment just used.
start_nodes
java -cp "$ROOT:$CP" Differential gaps 127.0.0.1:11030 127.0.0.1:12030 "$JAVA_EDITS" "$RUST_EDITS"
# Random restarts: kill both daemons and reopen the same directories.
for n in 1 2 3; do
  echo "restart $n"
  cleanup
  start_nodes
  java -cp "$ROOT:$CP" -Ddiff.java.http=11031 -Ddiff.rust.http=12031 \
    Differential resume 127.0.0.1:11030 127.0.0.1:12030 "$JAVA_EDITS" "$RUST_EDITS"
done
bytes="$(grep -E 'big download bytes [0-9]+' "$ROOT/differential.log" | tail -1 | awk '{print $NF}')"
bytes="${bytes:-0}"
checks="$(grep -cE '^PASS (plant|rpc|empty|gaps|resume)$' "$ROOT/differential.log" || true)"
epoch="$(grep -c 'staged epoch file absent' "$ROOT/differential.log" || true)"
echo "differential checks=$checks bytes=$bytes epoch_absent=$epoch"
python3 "$REPO/verify/gate-check.py" differential --checks "$checks" --bytes "$bytes" --epoch-absent "$epoch"
echo "PASS differential"
STORE="/cursor/stores/bc-cdf69eeb-aeac-5caa-9a9c-2f92548355d8/internal/pr16-gate"
if mkdir -p "$STORE" 2>/dev/null; then
  cp "$ROOT/differential.log" "$STORE/differential.log" || true
  cp "$ROOT/seeds.log" "$STORE/seeds.log" 2>/dev/null || true
fi
