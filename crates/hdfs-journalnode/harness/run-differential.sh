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

CP="$("$HADOOP_HOME/bin/hadoop" classpath):$HERE"
javac --release 17 -cp "$CP" -d "$ROOT" "$HERE/Differential.java"

export DIFF_SEED_LOG="${DIFF_SEED_LOG:-$ROOT/seeds.log}"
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
java -cp "$ROOT:$CP" Differential gaps-setup 127.0.0.1:11030 127.0.0.1:12030 "$JAVA_EDITS" "$RUST_EDITS"
if [ -n "$RUST_PID" ]; then kill "$RUST_PID" 2>/dev/null || true; wait "$RUST_PID" 2>/dev/null || true; RUST_PID=""; fi
python3 - "$JAVA_EDITS" "$RUST_EDITS" <<'PY'
import pathlib, struct, sys, zlib
java, rust = map(pathlib.Path, sys.argv[1:])
def header():
    return struct.pack(">ii", -67, 0)
def op(txid):
    prefix = bytes([24]) + struct.pack(">i", 12) + struct.pack(">Q", txid)
    return prefix + struct.pack(">I", zlib.crc32(prefix) & 0xFFFFFFFF)
def plant(root):
    pad = root / "pad" / "current"
    one = header() + op(1)
    (pad / "edits_inprogress_0000000000000000001").write_bytes(one)
    (pad / "paxos").mkdir(exist_ok=True)
    (pad / "paxos" / "1").write_bytes(b"decision\n")
    (pad / "edits_inprogress_0000000000000000001.epoch=1").write_bytes(header() + op(9))
    short = root / "short" / "current"
    (short / "edits_inprogress_1").write_bytes(header() + op(1) + op(2))
plant(java)
plant(rust)
PY
java -cp "$ROOT:$CP" Differential gaps-java 127.0.0.1:11030 127.0.0.1:12030 "$JAVA_EDITS" "$RUST_EDITS" | tee "$ROOT/java-embed.txt"
cargo run -p hdfs-journalnode --example gap_embed -- "$RUST_EDITS" | tee "$ROOT/rust-embed.txt"
python3 - "$ROOT/java-embed.txt" "$ROOT/rust-embed.txt" <<'PY'
import pathlib, sys
java = pathlib.Path(sys.argv[1]).read_text()
rust = pathlib.Path(sys.argv[2]).read_text()
print(java.strip())
print(rust.strip())
bad = []
if "java padded paxos=absent" not in java or "rust padded paxos=absent" not in rust:
    bad.append("padded paxos java/rust: " + java + rust)
if "java short refused" not in java or "rust short exit=err" not in rust or "tx2=present" not in rust:
    bad.append("short restart java/rust: " + java + rust)
if bad:
    print("FAIL embed")
    for item in bad:
        print(item)
    sys.exit(1)
print("PASS embed")
PY
echo "PASS differential"
