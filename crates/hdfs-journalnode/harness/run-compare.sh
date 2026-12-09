#!/bin/bash
# Start a Java 3.5.0 JournalNode and the Rust JournalNode on separate
# directories and ports, then compare them. A restart mid-segment is part
# of the script. JDK 17 and Hadoop 3.5.0 are required.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop/hadoop-3.5.0}"
ROOT="${1:-$(mktemp -d /tmp/jn-compare.XXXXXX)}"
HERE="$(cd "$(dirname "$0")" && pwd)"
RUST_BIN="${RUST_BIN:-$HERE/../../../target/debug/hdfs-journalnode}"
export JAVA_HOME HADOOP_HOME
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"

JAVA_EDITS="$ROOT/java-edits"
RUST_EDITS="$ROOT/rust-edits"
CONF="$ROOT/java-conf"
mkdir -p "$JAVA_EDITS" "$RUST_EDITS" "$CONF"
cat > "$CONF/core-site.xml" <<'XML'
<?xml version="1.0"?>
<configuration>
  <property><name>hadoop.tmp.dir</name><value>/tmp/jn-compare-tmp</value></property>
</configuration>
XML
cat > "$CONF/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.journalnode.edits.dir</name><value>$JAVA_EDITS</value></property>
  <property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:11020</value></property>
  <property><name>dfs.journalnode.http-address</name><value>127.0.0.1:11021</value></property>
</configuration>
XML
printf '%s\n' '{"dfs.journalnode.edits.dir":"'"$RUST_EDITS"'","dfs.journalnode.rpc-address":"127.0.0.1:12020","dfs.journalnode.http-address":"127.0.0.1:12021"}' > "$ROOT/rust.json"

JAVA_PID=""
RUST_PID=""
cleanup() {
  if [ -n "$JAVA_PID" ]; then kill "$JAVA_PID" 2>/dev/null || true; fi
  if [ -n "$RUST_PID" ]; then kill "$RUST_PID" 2>/dev/null || true; fi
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
    for port in (11020, 12020):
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
    time.sleep(0.3)
print("journalnodes did not listen", file=sys.stderr)
sys.exit(1)
PY
}

start_nodes() {
  cleanup
  export HADOOP_CONF_DIR="$CONF"
  export HADOOP_OPTS="${HADOOP_OPTS:-} -Djava.net.preferIPv4Stack=true"
  "$HADOOP_HOME/bin/hdfs" journalnode >> "$ROOT/java.log" 2>&1 &
  JAVA_PID=$!
  env -u HADOOP_CONF_DIR -u HADOOP_OPTS "$RUST_BIN" --config "$ROOT/rust.json" --no-drop-in >> "$ROOT/rust.log" 2>&1 &
  RUST_PID=$!
  wait_ports
}

stop_nodes() {
  cleanup
  python3 - <<'PY'
import socket, time
deadline = time.time() + 10
while time.time() < deadline:
    busy = False
    for port in (11020, 12020):
        s = socket.socket()
        s.settimeout(0.2)
        try:
            s.connect(("127.0.0.1", port))
            busy = True
        except OSError:
            pass
        finally:
            s.close()
    if not busy:
        break
    time.sleep(0.2)
PY
}

CP="$("$HADOOP_HOME/bin/hadoop" classpath):$HERE"
javac -cp "$CP" "$HERE/CompareJournals.java" "$HERE/RecheckFindings.java"
run_phase() {
  java -cp "$CP" CompareJournals "$1" 127.0.0.1:11020 127.0.0.1:12020 "$JAVA_EDITS" "$RUST_EDITS"
}
run_recheck() {
  java -cp "$CP" RecheckFindings "$1" 127.0.0.1:11020 127.0.0.1:12020 "$JAVA_EDITS" "$RUST_EDITS"
}

: > "$ROOT/java.log"
: > "$ROOT/rust.log"
start_nodes
run_phase drive
stop_nodes
start_nodes
run_phase resume
stop_nodes
start_nodes
run_phase missing-commit
stop_nodes

python3 - "$JAVA_EDITS" "$RUST_EDITS" <<'PY'
import pathlib, struct, sys, zlib
java, rust = map(pathlib.Path, sys.argv[1:])
def put(root):
    current = root / "ns1" / "current"
    current.mkdir(parents=True, exist_ok=True)
    (current / "committed-txid").write_bytes(struct.pack(">q", 0))
    # Header is layout -67 plus a zero flags int, then one txid-4 op.
    header = struct.pack(">ii", -67, 0)
    prefix = bytes([24]) + struct.pack(">i", 12) + struct.pack(">q", 4)
    crc = zlib.crc32(prefix) & 0xFFFFFFFF
    body = header + prefix + struct.pack(">I", crc)
    (current / "edits_4-4").write_bytes(body)
    prefix8 = bytes([24]) + struct.pack(">i", 12) + struct.pack(">q", 8)
    crc8 = zlib.crc32(prefix8) & 0xFFFFFFFF
    (current / "edits_inprogress_8").write_bytes(header + prefix8 + struct.pack(">I", crc8))
    (current / "random-file").write_bytes(b"ignore-me")
    (current / "edits_inprogress_0000000000000000008.trash").write_bytes(b"trash")
for root in (java, rust):
    put(root)
PY

start_nodes
run_phase stored-zero
run_recheck rpc
stop_nodes
python3 - "$JAVA_EDITS" "$RUST_EDITS" <<'PY'
import pathlib, struct, sys, zlib
java, rust = map(pathlib.Path, sys.argv[1:])
def op(txid):
    prefix = bytes([24]) + struct.pack(">i", 12) + struct.pack(">q", txid)
    return prefix + struct.pack(">I", zlib.crc32(prefix) & 0xFFFFFFFF)
header = struct.pack(">ii", -67, 0)
def plant(root):
    source = (root / "gate" / "current" / "VERSION").read_bytes()
    current = root / "disk" / "current"
    current.mkdir(parents=True, exist_ok=True)
    (current / "VERSION").write_bytes(source)
    (current / "last-promised-epoch").write_text("1\n")
    (current / "last-writer-epoch").write_text("1\n")
    (current / "edits_inprogress_1").write_bytes(header + op(1) + op(2))
    (current / "edits_inprogress_5").write_bytes(header)
    trashed = root / "gate" / "current" / "edits_0000000000000000001-0000000000000000002.trash"
    if trashed.is_file():
        (current / "edits_3-4").write_bytes(trashed.read_bytes())
    paxos = current / "paxos"
    paxos.mkdir(exist_ok=True)
    (paxos / "9").write_bytes(b"old-decision")
    (current / "notes").write_bytes(b"unrelated")
for root in (java, rust):
    plant(root)
PY
start_nodes
run_recheck disk
echo "logs: $ROOT"
