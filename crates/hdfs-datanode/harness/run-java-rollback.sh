#!/bin/bash
# Prove backward compatibility with real Hadoop 3.5.0:
# 1. Start a Java 3.5.0 NameNode + fresh Rust DataNode on an empty data dir.
# 2. Write finalized blocks, multi-block file, append, and an hflush/hsync RBW block.
# 3. Stop the Rust DataNode cleanly.
# 4. Start a Java 3.5.0 DataNode on the exact same data directory.
# 5. Confirm Java reports the same datanodeUuid + storageID and every block reads back identically.
set -euo pipefail

JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-$HOME/.cache/hdfs-rs/hadoop/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/dn-java-rollback.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
export HADOOP_OPTS="-Djava.net.preferIPv4Stack=true"

if [[ ! -x "$HADOOP_HOME/bin/hdfs" ]]; then
  echo "HADOOP_HOME not found at $HADOOP_HOME" >&2
  exit 1
fi

mkdir -p "$ROOT"/{conf,nn-data,dn-data,tmp,classes}
cd "$REPO"
cargo build -p hdfs-datanode --bin hdfs-datanode
RUST_DN_BIN="$REPO/target/debug/hdfs-datanode"

CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/JavaRollbackCheck.java"

NN_PID=""
DN_PID=""
cleanup() {
  for pid in "$DN_PID" "$NN_PID"; do
    if [[ -n "$pid" ]]; then
      kill "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    fi
  done
}
trap cleanup EXIT

# Pick free ports
read -r NN_RPC NN_HTTP DN_XFER DN_HTTP DN_IPC < <(python3 - <<'PY'
import socket
socks = []
ports = []
for _ in range(5):
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    ports.append(s.getsockname()[1])
    socks.append(s)
for s in socks:
    s.close()
print(*ports)
PY
)

cat > "$ROOT/conf/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:$NN_RPC</value></property>
  <property><name>hadoop.tmp.dir</name><value>$ROOT/tmp</value></property>
</configuration>
XML

cat > "$ROOT/conf/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:$NN_RPC</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:$NN_HTTP</value></property>
  <property><name>dfs.namenode.name.dir</name><value>file://$ROOT/nn-data</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$ROOT/dn-data</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:$DN_XFER</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:$DN_HTTP</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:$DN_IPC</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.replication.min</name><value>1</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.permissions.enabled</name><value>false</value></property>
  <property><name>dfs.blocksize</name><value>1048576</value></property>
  <property><name>dfs.support.append</name><value>true</value></property>
  <property><name>dfs.heartbeat.interval</name><value>1</value></property>
</configuration>
XML

wait_live_dn() {
  local want_http="$1"
  python3 - "$NN_HTTP" "$want_http" <<'PY'
import json, sys, time, urllib.request
nn_http = sys.argv[1]
deadline = time.time() + 60
url = f"http://127.0.0.1:{nn_http}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState"
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            body = json.load(resp)
        if body["beans"][0].get("NumLiveDataNodes", 0) >= 1:
            sys.exit(0)
    except Exception:
        pass
    time.sleep(0.3)
print("timed out waiting for live DataNode", file=sys.stderr)
sys.exit(1)
PY
}

# 1. Format and start Java 3.5.0 NameNode
HADOOP_CONF_DIR="$ROOT/conf" "$HADOOP_HOME/bin/hdfs" namenode -format -force -nonInteractive >"$ROOT/nn-format.log" 2>&1
HADOOP_CONF_DIR="$ROOT/conf" "$HADOOP_HOME/bin/hdfs" namenode >"$ROOT/nn.log" 2>&1 &
NN_PID=$!

python3 - "$NN_RPC" <<'PY'
import socket, sys, time
port = int(sys.argv[1])
deadline = time.time() + 60
while time.time() < deadline:
    s = socket.socket()
    s.settimeout(0.2)
    try:
        s.connect(("127.0.0.1", port))
        s.close()
        sys.exit(0)
    except OSError:
        s.close()
        time.sleep(0.2)
print("NameNode RPC did not listen", file=sys.stderr)
sys.exit(1)
PY

# 2. Start fresh Rust DataNode on empty dn-data
HADOOP_CONF_DIR="$ROOT/conf" HDFS_RS_NEW_DATANODE=1 "$RUST_DN_BIN" >"$ROOT/rust-dn.log" 2>&1 &
DN_PID=$!
wait_live_dn "$DN_HTTP"

# 3. Write finalized, multi-block, appended, and hflush/hsync RBW blocks
WRITE_OUT="$(java -cp "$ROOT/classes:$CP" JavaRollbackCheck write "$ROOT/conf" "$ROOT/dn-data")"
echo "$WRITE_OUT"
RUST_UUID="$(echo "$WRITE_OUT" | sed -n 's/^RUST_UUID=//p')"
RUST_STORAGE_ID="$(echo "$WRITE_OUT" | sed -n 's/^RUST_STORAGE_ID=//p')"
test -n "$RUST_UUID"
test -n "$RUST_STORAGE_ID"

# Verify Hadoop 3.5.0 layout on disk and no native dnid/blocks files
test -f "$ROOT/dn-data/current/VERSION"
test ! -e "$ROOT/dn-data/dnid"
test ! -e "$ROOT/dn-data/blocks"

# 4. Stop Rust DataNode cleanly
kill "$DN_PID"
wait "$DN_PID" 2>/dev/null || true
DN_PID=""

# 5. Start real Java 3.5.0 DataNode on the EXACT same dn-data directory
HADOOP_CONF_DIR="$ROOT/conf" "$HADOOP_HOME/bin/hdfs" datanode >"$ROOT/java-dn.log" 2>&1 &
DN_PID=$!

# Wait for Java DataNode to finish block report and register
python3 - "$ROOT/java-dn.log" <<'PY'
import sys, time
from pathlib import Path
log = Path(sys.argv[1])
deadline = time.time() + 60
while time.time() < deadline:
    text = log.read_text(errors="replace") if log.exists() else ""
    if "Successfully sent block report" in text or "Block report" in text and "registered" in text.lower():
        time.sleep(1.5)
        sys.exit(0)
    time.sleep(0.3)
print("Java DataNode did not register/report in time", file=sys.stderr)
print(log.read_text(errors="replace")[-3000:] if log.exists() else "", file=sys.stderr)
sys.exit(1)
PY

# 6. Verify Java DN kept the exact same UUID & storageID and serves every block identically
WANT_UUID="$RUST_UUID" WANT_STORAGE_ID="$RUST_STORAGE_ID"   java -cp "$ROOT/classes:$CP" JavaRollbackCheck verify "$ROOT/conf" "$ROOT/dn-data"
