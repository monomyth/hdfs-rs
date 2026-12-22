#!/bin/bash
# Real Hadoop 3.5.0 clients and DataNodes against a Java 3.5.0 NameNode and
# the Rust NameNode. The same workload runs on both. Client results, edit-log
# transactions, and the saved namespace are compared.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/home/ubuntu/.cache/hdfs-rs/hadoop/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/wire-parity.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
export HADOOP_OPTS="-Djava.net.preferIPv4Stack=true"
mkdir -p "$ROOT"
cd "$REPO"
cargo build -p hdfs-namenode --bin hdfs-namenode
BIN="$REPO/target/debug/hdfs-namenode"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/WireParity.java" "$HERE/WireParityRead.java"

PIDS=()
stop_all() {
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait "${PIDS[@]:-}" 2>/dev/null || true
  PIDS=()
}
trap stop_all EXIT

wait_port() {
  python3 - "$1" "$2" <<'PY'
import socket, sys, time
host, port = sys.argv[1], int(sys.argv[2])
deadline = time.time() + 60
while time.time() < deadline:
    sock = socket.socket()
    sock.settimeout(0.2)
    try:
        sock.connect((host, port))
    except OSError:
        time.sleep(0.2)
        continue
    finally:
        sock.close()
    sys.exit(0)
print(f"{host}:{port} did not listen", file=sys.stderr)
sys.exit(1)
PY
}

wait_state() {
  python3 - "$1" "$2" <<'PY'
import json, sys, time, urllib.request
port, want = sys.argv[1], sys.argv[2]
deadline = time.time() + 90
url = f"http://127.0.0.1:{port}/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus"
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            body = json.load(resp)
        if body["beans"][0].get("State", "") == want:
            sys.exit(0)
    except Exception:
        pass
    time.sleep(0.4)
print(f"{port} did not become {want}", file=sys.stderr)
sys.exit(1)
PY
}

wait_live() {
  local base="$1"
  python3 - "$base" <<'PY'
import sys, time
from pathlib import Path
base = Path(sys.argv[1])
deadline = time.time() + 60
while time.time() < deadline:
    ready = 0
    for index in (0, 1):
        log = base / f"dn{index}.log"
        text = log.read_text(errors="replace") if log.exists() else ""
        if "successfully registered" in text:
            ready += 1
    if ready >= 2:
        time.sleep(4)
        sys.exit(0)
    time.sleep(0.4)
print("datanodes did not register", file=sys.stderr)
sys.exit(1)
PY
}

write_conf() {
  local base="$1"
  mkdir -p "$base"/{conf-client,conf-nn1,conf-nn2,conf-jn0,conf-jn1,conf-jn2,conf-dn0,conf-dn1,jn0,jn1,jn2,nn1,nn2,dn0,dn1,tmp}
  for conf in conf-client conf-nn1 conf-nn2 conf-jn0 conf-jn1 conf-jn2 conf-dn0 conf-dn1; do
    cat > "$base/$conf/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://parity</value></property>
  <property><name>hadoop.tmp.dir</name><value>$base/tmp</value></property>
</configuration>
XML
  done
  local common
  common=$(cat <<XML
  <property><name>dfs.nameservices</name><value>parity</value></property>
  <property><name>dfs.ha.namenodes.parity</name><value>nn1,nn2</value></property>
  <property><name>dfs.namenode.rpc-address.parity.nn1</name><value>127.0.0.1:23121</value></property>
  <property><name>dfs.namenode.rpc-address.parity.nn2</name><value>127.0.0.1:23122</value></property>
  <property><name>dfs.namenode.http-address.parity.nn1</name><value>127.0.0.1:23131</value></property>
  <property><name>dfs.namenode.http-address.parity.nn2</name><value>127.0.0.1:23132</value></property>
  <property><name>dfs.namenode.shared.edits.dir</name><value>qjournal://127.0.0.1:23101;127.0.0.1:23102;127.0.0.1:23103/parity</value></property>
  <property><name>dfs.client.failover.proxy.provider.parity</name><value>org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider</value></property>
  <property><name>dfs.ha.automatic-failover.enabled</name><value>false</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.replication.min</name><value>1</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>dfs.blocksize</name><value>1048576</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
XML
)
  for conf in conf-client conf-nn1 conf-nn2 conf-dn0 conf-dn1; do
    {
      echo "<?xml version=\"1.0\"?><configuration>"
      echo "$common"
      echo "</configuration>"
    } > "$base/$conf/hdfs-site.xml"
  done
  python3 - "$base" <<'PY'
from pathlib import Path
import sys
base = Path(sys.argv[1])
for name in ("nn1", "nn2"):
    path = base / f"conf-{name}" / "hdfs-site.xml"
    text = path.read_text().replace("</configuration>", "")
    rpc = 23121 if name == "nn1" else 23122
    http = 23131 if name == "nn1" else 23132
    text += f"""  <property><name>dfs.namenode.name.dir</name><value>file:{base}/{name}</value></property>
  <property><name>dfs.ha.namenode.id</name><value>{name}</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:{rpc}</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:{http}</value></property>
</configuration>
"""
    path.write_text(text)
for index, rpc in enumerate((23101, 23102, 23103)):
    path = base / f"conf-jn{index}" / "hdfs-site.xml"
    path.write_text(f"""<?xml version="1.0"?><configuration>
  <property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:{rpc}</value></property>
  <property><name>dfs.journalnode.http-address</name><value>127.0.0.1:{23111 + index}</value></property>
  <property><name>dfs.journalnode.edits.dir</name><value>{base}/jn{index}</value></property>
</configuration>
""")
for index, port in enumerate((23141, 23142)):
    path = base / f"conf-dn{index}" / "hdfs-site.xml"
    text = path.read_text().replace("</configuration>", "")
    text += f"""  <property><name>dfs.datanode.address</name><value>127.0.0.1:{port}</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:{23151 + index}</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:{23161 + index}</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:{base}/dn{index}</value></property>
</configuration>
"""
    path.write_text(text)
PY
}

start_bg() {
  local log="$1"
  shift
  local pid_dir
  pid_dir="$(dirname "$log")/pid-$(basename "$log" .log)"
  mkdir -p "$pid_dir"
  env HADOOP_PID_DIR="$pid_dir" "$@" >> "$log" 2>&1 &
  PIDS+=("$!")
}

run_side() {
  local side="$1"
  local base="$ROOT/$side"
  write_conf "$base"
  for index in 0 1 2; do
    start_bg "$base/jn$index.log" env HADOOP_CONF_DIR="$base/conf-jn$index" hdfs journalnode
  done
  for port in 23101 23102 23103; do
    wait_port 127.0.0.1 "$port"
  done
  HADOOP_PID_DIR="$base/pid-format" HADOOP_CONF_DIR="$base/conf-nn1" \
    hdfs namenode -format -force -nonInteractive -clusterId CID-wire-parity \
    >> "$base/format.log" 2>&1
  if [[ "$side" == "java" ]]; then
    start_bg "$base/nn1.log" env HADOOP_CONF_DIR="$base/conf-nn1" hdfs namenode
    wait_port 127.0.0.1 23131
    HADOOP_PID_DIR="$base/pid-bootstrap" HADOOP_CONF_DIR="$base/conf-nn2" \
      hdfs namenode -bootstrapStandby -force -nonInteractive \
      >> "$base/bootstrap.log" 2>&1
    start_bg "$base/nn2.log" env HADOOP_CONF_DIR="$base/conf-nn2" hdfs namenode
  else
    cp -a "$base/nn1/current" "$base/nn2/current"
    start_bg "$base/nn1.log" "$BIN" --allow-xml --no-drop-in --hdfs-site "$base/conf-nn1/hdfs-site.xml"
    start_bg "$base/nn2.log" "$BIN" --allow-xml --no-drop-in --hdfs-site "$base/conf-nn2/hdfs-site.xml"
  fi
  wait_port 127.0.0.1 23121
  wait_port 127.0.0.1 23122
  HADOOP_CONF_DIR="$base/conf-client" hdfs haadmin -transitionToActive nn1 --forceactive \
    >> "$base/active.log" 2>&1
  wait_state 23131 active
  wait_state 23132 standby
  start_bg "$base/dn0.log" env HADOOP_CONF_DIR="$base/conf-dn0" hdfs datanode
  start_bg "$base/dn1.log" env HADOOP_CONF_DIR="$base/conf-dn1" hdfs datanode
  wait_live "$base"
  java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.WireParity \
    "$base/conf-client" "$base/client.txt"
  HADOOP_CONF_DIR="$base/conf-client" hdfs dfsadmin -rollEdits >> "$base/roll.log" 2>&1
  HADOOP_CONF_DIR="$base/conf-client" hdfs dfsadmin -safemode enter >> "$base/save.log" 2>&1
  HADOOP_CONF_DIR="$base/conf-client" hdfs dfsadmin -saveNamespace >> "$base/save.log" 2>&1 || true
  grep -q "Save namespace successful" "$base/save.log"
  HADOOP_CONF_DIR="$base/conf-client" hdfs dfsadmin -safemode leave >> "$base/save.log" 2>&1
  yes | HADOOP_CONF_DIR="$base/conf-client" hdfs haadmin -transitionToStandby nn1 --forcemanual \
    >> "$base/failover.log" 2>&1
  yes | HADOOP_CONF_DIR="$base/conf-client" hdfs haadmin -transitionToActive nn2 --forceactive \
    >> "$base/failover.log" 2>&1
  wait_state 23132 active
  java -cp "$ROOT/classes:$CP" org.apache.hadoop.hdfs.server.namenode.WireParityRead \
    "$base/conf-client" "$base/client.txt"
  mkdir -p "$base/edits"
  local segment
  for segment in "$base"/jn0/parity/current/edits_*; do
    [[ -f "$segment" ]] || continue
    local name
    name="$(basename "$segment")"
    HADOOP_CONF_DIR="$base/conf-client" hdfs oev -i "$segment" -o "$base/edits/$name.xml" -p xml \
      >> "$base/oev.log" 2>&1
  done
  local image
  image="$(ls -1 "$base"/nn1/current/fsimage_* | grep -v md5 | sort | tail -1)"
  HADOOP_CONF_DIR="$base/conf-client" hdfs oiv -i "$image" -o "$base/image.xml" -p XML \
    >> "$base/oiv.log" 2>&1
  stop_all
}

run_side java
run_side rust
python3 "$HERE/compare-wire.py" \
  "$ROOT/java/client.txt" "$ROOT/rust/client.txt" \
  "$ROOT/java/edits" "$ROOT/rust/edits" \
  "$ROOT/java/image.xml" "$ROOT/rust/image.xml"
echo "PASS parity"
