#!/bin/bash
# Compare the Rust NameNode HTTP UI with Hadoop 3.5.0.
# Read-only. Does not dial the live cluster.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/ui-compare.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="${HADOOP_USER_NAME:-hdfs}"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
export HADOOP_OPTS="-Djava.net.preferIPv4Stack=true"
mkdir -p "$ROOT"/{java-name,java-conf,java-logs,rust-name,rust-jn,rust-conf,rust-logs}
cd "$REPO"
cargo build -p hdfs-namenode --bin hdfs-namenode
BIN="$REPO/target/debug/hdfs-namenode"

PIDS=()
stop_all() {
  for pid in "${PIDS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
  done
  wait "${PIDS[@]:-}" 2>/dev/null || true
}
trap stop_all EXIT

wait_http() {
  python3 - "$1" "$2" <<'PY'
import sys, time, urllib.request
port, path = sys.argv[1], sys.argv[2]
deadline = time.time() + 60
url = f"http://127.0.0.1:{port}{path}"
while time.time() < deadline:
    try:
        urllib.request.urlopen(url, timeout=2)
        sys.exit(0)
    except Exception:
        time.sleep(0.2)
print(f"{url} did not answer", file=sys.stderr)
sys.exit(1)
PY
}

cat > "$ROOT/java-conf/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:19020</value></property>
</configuration>
XML
cat > "$ROOT/java-conf/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>file://$ROOT/java-name</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:19070</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:19020</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>hadoop.prometheus.endpoint.enabled</name><value>true</value></property>
</configuration>
XML
HADOOP_PID_DIR="$ROOT/java-pid" HADOOP_CONF_DIR="$ROOT/java-conf" HADOOP_LOG_DIR="$ROOT/java-logs" \
  hdfs namenode -format -force -nonInteractive -clusterId CID-ui-java \
  >"$ROOT/java-format.log" 2>&1
HADOOP_PID_DIR="$ROOT/java-pid" HADOOP_CONF_DIR="$ROOT/java-conf" HADOOP_LOG_DIR="$ROOT/java-logs" \
  hdfs namenode >"$ROOT/java-nn.log" 2>&1 &
PIDS+=($!)
wait_http 19070 /jmx

cat > "$ROOT/rust-conf/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:19120</value></property>
</configuration>
XML
cat > "$ROOT/rust-conf/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>file://$ROOT/rust-name</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:19170</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:19120</value></property>
  <property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:19100</value></property>
  <property><name>dfs.journalnode.edits.dir</name><value>$ROOT/rust-jn</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
</configuration>
XML
HADOOP_PID_DIR="$ROOT/rust-pid" HADOOP_CONF_DIR="$ROOT/rust-conf" \
  hdfs namenode -format -force -nonInteractive -clusterId CID-ui-rust \
  >"$ROOT/rust-format.log" 2>&1
# JournalNode writes VERSION only after a NameNode formats the journal.
# The UI check needs the HTTP port, so seed a matching JOURNAL_NODE VERSION.
python3 - "$ROOT/rust-name/current/VERSION" "$ROOT/rust-jn/current/VERSION" <<'PY'
from pathlib import Path
import sys
src, dst = Path(sys.argv[1]), Path(sys.argv[2])
fields = {}
for line in src.read_text().splitlines():
    if "=" in line and not line.startswith("#"):
        k, v = line.split("=", 1)
        fields[k] = v
dst.parent.mkdir(parents=True, exist_ok=True)
dst.write_text(
    "storageType=JOURNAL_NODE\n"
    f"namespaceID={fields['namespaceID']}\n"
    f"clusterID={fields['clusterID']}\n"
    f"cTime={fields['cTime']}\n"
    f"layoutVersion={fields['layoutVersion']}\n"
)
PY
HADOOP_LOG_DIR="$ROOT/rust-logs" "$BIN" --allow-xml --no-drop-in \
  --core-site "$ROOT/rust-conf/core-site.xml" \
  --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" \
  --journal "$ROOT/rust-jn" >"$ROOT/rust-nn.log" 2>&1 &
PIDS+=($!)
wait_http 19170 /jmx

python3 - "$ROOT" <<'PY'
import json, sys, time, urllib.error, urllib.request
from pathlib import Path

root = Path(sys.argv[1])
checks = 0

def fetch(port, path, method="GET"):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as err:
        return err.code, dict(err.headers), err.read()

def ok(cond, msg):
    global checks
    if not cond:
        raise SystemExit(msg)
    checks += 1

pages = [
    "/index.html",
    "/dfshealth.html",
    "/explorer.html",
    "/jmx",
    "/conf",
    "/startupProgress",
    "/stacks",
    "/logLevel",
    "/topology",
    "/fsck?path=/",
    "/robots.txt",
    "/webhdfs/v1/?op=LISTSTATUS",
    "/webhdfs/v1/?op=GETFILESTATUS",
    "/webhdfs/v1/?op=GETCONTENTSUMMARY",
    "/logs/",
]
for path in pages:
    js, _, jb = fetch(19070, path)
    rs, _, rb = fetch(19170, path)
    ok(js == 200, f"java {path} status {js}")
    ok(rs == 200, f"rust {path} status {rs}")
    ok(len(jb) > 0 and len(rb) > 0, f"empty body {path}")

# / and /logs redirect on both
class NoRedir(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None
opener = urllib.request.build_opener(NoRedir)
for port in (19070, 19170):
    for path in ("/", "/logs"):
        try:
            opener.open(f"http://127.0.0.1:{port}{path}", timeout=5)
            raise SystemExit(f"{port} {path} did not redirect")
        except urllib.error.HTTPError as err:
            ok(err.code in (301, 302), f"{port} {path} status {err.code}")
    _, _, index = fetch(port, "/index.html")
    ok(b"dfshealth.html" in index, f"{port} index.html points at dfshealth.html")

# Standby Java is not this cluster; both NameNodes here start active or standby.
# isActive is 200 on active and 405 on standby.
for port in (19070, 19170):
    status, _, body = fetch(port, "/isActive")
    ok(status in (200, 405), f"{port} isActive {status}")
    ok(b"Active" in body, f"{port} isActive body")

beans_needed = [
    "Hadoop:service=NameNode,name=NameNodeStatus",
    "Hadoop:service=NameNode,name=FSNamesystemState",
    "Hadoop:service=NameNode,name=NameNodeInfo",
    "Hadoop:service=NameNode,name=FSNamesystem",
    "Hadoop:service=NameNode,name=ReplicatedBlocksState",
    "Hadoop:service=NameNode,name=ECBlockGroupsState",
    "Hadoop:service=NameNode,name=BlockStats",
    "Hadoop:service=NameNode,name=SnapshotInfo",
    "Hadoop:service=NameNode,name=StartupProgress",
    "java.lang:type=Memory",
]
status_fields = ["State", "NNRole", "SecurityEnabled", "LastHATransitionTime", "HostAndPort"]
fs_fields = ["FilesTotal", "BlocksTotal", "CapacityTotal", "CapacityUsed", "CapacityRemaining", "NumLiveDataNodes", "NumDeadDataNodes", "NumStaleStorages"]
info_fields = ["LiveNodes", "DeadNodes", "DecomNodes", "ClusterId", "BlockPoolId", "Version", "JournalTransactionInfo"]

for port, label in ((19070, "java"), (19170, "rust")):
    _, _, raw = fetch(port, "/jmx")
    doc = json.loads(raw)
    names = {bean.get("name") for bean in doc["beans"]}
    for name in beans_needed:
        ok(name in names, f"{label} missing bean {name}")
    _, _, raw = fetch(port, "/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus")
    bean = json.loads(raw)["beans"][0]
    ok(bean["name"].endswith("NameNodeStatus"), f"{label} qry NameNodeStatus")
    for field in status_fields:
        ok(field in bean, f"{label} NameNodeStatus missing {field}")
    _, _, raw = fetch(port, "/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState")
    bean = json.loads(raw)["beans"][0]
    for field in fs_fields:
        ok(field in bean, f"{label} FSNamesystemState missing {field}")
    _, _, raw = fetch(port, "/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo")
    bean = json.loads(raw)["beans"][0]
    for field in info_fields:
        ok(field in bean, f"{label} NameNodeInfo missing {field}")
    live = json.loads(bean["LiveNodes"])
    dead = json.loads(bean["DeadNodes"])
    ok(isinstance(live, dict) and isinstance(dead, dict), f"{label} node maps")
    journals = json.loads(bean["NameJournalStatus"])
    ok(isinstance(journals, list), f"{label} NameJournalStatus")
    _, _, raw = fetch(port, "/jmx?qry=Hadoop:service=NameNode,name=SnapshotInfo")
    snap = json.loads(raw)["beans"][0]
    ok(isinstance(snap["SnapshottableDirectories"], list), f"{label} snapshot dirs")
    ok(isinstance(snap["Snapshots"], list), f"{label} snapshots")
    _, _, raw = fetch(port, "/webhdfs/v1/?op=GETFILESTATUS")
    status_doc = json.loads(raw)["FileStatus"]
    for field in ("pathSuffix", "type", "permission", "owner", "group", "modificationTime"):
        ok(field in status_doc, f"{label} GETFILESTATUS missing {field}")
    _, _, raw = fetch(port, "/webhdfs/v1/?op=GETCONTENTSUMMARY")
    summary = json.loads(raw)["ContentSummary"]
    for field in ("directoryCount", "fileCount", "length", "spaceConsumed"):
        ok(field in summary, f"{label} GETCONTENTSUMMARY missing {field}")
    # Hadoop 3.5.0 serves /prom from its Prometheus sink, whose queue holds one
    # snapshot. If the periodic metrics publish (every 10 s) has queued a
    # snapshot that the sink thread has not consumed yet, the immediate publish
    # behind /prom is dropped ("prometheus has a full queue") and the reply is
    # 200 with an empty body until that snapshot is consumed. Ask again for up
    # to 10 s; the same metric must still be present, and a /prom that stays
    # empty still fails.
    deadline = time.monotonic() + 10
    while True:
        status, _, body = fetch(port, "/prom")
        if (status == 200 and b"fs_namesystem_files_total" in body) or time.monotonic() >= deadline:
            break
        time.sleep(0.2)
    ok(status == 200 and b"fs_namesystem_files_total" in body, f"{label} /prom")
    status, _, body = fetch(port, "/dfshealth.html")
    ok(b"Datanode" in body and b"Overview" in body, f"{label} overview html")

_, _, listing = fetch(19170, "/webhdfs/v1/?op=LISTSTATUS")
ok(b"FileStatuses" in listing, "rust LISTSTATUS shape")
status, _, _ = fetch(19170, "/webhdfs/v1/x?op=MKDIRS", method="PUT")
ok(status == 403, f"rust MKDIRS status {status}")
status, _, body = fetch(19170, "/metrics")
ok(status == 200 and b"fs_namesystem_files_total" in body, "rust /metrics")
status, _, body = fetch(19170, "/dfshealth.html")
ok(b"Volume Failures" in body and b"Startup Progress" in body, "rust health tabs")
status, _, _ = fetch(19170, "/not-a-page")
ok(status == 404, "rust unknown path stays 404")
status, _, _ = fetch(19170, "/logLevel", method="POST")
ok(status == 405, f"rust logLevel POST {status}")

print(f"ui checks={checks}")
if checks < 155:
    raise SystemExit(f"ui checks {checks} < 155")
PY
echo "PASS ui"
