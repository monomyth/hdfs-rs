#!/bin/bash
# Side-by-side standby check against a local Java 3.5.0 NameNode.
#
# JDK 17 and the Hadoop 3.5.0 tarball are used in place. Nothing is installed
# on the host and nothing is started on the cluster. Java nn1 in this temp
# quorum is the active. The Rust process only reads the journal directories
# and writes a checkpoint under a temp name directory.
#
# The standby reader uses the fence branch's segment scan (finalized names,
# in-progress files, and the preallocated tail). This script stays on that
# stack.
#
# Shared limits, same as Java for this workload:
# - ACLs, xattrs, snapshots, delegation tokens, and erasure-coding policy
#   edits are not part of the workload. An opcode this standby cannot apply
#   still fails the checkpoint and leaves the previous image.
# - A second upload of an image the active already stored for that txid is
#   rejected. Java's ImageServlet does the same.
# - This one-shot standby does not call rollEdits. It reads the open segment,
#   which is the in-progress tail TestEditLogTailer covers. The periodic roll
#   is a separate Java thread (dfs.ha.log-roll.period) and is not required to
#   see committed bytes.
# - Raw fsimage bytes are not the check. OfflineImageViewer records, the name
#   section, and the section list are.
#
# Hadoop tests this stands in for (they construct a Java NameNode in-process,
# so they cannot be pointed at this binary):
# - TestEditLogTailer.testTailer
# - TestEditLogTailer.testStandbyTriggersLogRollsWhenTailInProgressEdits
# - TestStandbyInProgressTail.testTailWithoutCache
# - TestStandbyCheckpoints.testSBNCheckpoints
# - TestStandbyCheckpoints.testCheckpointWhenNoNewTransactionsHappened
# - TestCheckpoint.testCheckpoint
# - TestCheckpoint.testCheckpointSignature
# - TestCheckpoint.testNameNodeImageSendFailWrongDigest
set -u
JAVA_HOME="${JAVA_HOME:-$HOME/jdk/jdk-17}"
HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop/hadoop-3.5.0}"
ROOT="${1:-$(mktemp -d /tmp/nn-standby.XXXXXX)}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
RUST_BIN="${RUST_BIN:-$REPO/target/debug/hdfs-namenode}"
export JAVA_HOME HADOOP_HOME
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"
export HADOOP_OPTS="-Djava.net.preferIPv4Stack=true"
export HADOOP_HEAPSIZE_MAX="${HADOOP_HEAPSIZE_MAX:-192m}"
export HDFS_NAMENODE_OPTS="-Xmx192m -Djava.net.preferIPv4Stack=true"
export HDFS_DATANODE_OPTS="-Xmx128m -Djava.net.preferIPv4Stack=true"
export HDFS_JOURNALNODE_OPTS="-Xmx96m -Djava.net.preferIPv4Stack=true"

PASS=0
FAIL=0
PIDS=()

say() { printf '%s\n' "$*"; }
pass() { PASS=$((PASS + 1)); say "PASS $*"; }
fail() { FAIL=$((FAIL + 1)); say "FAIL $*"; }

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
    s = socket.socket()
    s.settimeout(0.2)
    try:
        s.connect((host, port))
    except OSError:
        time.sleep(0.2)
        continue
    finally:
        s.close()
    sys.exit(0)
print(f"{host}:{port} did not listen", file=sys.stderr)
sys.exit(1)
PY
}

jmx() {
  python3 - "$1" "$2" <<'PY'
import json, sys, urllib.request
port, field = sys.argv[1], sys.argv[2]
url = f"http://127.0.0.1:{port}/jmx?qry=Hadoop:service=NameNode,name={field}"
try:
    with urllib.request.urlopen(url, timeout=3) as resp:
        print(resp.read().decode())
except Exception as err:
    print(err, file=sys.stderr)
    sys.exit(1)
PY
}

wait_state() {
  local port="$1" want="$2"
  python3 - "$port" "$want" <<'PY'
import json, sys, time, urllib.request
port, want = sys.argv[1], sys.argv[2]
deadline = time.time() + 90
url = f"http://127.0.0.1:{port}/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus"
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            body = json.load(resp)
        state = body["beans"][0].get("State", "")
        if state == want:
            sys.exit(0)
    except Exception:
        pass
    time.sleep(0.4)
print(f"{port} did not become {want}", file=sys.stderr)
sys.exit(1)
PY
}

applied_txid() {
  python3 - "$1" <<'PY'
import json, sys, urllib.request
port = sys.argv[1]
fields = (
    "LastWrittenTransactionId",
    "LastAppliedOrWrittenTxId",
    "LastAppliedTxId",
)
url = f"http://127.0.0.1:{port}/jmx"
try:
    with urllib.request.urlopen(url, timeout=5) as resp:
        beans = json.load(resp)["beans"]
except Exception as err:
    print(err, file=sys.stderr)
    sys.exit(1)
found = []
for bean in beans:
    for field in ("LastWrittenTransactionId", "TransactionsSinceLastCheckpoint"):
        if field in bean and bean[field] not in (None, ""):
            found.append(int(bean[field]))
if not found:
    print("no applied txid", file=sys.stderr)
    sys.exit(1)
# LastWrittenTransactionId stays at the startup load on this Hadoop build.
# TransactionsSinceLastCheckpoint is the txid applied on top of an image at 0.
print(max(found))
PY
}

wait_applied_at_least() {
  local port="$1" want="$2"
  python3 - "$port" "$want" <<'PY'
import json, sys, time, urllib.request
port, want = sys.argv[1], int(sys.argv[2])
deadline = time.time() + 90
url = f"http://127.0.0.1:{port}/jmx"
while time.time() < deadline:
    try:
        with urllib.request.urlopen(url, timeout=5) as resp:
            beans = json.load(resp)["beans"]
    except Exception:
        time.sleep(0.4)
        continue
    values = []
    for bean in beans:
        for field in ("LastWrittenTransactionId", "TransactionsSinceLastCheckpoint"):
            if field in bean:
                try:
                    values.append(int(bean[field]))
                except (TypeError, ValueError):
                    pass
    if values and max(values) >= want:
        print(max(values))
        sys.exit(0)
    time.sleep(0.4)
print(f"{port} did not apply txid {want}", file=sys.stderr)
sys.exit(1)
PY
}

committed_txid() {
  python3 - "$1" <<'PY'
import pathlib, struct, sys
path = pathlib.Path(sys.argv[1]) / "current" / "committed-txid"
data = path.read_bytes()
if len(data) < 8:
    print(0)
else:
    print(struct.unpack(">q", data[:8])[0])
PY
}

write_common_site() {
  local file="$1" checkpoint_period="$2" checkpoint_txns="$3"
  cat > "$file" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://ns1</value></property>
  <property><name>hadoop.tmp.dir</name><value>$ROOT/tmp</value></property>
  <property><name>dfs.nameservices</name><value>ns1</value></property>
  <property><name>dfs.ha.namenodes.ns1</name><value>nn1,nn2</value></property>
  <property><name>dfs.namenode.rpc-address.ns1.nn1</name><value>127.0.0.1:14021</value></property>
  <property><name>dfs.namenode.rpc-address.ns1.nn2</name><value>127.0.0.1:14022</value></property>
  <property><name>dfs.namenode.http-address.ns1.nn1</name><value>127.0.0.1:14031</value></property>
  <property><name>dfs.namenode.http-address.ns1.nn2</name><value>127.0.0.1:14032</value></property>
  <property><name>dfs.namenode.shared.edits.dir</name><value>qjournal://127.0.0.1:14001;127.0.0.1:14002;127.0.0.1:14003/ns1</value></property>
  <property><name>dfs.client.failover.proxy.provider.ns1</name><value>org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider</value></property>
  <property><name>dfs.ha.automatic-failover.enabled</name><value>false</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.replication.min</name><value>1</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>dfs.ha.tail-edits.period</name><value>1</value></property>
  <property><name>dfs.ha.log-roll.period</name><value>3600</value></property>
  <property><name>dfs.namenode.checkpoint.period</name><value>$checkpoint_period</value></property>
  <property><name>dfs.namenode.checkpoint.txns</name><value>$checkpoint_txns</value></property>
  <property><name>dfs.namenode.checkpoint.check.period</name><value>$checkpoint_period</value></property>
  <property><name>dfs.namenode.acls.enabled</name><value>false</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:14061</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:14071</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:14081</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file:$ROOT/dn</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
  <property><name>dfs.permissions.superusergroup</name><value>ubuntu</value></property>
</configuration>
XML
}

start_bg() {
  local name="$1"
  local log="$2"
  shift 2
  mkdir -p "$ROOT/pid-$name" "$ROOT/log-$name"
  env HADOOP_PID_DIR="$ROOT/pid-$name" HADOOP_LOG_DIR="$ROOT/log-$name" "$@" >> "$log" 2>&1 &
  PIDS+=("$!")
}

hdfs_as() {
  local conf="$1"
  shift
  HADOOP_CONF_DIR="$conf" hdfs "$@"
}

mkdir -p "$ROOT"/{tmp,dn,jn0,jn1,jn2,nn1,nn2,rust-name,conf-client,conf-nn1,conf-nn2,conf-jn0,conf-jn1,conf-jn2,out}
say "root $ROOT"

write_common_site "$ROOT/conf-client/hdfs-site.xml" 3600 1000000
cp "$ROOT/conf-client/hdfs-site.xml" "$ROOT/conf-nn1/hdfs-site.xml"
cp "$ROOT/conf-client/hdfs-site.xml" "$ROOT/conf-nn2/hdfs-site.xml"
for conf in conf-client conf-nn1 conf-nn2 conf-jn0 conf-jn1 conf-jn2; do
  mkdir -p "$ROOT/$conf"
  cat > "$ROOT/$conf/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://ns1</value></property>
  <property><name>hadoop.tmp.dir</name><value>$ROOT/tmp</value></property>
</configuration>
XML
done
cat >> "$ROOT/conf-nn1/hdfs-site.xml" <<XML
  <property><name>dfs.namenode.name.dir</name><value>file:$ROOT/nn1</value></property>
  <property><name>dfs.ha.namenode.id</name><value>nn1</value></property>
</configuration>
XML
# The copy already closed configuration. Rebuild nn1 and nn2 cleanly.
write_common_site "$ROOT/conf-nn1/hdfs-site.xml" 1 1
cat >> "$ROOT/conf-nn1/hdfs-site.xml" <<XML
  <property><name>dfs.namenode.name.dir</name><value>file:$ROOT/nn1</value></property>
  <property><name>dfs.ha.namenode.id</name><value>nn1</value></property>
</configuration>
XML
# write_common_site already closed the document. Strip the closing tag and append.
python3 - <<PY
from pathlib import Path
for name, extra in {
    "nn1": "file:$ROOT/nn1",
    "nn2": "file:$ROOT/nn2",
}.items():
    path = Path("$ROOT") / f"conf-{name}" / "hdfs-site.xml"
    text = path.read_text()
    text = text.replace("</configuration>", "")
    text += f"""  <property><name>dfs.namenode.name.dir</name><value>{extra}</value></property>
  <property><name>dfs.ha.namenode.id</name><value>{name}</value></property>
</configuration>
"""
    path.write_text(text)
PY

for i in 0 1 2; do
  rpc=$((14001 + i))
  http=$((14011 + i))
  cp "$ROOT/conf-client/hdfs-site.xml" "$ROOT/conf-jn$i/hdfs-site.xml"
  python3 - <<PY
from pathlib import Path
path = Path("$ROOT/conf-jn$i/hdfs-site.xml")
text = path.read_text().replace("</configuration>", "")
text += """  <property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:$rpc</value></property>
  <property><name>dfs.journalnode.http-address</name><value>127.0.0.1:$http</value></property>
  <property><name>dfs.journalnode.edits.dir</name><value>$ROOT/jn$i</value></property>
</configuration>
"""
path.write_text(text)
PY
  start_bg "jn$i" "$ROOT/jn$i.log" env HADOOP_CONF_DIR="$ROOT/conf-jn$i" hdfs journalnode
done
for port in 14001 14002 14003; do
  wait_port 127.0.0.1 "$port" || exit 1
done

if ! hdfs_as "$ROOT/conf-nn1" namenode -format -force -nonInteractive -clusterId CID-standby-harness >> "$ROOT/format.log" 2>&1; then
  say "format failed"
  tail -n 40 "$ROOT/format.log"
  exit 1
fi
start_bg nn1 "$ROOT/nn1.log" env HADOOP_CONF_DIR="$ROOT/conf-nn1" hdfs namenode
wait_port 127.0.0.1 14031 || exit 1
if ! hdfs_as "$ROOT/conf-nn2" namenode -bootstrapStandby -force -nonInteractive >> "$ROOT/bootstrap.log" 2>&1; then
  say "bootstrap failed"
  tail -n 40 "$ROOT/bootstrap.log"
  exit 1
fi
start_bg nn2 "$ROOT/nn2.log" env HADOOP_CONF_DIR="$ROOT/conf-nn2" hdfs namenode
wait_port 127.0.0.1 14032 || exit 1
if ! hdfs_as "$ROOT/conf-client" haadmin -transitionToActive nn1 --forceactive >> "$ROOT/active.log" 2>&1; then
  say "transitionToActive failed"
  tail -n 40 "$ROOT/active.log"
  exit 1
fi
wait_state 14031 active || exit 1
wait_state 14032 standby || exit 1
start_bg dn "$ROOT/dn.log" env HADOOP_CONF_DIR="$ROOT/conf-client" hdfs datanode
wait_port 127.0.0.1 14061 || exit 1

# Leave safemode before the client writes.
CONF="$ROOT/conf-client" python3 - <<'PY' || { say "safemode did not turn off"; exit 1; }
import os, subprocess, sys, time
conf = os.environ["CONF"]
env = dict(os.environ)
env["HADOOP_CONF_DIR"] = conf
deadline = time.time() + 60
last = ""
while time.time() < deadline:
    out = subprocess.run(["hdfs", "dfsadmin", "-safemode", "get"], capture_output=True, text=True, env=env)
    last = out.stdout + out.stderr
    if "Safe mode is OFF" in last:
        sys.exit(0)
    time.sleep(0.5)
print(last, file=sys.stderr)
sys.exit(1)
PY

BASE_TXID="$(applied_txid 14032)"
say "base applied txid $BASE_TXID"
rm -rf "$ROOT/rust-name"
mkdir -p "$ROOT/rust-name"
cp -a "$ROOT/nn2/current" "$ROOT/rust-name/current"
printf '%s\n' "{\"dfs.namenode.name.dir\":\"$ROOT/rust-name\"}" > "$ROOT/rust.json"

printf 'hello\n' > "$ROOT/hello.txt"
printf 'more\n' > "$ROOT/more.txt"
client() {
  if ! timeout 40 env HADOOP_CONF_DIR="$ROOT/conf-client" hdfs "$@" >> "$ROOT/client.log" 2>&1; then
    fail "hdfs $*"
    tail -n 15 "$ROOT/client.log" >&2 || true
    return 0
  fi
}
client dfs -mkdir -p /bench/a /bench/b
client dfs -put -f "$ROOT/hello.txt" /bench/a/hello.txt
client dfs -chmod 640 /bench/a/hello.txt
client dfs -chown ubuntu:ubuntu /bench/a/hello.txt
client dfs -mv /bench/b /bench/c
client dfs -setrep -w 1 /bench/a/hello.txt
client dfs -appendToFile "$ROOT/more.txt" /bench/a/hello.txt
client dfs -touchz /bench/c/empty
client dfs -rm -f /bench/c/empty
client dfsadmin -setQuota 100 /bench/a
client dfsadmin -setSpaceQuota 2g /bench/a
client storagepolicies -setStoragePolicy -path /bench/a -policy HOT
client dfs -truncate 4 /bench/a/hello.txt
client dfsadmin -rollEdits
client dfs -mkdir /bench/inprogress

# Majority committed txid, then the Java standby must catch it.
WANT="$(python3 - <<PY
import pathlib, struct
vals = []
for i in (0, 1, 2):
    data = pathlib.Path("$ROOT") .joinpath(f"jn{i}/ns1/current/committed-txid").read_bytes()
    vals.append(struct.unpack(">q", data[:8])[0] if len(data) >= 8 else 0)
vals.sort()
print(vals[1])
PY
)"
say "committed majority $WANT"
if CAUGHT="$(wait_applied_at_least 14032 "$WANT")"; then
  say "java standby applied $CAUGHT"
else
  CAUGHT="$(applied_txid 14032 || true)"
  say "java standby still at $CAUGHT while journals committed $WANT"
fi

"$RUST_BIN" --config "$ROOT/rust.json" --no-drop-in --standby --dump-tail \
  --upload-to http://127.0.0.1:14031 \
  --journal "$ROOT/jn0/ns1" --journal "$ROOT/jn1/ns1" --journal "$ROOT/jn2/ns1" \
  > "$ROOT/out/rust-tail.txt" 2> "$ROOT/out/rust-tail.err"
RUST_RC=$?
if [ "$RUST_RC" -ne 0 ]; then
  fail "rust standby exit $RUST_RC"
  say "stderr:"
  cat "$ROOT/out/rust-tail.err"
else
  pass "rust standby exit 0"
fi

OEVS=()
for seg in "$ROOT"/jn0/ns1/current/edits_*; do
  [ -f "$seg" ] || continue
  base="$(basename "$seg")"
  if hdfs_as "$ROOT/conf-client" oev -i "$seg" -o "$ROOT/out/$base.xml" -p xml >> "$ROOT/out/oev.log" 2>&1; then
    OEVS+=("$ROOT/out/$base.xml")
  else
    fail "oev $base"
  fi
done

TAIL_ARGS=(--base "$BASE_TXID" --rust "$ROOT/out/rust-tail.txt" --java "${OEVS[@]}" --expect-wrote 1)
if [ -n "${CAUGHT:-}" ]; then
  TAIL_ARGS+=(--java-applied "$CAUGHT")
fi
if python3 "$HERE/compare.py" tail "${TAIL_ARGS[@]}"; then
  pass "tail ops match java oev (TestEditLogTailer.testTailer, TestStandbyInProgressTail.testTailWithoutCache)"
else
  fail "tail ops differ from java oev"
fi

RUST_TXID="$(awk '/^checkpoint /{print $2}' "$ROOT/out/rust-tail.txt" | cut -d= -f2)"
RUST_IMAGE="$ROOT/rust-name/current/fsimage_$(printf '%019d' "$RUST_TXID")"
ACTIVE_IMAGE="$ROOT/nn1/current/fsimage_$(printf '%019d' "$RUST_TXID")"
if grep -q 'wrote=1' "$ROOT/out/rust-tail.txt" && [ -f "$ACTIVE_IMAGE" ] && cmp -s "$RUST_IMAGE" "$ACTIVE_IMAGE"; then
  pass "active stored the uploaded image (TestStandbyCheckpoints.testSBNCheckpoints, TestCheckpoint.testCheckpoint)"
else
  fail "active image does not match the rust upload"
  ls -l "$ROOT/nn1/current" "$ROOT/rust-name/current" >&2 || true
fi

# A wrong digest must not replace the image Java already accepted.
python3 - <<PY
import pathlib, socket
from urllib.parse import quote
image = pathlib.Path("$RUST_IMAGE").read_bytes()
fields = {}
for line in pathlib.Path("$ROOT/rust-name/current/VERSION").read_text().splitlines():
    if "=" not in line or line.strip().startswith("#"):
        continue
    key, value = line.split("=", 1)
    fields[key.strip()] = value.strip()
storage = "{layoutVersion}:{namespaceID}:{cTime}:{clusterID}".format(**fields)
query = (
    f"txid={int('$RUST_TXID') + 1}&storageInfo={quote(storage, safe='')}"
    f"&File-Length={len(image)}&imageFile=IMAGE"
)
crlf = "\r\n"
head = (
    f"PUT /imagetransfer?{query} HTTP/1.1{crlf}"
    f"Host: 127.0.0.1:14031{crlf}"
    f"Content-Type: application/octet-stream{crlf}"
    f"Content-Length: {len(image)}{crlf}"
    f"X-MD5-Digest: {'0' * 32}{crlf}"
    f"Connection: close{crlf}{crlf}"
)
sock = socket.create_connection(("127.0.0.1", 14031), 10)
sock.sendall(head.encode() + image)
data = b""
while True:
    chunk = sock.recv(4096)
    if not chunk:
        break
    data += chunk
sock.close()
status = data.split(b" ", 2)[1].decode() if data.startswith(b"HTTP/") else "none"
pathlib.Path("$ROOT/out/bad-digest.status").write_text(status + "\n")
print(status)
PY
BAD_STATUS="$(cat "$ROOT/out/bad-digest.status" 2>/dev/null || true)"
if [ -n "$BAD_STATUS" ] && [ "$BAD_STATUS" != "200" ] && cmp -s "$RUST_IMAGE" "$ACTIVE_IMAGE"; then
  pass "wrong digest did not replace the active image (TestCheckpoint.testNameNodeImageSendFailWrongDigest) status $BAD_STATUS"
else
  fail "wrong digest upload status $BAD_STATUS changed or matched the stored image"
fi

# No new edits: a second checkpoint does not rewrite.
"$RUST_BIN" --config "$ROOT/rust.json" --no-drop-in --standby --dump-tail \
  --journal "$ROOT/jn0/ns1" --journal "$ROOT/jn1/ns1" --journal "$ROOT/jn2/ns1" \
  > "$ROOT/out/rust-again.txt" 2> "$ROOT/out/rust-again.err"
if python3 "$HERE/compare.py" tail --base "$RUST_TXID" --rust "$ROOT/out/rust-again.txt" \
  --java "${OEVS[@]}" --expect-txid "$RUST_TXID" --expect-wrote 0; then
  pass "no new edits leaves the image (TestStandbyCheckpoints.testCheckpointWhenNoNewTransactionsHappened)"
else
  fail "second checkpoint rewrote or tailed past the image"
fi

# Finalize the in-progress mkdir so the Java tailer, which serves that
# segment over HTTP, checkpoints the same txid the second Rust pass writes.
client dfsadmin -rollEdits
"$RUST_BIN" --config "$ROOT/rust.json" --no-drop-in --standby --dump-tail \
  --journal "$ROOT/jn0/ns1" --journal "$ROOT/jn1/ns1" --journal "$ROOT/jn2/ns1" \
  > "$ROOT/out/rust-final.txt" 2> "$ROOT/out/rust-final.err"
RUST_TXID="$(awk '/^checkpoint /{print $2}' "$ROOT/out/rust-final.txt" | cut -d= -f2)"
RUST_IMAGE="$ROOT/rust-name/current/fsimage_$(printf '%019d' "$RUST_TXID")"
if [ ! -f "$RUST_IMAGE" ]; then
  fail "rust did not write the finalized checkpoint"
  cat "$ROOT/out/rust-final.err" >&2 || true
fi

# Restart the Java standby with checkpointing on so it writes its own image
# from the same base. nn1 stays active. The NameNode process does not keep
# the conf directory in its argv; the environment does.
python3 - <<'PY'
import os, signal, socket, time
for pid in os.listdir("/proc"):
    if not pid.isdigit():
        continue
    try:
        env = open(f"/proc/{pid}/environ", "rb").read().replace(b"\0", b"\n").decode(errors="replace")
        cmd = open(f"/proc/{pid}/cmdline", "rb").read().replace(b"\0", b" ").decode(errors="replace")
    except OSError:
        continue
    if "conf-nn2" in env and "NameNode" in cmd:
        os.kill(int(pid), signal.SIGTERM)
deadline = time.time() + 20
while time.time() < deadline:
    sock = socket.socket()
    sock.settimeout(0.2)
    try:
        sock.connect(("127.0.0.1", 14032))
    except OSError:
        break
    finally:
        sock.close()
    time.sleep(0.2)
else:
    raise SystemExit("nn2 did not release 14032")
PY
# Rewrite nn2 checkpoint thresholds and start it again on the same name dir.
python3 - <<PY
from pathlib import Path
path = Path("$ROOT/conf-nn2/hdfs-site.xml")
text = path.read_text()
text = text.replace(
    "<name>dfs.namenode.checkpoint.period</name><value>3600</value>",
    "<name>dfs.namenode.checkpoint.period</name><value>1</value>",
)
text = text.replace(
    "<name>dfs.namenode.checkpoint.txns</name><value>1000000</value>",
    "<name>dfs.namenode.checkpoint.txns</name><value>1</value>",
)
text = text.replace(
    "<name>dfs.namenode.checkpoint.check.period</name><value>3600</value>",
    "<name>dfs.namenode.checkpoint.check.period</name><value>1</value>",
)
path.write_text(text)
PY
start_bg nn2b "$ROOT/nn2-checkpoint.log" env HADOOP_CONF_DIR="$ROOT/conf-nn2" hdfs namenode
wait_port 127.0.0.1 14032
wait_state 14032 standby
wait_applied_at_least 14032 "$RUST_TXID" >/dev/null
python3 - <<PY
import time
from pathlib import Path
want = f"fsimage_{int('$RUST_TXID'):019d}"
current = Path("$ROOT/nn2/current")
deadline = time.time() + 90
while time.time() < deadline:
    if (current / want).is_file() and (current / f"{want}.md5").is_file():
        raise SystemExit(0)
    time.sleep(0.5)
print("java standby did not write", want, file=__import__("sys").stderr)
raise SystemExit(1)
PY
JAVA_IMAGE="$ROOT/nn2/current/fsimage_$(printf '%019d' "$RUST_TXID")"
hdfs_as "$ROOT/conf-client" oiv -i "$JAVA_IMAGE" -o "$ROOT/out/java-image.xml" -p XML >> "$ROOT/out/oiv.log" 2>&1
hdfs_as "$ROOT/conf-client" oiv -i "$RUST_IMAGE" -o "$ROOT/out/rust-image.xml" -p XML >> "$ROOT/out/oiv.log" 2>&1
if python3 "$HERE/compare.py" image \
  --java-xml "$ROOT/out/java-image.xml" --rust-xml "$ROOT/out/rust-image.xml" \
  --java-image "$JAVA_IMAGE" --rust-image "$RUST_IMAGE"; then
  pass "checkpoint image matches java oiv (TestStandbyCheckpoints.testSBNCheckpoints, TestCheckpoint.testCheckpointSignature)"
else
  fail "checkpoint image differs from java"
fi

say "passed $PASS failed $FAIL"
say "logs $ROOT"
if [ "$FAIL" -ne 0 ]; then
  exit 1
fi
