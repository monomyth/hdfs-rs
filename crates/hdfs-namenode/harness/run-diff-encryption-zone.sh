#!/bin/bash
# Differential harness for HDFS encryption zones (Java 3.5.0 vs Rust):
#   1. Starts stock Java Hadoop 3.5.0 KMS with AES-128 (ezkey128) and AES-256 (ezkey256) keys.
#   2. Runs DiffEncryptionZone against Java 3.5.0 NN + DN, saves fsimage.
#   3. Runs DiffEncryptionZone against Rust NN + Rust DN, tests cross-client byte-for-byte
#      read/write (Java->Rust & Rust->Java) + hdfs crypto CLI, restarts Rust NN (edit replay),
#      saves fsimage.
#   4. Cross-loads Java 3.5.0 fsimage into Rust NN and verifies.
#   5. Cross-loads Rust fsimage into Java 3.5.0 NN and verifies.
#   6. Diffs all JSON outputs against Java 3.5.0 ground truth.
set -eu
JAVA_HOME="${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(which java)")")")}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hdp/hadoop-3.5.0}"
HADOOP_JARS="$HADOOP_HOME/share/hadoop"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/diff-ez.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="hdfs"
export PATH="$HOME/.rustup/toolchains/stable-x86_64-unknown-linux-gnu/bin:$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"
ip link set lo up 2>/dev/null || true
rm -rf "$ROOT"
mkdir -p "$ROOT"/{classes,kms-conf,kms-logs,kms-tmp,java-conf,java-nn,java-dn,java-tmp,java-logs,rust-conf,rust-nn,rust-jn,rust-dn,rust-tmp,rust-logs,cross-r-conf,cross-r-nn,cross-r-jn,cross-j-conf,cross-j-nn}

CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$HADOOP_JARS/client/*:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffEncryptionZone.java"

cd "$REPO"
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  cargo build -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode -p hdfs-cli --bin hdfs
fi
NN_BIN="${NN_BIN:-$REPO/target/debug/hdfs-namenode}"
DN_BIN="${DN_BIN:-$REPO/target/debug/hdfs-datanode}"
HDFS_BIN="${HDFS_BIN:-$REPO/target/debug/hdfs}"

PIDS=()
stop_all() {
  for pid in "${PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  wait "${PIDS[@]:-}" 2>/dev/null || true
  PIDS=()
}
trap stop_all EXIT

wait_port() {
  for i in $(seq 1 120); do
    (echo > "/dev/tcp/$1/$2") 2>/dev/null && return 0
    sleep 0.25
  done
  echo "$1:$2 did not listen" >&2
  return 1
}

seed_jn_version() {
  python3 - "$1" "$2" <<'PY'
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
}

# 0. Start stock Java Hadoop 3.5.0 KMS
KMS_PORT=26100
KMS_URI="kms://http@127.0.0.1:$KMS_PORT/kms"
cp "$HADOOP_HOME/etc/hadoop/kms-acls.xml" "$ROOT/kms-conf/"
cp "$HADOOP_HOME/etc/hadoop/kms-log4j.properties" "$ROOT/kms-conf/"
echo '<configuration/>' > "$ROOT/kms-conf/core-site.xml"
echo "secret" > "$ROOT/kms-conf/kms.keystore.password"
cat > "$ROOT/kms-conf/kms-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>hadoop.kms.key.provider.uri</name><value>jceks://file@$ROOT/kms.keystore</value></property>
  <property><name>hadoop.security.keystore.java-keystore-provider.password-file</name><value>kms.keystore.password</value></property>
  <property><name>hadoop.kms.authentication.type</name><value>simple</value></property>
  <property><name>hadoop.kms.proxyuser.hdfs.hosts</name><value>*</value></property>
  <property><name>hadoop.kms.proxyuser.hdfs.users</name><value>*</value></property>
  <property><name>hadoop.kms.proxyuser.hdfs.groups</name><value>*</value></property>
</configuration>
XML
HADOOP_CONF_DIR="$ROOT/kms-conf" KMS_HTTP_PORT=$KMS_PORT HADOOP_LOG_DIR="$ROOT/kms-logs" KMS_TEMP="$ROOT/kms-tmp"   "$HADOOP_HOME/bin/hadoop" kms > "$ROOT/kms-logs/kms.log" 2>&1 &
KMS_PID=$!; PIDS+=($KMS_PID)
wait_port 127.0.0.1 $KMS_PORT
for i in $(seq 1 40); do
  curl -sf "http://127.0.0.1:$KMS_PORT/kms/v1/keys/names?user.name=hdfs" >/dev/null 2>&1 && break
  sleep 0.25
done
curl -sf -X POST -H "Content-Type: application/json"   -d '{"name":"ezkey128","cipher":"AES/CTR/NoPadding","length":128}'   "http://127.0.0.1:$KMS_PORT/kms/v1/keys?user.name=hdfs" >/dev/null
curl -sf -X POST -H "Content-Type: application/json"   -d '{"name":"ezkey256","cipher":"AES/CTR/NoPadding","length":256}'   "http://127.0.0.1:$KMS_PORT/kms/v1/keys?user.name=hdfs" >/dev/null
echo "KMS ready with ezkey128 and ezkey256"

write_conf() {
  local conf_dir="$1" nn_dir="$2" dn_dir="$3" tmp_dir="$4" rpc_port="$5" http_port="$6" dn_port="$7" dn_http="$8" dn_ipc="$9"
  printf '127.0.0.1\nlocalhost\n' > "$conf_dir/hosts"
  cat > "$conf_dir/log4j.properties" <<'LOG4J'
log4j.rootLogger=WARN, console
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.target=System.err
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{ISO8601} %p %c{1}: %m%n
LOG4J
  cat > "$conf_dir/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:$rpc_port</value></property>
  <property><name>hadoop.tmp.dir</name><value>$tmp_dir</value></property>
  <property><name>hadoop.security.key.provider.path</name><value>$KMS_URI</value></property>
  <property><name>fs.trash.interval</name><value>10</value></property>
</configuration>
XML
  cat > "$conf_dir/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>file://$nn_dir</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$dn_dir</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:$rpc_port</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:$http_port</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:$dn_port</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:$dn_http</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:$dn_ipc</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.replication.min</name><value>1</value></property>
  <property><name>dfs.blocksize</name><value>131072</value></property>
  <property><name>dfs.namenode.fs-limits.min-block-size</name><value>131072</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.acls.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.xattrs.enabled</name><value>true</value></property>
  <property><name>dfs.webhdfs.enabled</name><value>true</value></property>
</configuration>
XML
}

# 1. Java 3.5.0 NN + DN
write_conf "$ROOT/java-conf" "$ROOT/java-nn" "$ROOT/java-dn" "$ROOT/java-tmp" 26220 26270 26266 26264 26267
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterid CID-ez-diff > "$ROOT/java-logs/format.log" 2>&1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffEncryptionZone run-java-nn x > "$ROOT/java-logs/nn.log" 2>&1 &
J_NN=$!; PIDS+=($J_NN)
wait_port 127.0.0.1 26220
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$CP" org.apache.hadoop.hdfs.server.datanode.DataNode > "$ROOT/java-logs/dn.log" 2>&1 &
J_DN=$!; PIDS+=($J_DN)
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffEncryptionZone wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffEncryptionZone main "http://127.0.0.1:26270" > "$ROOT/java-main.json"
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffEncryptionZone save-ns
java "${JOPTS[@]}" -cp "$ROOT/java-conf:$ROOT/classes:$CP" DiffEncryptionZone verify > "$ROOT/java-verify.json"
kill $J_DN $J_NN 2>/dev/null || true
wait $J_DN $J_NN 2>/dev/null || true
echo "Java reference run complete"

# 2. Rust NN + Rust DN
write_conf "$ROOT/rust-conf" "$ROOT/rust-nn" "$ROOT/rust-dn" "$ROOT/rust-tmp" 26320 26370 26366 26364 26367
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-ez-diff > "$ROOT/rust-logs/format.log" 2>&1
seed_jn_version "$ROOT/rust-nn/current/VERSION" "$ROOT/rust-jn/current/VERSION"
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" --journal "$ROOT/rust-jn" > "$ROOT/rust-logs/nn.log" 2>&1 &
R_NN=$!; PIDS+=($R_NN)
wait_port 127.0.0.1 26320
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone activate 127.0.0.1:26320
HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/rust-logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" > "$ROOT/rust-logs/dn.log" 2>&1 &
R_DN=$!; PIDS+=($R_DN)
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone main "http://127.0.0.1:26370" > "$ROOT/rust-main.json"

# 2b. Cross-client byte-for-byte parity (Java writes -> Rust reads, Rust writes -> Java reads)
echo "Checking Java->Rust and Rust->Java byte-for-byte crypto parity..."
JAVA_MULTI_SHA=$(java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone read-sha /ez1/multi.bin)
RUST_MULTI_SHA=$(HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" dfs -cat /ez1/multi.bin | sha256sum | awk '{print $1}')
[ "$JAVA_MULTI_SHA" = "$RUST_MULTI_SHA" ] || { echo "MISMATCH Java->Rust AES-128: $JAVA_MULTI_SHA vs $RUST_MULTI_SHA"; exit 1; }

JAVA_256_SHA=$(java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone read-sha /ez2_renamed/big256.bin)
RUST_256_SHA=$(HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" dfs -cat /ez2_renamed/big256.bin | sha256sum | awk '{print $1}')
[ "$JAVA_256_SHA" = "$RUST_256_SHA" ] || { echo "MISMATCH Java->Rust AES-256: $JAVA_256_SHA vs $RUST_256_SHA"; exit 1; }

dd if=/dev/urandom of="$ROOT/from_rust128.bin" bs=1000 count=275 2>/dev/null
dd if=/dev/urandom of="$ROOT/from_rust256.bin" bs=1000 count=195 2>/dev/null
EXP_R128=$(sha256sum "$ROOT/from_rust128.bin" | awk '{print $1}')
EXP_R256=$(sha256sum "$ROOT/from_rust256.bin" | awk '{print $1}')
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" dfs -put "$ROOT/from_rust128.bin" /ez1/from_rust128.bin
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" dfs -put "$ROOT/from_rust256.bin" /ez2_renamed/from_rust256.bin
GOT_R128=$(java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone read-sha /ez1/from_rust128.bin)
GOT_R256=$(java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone read-sha /ez2_renamed/from_rust256.bin)
[ "$EXP_R128" = "$GOT_R128" ] || { echo "MISMATCH Rust->Java AES-128: $EXP_R128 vs $GOT_R128"; exit 1; }
[ "$EXP_R256" = "$GOT_R256" ] || { echo "MISMATCH Rust->Java AES-256: $EXP_R256 vs $GOT_R256"; exit 1; }

# 2c. Test Rust hdfs crypto CLI subcommands
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" crypto -listZones | grep -q "/ez1"
HADOOP_CONF_DIR="$ROOT/rust-conf" "$HDFS_BIN" crypto -getFileEncryptionInfo -path /ez1/multi.bin | grep -q "AES/CTR/NoPadding"
echo "Cross-client crypto + CLI parity OK!"

# 2d. Restart Rust NN to test edit-log replay, then save fsimage
kill $R_NN 2>/dev/null || true
wait $R_NN 2>/dev/null || true
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/rust-conf/core-site.xml" --hdfs-site "$ROOT/rust-conf/hdfs-site.xml" --journal "$ROOT/rust-jn" > "$ROOT/rust-logs/nn-replay.log" 2>&1 &
R_NN=$!; PIDS+=($R_NN)
wait_port 127.0.0.1 26320
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone activate 127.0.0.1:26320
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone wait-dn 1
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone verify > "$ROOT/rust-replay.json"
REPLAY_SHA=$(java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone read-sha /ez1/multi.bin)
[ "$JAVA_MULTI_SHA" = "$REPLAY_SHA" ] || { echo "MISMATCH after edit replay!"; exit 1; }
java "${JOPTS[@]}" -cp "$ROOT/rust-conf:$ROOT/classes:$CP" DiffEncryptionZone save-ns
kill $R_DN $R_NN 2>/dev/null || true
wait $R_DN $R_NN 2>/dev/null || true
echo "Rust edit replay + saveNamespace complete"

# 3. Cross-load Java 3.5.0 fsimage into Rust NN
write_conf "$ROOT/cross-r-conf" "$ROOT/cross-r-nn" "$ROOT/java-dn" "$ROOT/rust-tmp" 26420 26470 26466 26464 26467
mkdir -p "$ROOT/cross-r-nn/current"
cp "$ROOT/java-nn/current/VERSION" "$ROOT/cross-r-nn/current/"
JAVA_IMG="$(ls -1 "$ROOT/java-nn/current"/fsimage_[0-9]* | grep -v md5 | sort | tail -1)"
cp "$JAVA_IMG" "$JAVA_IMG.md5" "$ROOT/cross-r-nn/current/"
cp "$ROOT/java-nn/current/seen_txid" "$ROOT/cross-r-nn/current/"
seed_jn_version "$ROOT/cross-r-nn/current/VERSION" "$ROOT/cross-r-jn/current/VERSION"
HADOOP_LOG_DIR="$ROOT/rust-logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/cross-r-conf/core-site.xml" --hdfs-site "$ROOT/cross-r-conf/hdfs-site.xml" --journal "$ROOT/cross-r-jn" > "$ROOT/rust-logs/cross-r.log" 2>&1 &
CR_NN=$!; PIDS+=($CR_NN)
wait_port 127.0.0.1 26420
java "${JOPTS[@]}" -cp "$ROOT/cross-r-conf:$ROOT/classes:$CP" DiffEncryptionZone activate 127.0.0.1:26420
java "${JOPTS[@]}" -cp "$ROOT/cross-r-conf:$ROOT/classes:$CP" DiffEncryptionZone verify > "$ROOT/cross-java-into-rust.json"
kill $CR_NN 2>/dev/null || true
wait $CR_NN 2>/dev/null || true
echo "Cross-load Java->Rust fsimage complete"

# 4. Cross-load Rust fsimage into Java 3.5.0 NN
write_conf "$ROOT/cross-j-conf" "$ROOT/cross-j-nn" "$ROOT/rust-dn" "$ROOT/java-tmp" 26520 26570 26566 26564 26567
mkdir -p "$ROOT/cross-j-nn/current"
cp "$ROOT/rust-nn/current/VERSION" "$ROOT/cross-j-nn/current/"
RUST_IMG="$(ls -1 "$ROOT/rust-nn/current"/fsimage_[0-9]* | grep -v md5 | sort | tail -1)"
cp "$RUST_IMG" "$RUST_IMG.md5" "$ROOT/cross-j-nn/current/"
RUST_TXID="$(basename "$RUST_IMG" | sed 's/fsimage_0*//')"
echo "${RUST_TXID:-1}" > "$ROOT/cross-j-nn/current/seen_txid"
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$ROOT/classes:$CP" DiffEncryptionZone run-java-nn x > "$ROOT/java-logs/cross-j.log" 2>&1 &
CJ_NN=$!; PIDS+=($CJ_NN)
wait_port 127.0.0.1 26520
java "${JOPTS[@]}" -cp "$ROOT/cross-j-conf:$ROOT/classes:$CP" DiffEncryptionZone verify > "$ROOT/cross-rust-into-java.json"
kill $CJ_NN 2>/dev/null || true
wait $CJ_NN 2>/dev/null || true
echo "Cross-load Rust->Java fsimage complete"

# 5. Diff all JSON outputs against Java 3.5.0 ground truth
python3 - "$ROOT" <<'PY'
import json, sys
from pathlib import Path
root = Path(sys.argv[1])
def load(name):
    return json.loads((root / name).read_text())
j_main = load("java-main.json")
r_main = load("rust-main.json")
j_ver = load("java-verify.json")
r_rep = load("rust-replay.json")
c_jr = load("cross-java-into-rust.json")
c_rj = load("cross-rust-into-java.json")

diffs = []
def cmp(label, a, b):
    if a != b:
        diffs.append((label, a, b))

for k in sorted(set(j_main) | set(r_main)):
    cmp(f"main.{k}", j_main.get(k), r_main.get(k))
cmp("replay", j_ver, r_rep)
cmp("cross_java_into_rust", j_ver, c_jr)
cmp("cross_rust_into_java", j_ver, c_rj)

if diffs:
    print("DIFFS FOUND:", len(diffs))
    for label, a, b in diffs:
        print(f"--- {label} ---")
        print("  JAVA:", json.dumps(a, sort_keys=True))
        print("  RUST:", json.dumps(b, sort_keys=True))
    sys.exit(1)
print("ALL 4 DIFFERENTIAL CHECKS MATCH JAVA 3.5.0 EXACTLY (0 diffs)!")
PY
