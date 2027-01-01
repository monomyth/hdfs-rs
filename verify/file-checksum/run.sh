#!/bin/bash
set -eu
PYTHON=python3
ROOT="${SE133_ROOT:-/tmp/hdfs-file-checksum-$$}"
if [ -e "$ROOT" ]; then echo "refusing to reuse $ROOT" >&2; exit 1; fi
mkdir -p "$ROOT"/{classes,conf,nn,dn,kms,kms-tmp,tmp,logs,httpfs-temp}

python3 - <<'PY'
import socket
for port in (38320,38370,38366,38364,38367,38500,38501,38502,38700):
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        s.bind(("127.0.0.1", port))
    except OSError as e:
        raise SystemExit(f"test port {port} is unavailable: {e}")
    finally:
        s.close()
PY
HADOOP_HOME=${HADOOP_HOME:-/tmp/hdp/hadoop-3.5.0}
HERE=$(cd "$(dirname "$0")" && pwd)
HADOOP_JARS="$HADOOP_HOME/share/hadoop"
CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" "$HADOOP_JARS/kms" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' 2>/dev/null | sort | tr '
' ':')"

BIN=${1:-"$HERE/../../target/debug"}
NN_BIN="$BIN/hdfs-namenode"
DN_BIN="$BIN/hdfs-datanode"
HTTPFS_BIN="$BIN/hdfs-httpfs"
CLI_BIN="$BIN/hdfs"

javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffChecksum.java" "$HERE/SetupCluster.java"

cat > "$ROOT/conf/log4j.properties" <<'EOF'
log4j.rootLogger=WARN, console
log4j.appender.console=org.apache.log4j.ConsoleAppender
log4j.appender.console.target=System.err
log4j.appender.console.layout=org.apache.log4j.PatternLayout
log4j.appender.console.layout.ConversionPattern=%d{ISO8601} %p %c{1}: %m%n
EOF

cat > "$ROOT/conf/core-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:38320</value></property>
  <property><name>hadoop.tmp.dir</name><value>$ROOT/tmp</value></property>
  <property><name>hadoop.security.key.provider.path</name><value>kms://http@127.0.0.1:38700/kms</value></property>
  <property><name>hadoop.proxyuser.hdfs.hosts</name><value>*</value></property>
  <property><name>hadoop.proxyuser.hdfs.groups</name><value>*</value></property>
</configuration>
EOF

cat > "$ROOT/conf/hdfs-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>file://$ROOT/nn</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$ROOT/dn</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:38320</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:38370</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:38366</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:38364</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:38367</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.replication.min</name><value>1</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>dfs.namenode.fs-limits.min-block-size</name><value>65536</value></property>
  <property><name>dfs.blocksize</name><value>134217728</value></property>
  <property><name>dfs.permissions.enabled</name><value>true</value></property>
  <property><name>dfs.namenode.acls.enabled</name><value>true</value></property>
  <property><name>dfs.encryption.key.provider.uri</name><value>kms://http@127.0.0.1:38700/kms</value></property>
</configuration>
EOF

cat > "$ROOT/conf/httpfs-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>httpfs.http.port</name><value>38500</value></property>
  <property><name>httpfs.http.hostname</name><value>127.0.0.1</value></property>
  <property><name>httpfs.proxyuser.hdfs.hosts</name><value>*</value></property>
  <property><name>httpfs.proxyuser.hdfs.groups</name><value>*</value></property>
  <property><name>httpfs.hadoop.config.dir</name><value>$ROOT/conf</value></property>
</configuration>
EOF

cat > "$ROOT/conf/kms-site.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>hadoop.kms.key.provider.uri</name><value>jceks://file@$ROOT/kms/kms.keystore</value></property>
  <property><name>hadoop.security.keystore.java-keystore-provider.password-file</name><value>kms.keystore.password</value></property>
  <property><name>hadoop.kms.http.port</name><value>38700</value></property>
  <property><name>hadoop.kms.http.host</name><value>127.0.0.1</value></property>
  <property><name>hadoop.kms.authentication.type</name><value>simple</value></property>
  <property><name>hadoop.kms.acl.CREATE</name><value>*</value></property>
  <property><name>hadoop.kms.acl.DELETE</name><value>*</value></property>
  <property><name>hadoop.kms.acl.ROLLOVER</name><value>*</value></property>
  <property><name>hadoop.kms.acl.GET</name><value>*</value></property>
  <property><name>hadoop.kms.acl.GET_KEYS</name><value>*</value></property>
  <property><name>hadoop.kms.acl.GET_METADATA</name><value>*</value></property>
  <property><name>hadoop.kms.acl.SET_KEY_MATERIAL</name><value>*</value></property>
  <property><name>hadoop.kms.acl.GENERATE_EEK</name><value>*</value></property>
  <property><name>hadoop.kms.acl.DECRYPT_EEK</name><value>*</value></property>
  <property><name>hadoop.kms.proxyuser.hdfs.hosts</name><value>*</value></property>
  <property><name>hadoop.kms.proxyuser.hdfs.groups</name><value>*</value></property>
  <property><name>hadoop.kms.proxyuser.box.hosts</name><value>*</value></property>
  <property><name>hadoop.kms.proxyuser.box.groups</name><value>*</value></property>
</configuration>
EOF

cat > "$ROOT/conf/kms-acls.xml" <<EOF
<?xml version="1.0"?>
<configuration>
  <property><name>default.key.acl.MANAGEMENT</name><value>*</value></property>
  <property><name>default.key.acl.GENERATE_EEK</name><value>*</value></property>
  <property><name>default.key.acl.DECRYPT_EEK</name><value>*</value></property>
  <property><name>default.key.acl.READ</name><value>*</value></property>
</configuration>
EOF

printf 'httpfs-diff-secret' > "$ROOT/conf/httpfs-signature.secret"
printf 'kms-diff-secret' > "$ROOT/conf/kms.keystore.password"

JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
export HADOOP_USER_NAME=hdfs
export HADOOP_CONF_DIR="$ROOT/conf"

PIDS=()
cleanup() {
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
cleanup_and_remove() {
  cleanup
  if [ -z "${SE133_ROOT:-}" ]; then rm -rf "$ROOT"; fi
}
trap cleanup_and_remove EXIT

# 1. Start Stock Java KMS 3.5.0
java "${JOPTS[@]}" \
  -Dlog4j.configuration="file://$ROOT/conf/log4j.properties" \
  -Dkms.home.dir="$HADOOP_HOME/share/hadoop/common" \
  -Dkms.config.dir="$ROOT/conf" \
  -Dkms.log.dir="$ROOT/logs" \
  -Dkms.temp.dir="$ROOT/kms-tmp" \
  -cp "$ROOT/conf:$CP" \
  org.apache.hadoop.crypto.key.kms.server.KMSWebServer >"$ROOT/logs/kms.log" 2>&1 &
PIDS+=($!)
for i in $(seq 1 120); do curl -s -o /dev/null "http://127.0.0.1:38700/kms/v1/keys?user.name=hdfs" && break; sleep 0.25; done

# Create encryption key k1
curl -sS -X POST -H "Content-Type: application/json" \
  -d '{"name":"k1","cipher":"AES/CTR/NoPadding","length":128}' \
  "http://127.0.0.1:38700/kms/v1/keys?user.name=hdfs" >"$ROOT/logs/key-create.json"

# 2. Format & start Rust NameNode (HA mode with local journal)
mkdir -p "$ROOT/jn/current"
java "${JOPTS[@]}" -cp "$ROOT/conf:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId CID-httpfs-diff >"$ROOT/logs/nn-format.log" 2>&1
sed 's/storageType=NAME_NODE/storageType=JOURNAL_NODE/' "$ROOT/nn/current/VERSION" > "$ROOT/jn/current/VERSION"
HADOOP_LOG_DIR="$ROOT/logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/conf/core-site.xml" --hdfs-site "$ROOT/conf/hdfs-site.xml" --journal "$ROOT/jn" >"$ROOT/logs/nn.log" 2>&1 &
PIDS+=($!)
for i in $(seq 1 80); do (echo > /dev/tcp/127.0.0.1/38320) 2>/dev/null && break; sleep 0.25; done
java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" SetupCluster activate "127.0.0.1:38320"

# 3. Start Rust DataNode
HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$ROOT/logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$ROOT/conf/core-site.xml" --hdfs-site "$ROOT/conf/hdfs-site.xml" >"$ROOT/logs/dn.log" 2>&1 &
PIDS+=($!)
java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" SetupCluster wait-dn "hdfs://127.0.0.1:38320" 1

# Create encryption zone /ez
java "${JOPTS[@]}" -cp "$ROOT/conf:$ROOT/classes:$CP" SetupCluster setup-ez "hdfs://127.0.0.1:38320" "kms://http@127.0.0.1:38700/kms"


"$HTTPFS_BIN" --config-dir "$ROOT/conf" --host 127.0.0.1 --port 38501 >"$ROOT/logs/rust-httpfs.log" 2>&1 &
HTTPFS_PID=$!
PIDS+=("$HTTPFS_PID")

mkdir -p "$ROOT/conf-composite"
cp "$ROOT"/conf/*.xml "$ROOT/conf-composite/"
cp "$ROOT/conf/log4j.properties" "$ROOT/conf/httpfs-signature.secret" "$ROOT/conf-composite/"
"$PYTHON" - "$ROOT/conf-composite/hdfs-site.xml" <<'PY'
import sys
p=sys.argv[1]
import os
h=os.path.join(os.path.dirname(p),"httpfs-site.xml")
old=open(h).read()
open(h,"w").write(old.replace("<value>"+os.path.dirname(os.path.dirname(p))+"/conf</value>","<value>"+os.path.dirname(p)+"</value>"))
s=open(p).read()
s=s.replace("</configuration>","<property><name>dfs.checksum.combine.mode</name><value>COMPOSITE_CRC</value></property></configuration>")
open(p,"w").write(s)
PY
"$HTTPFS_BIN" --config-dir "$ROOT/conf-composite" --host 127.0.0.1 --port 38502 >"$ROOT/logs/rust-httpfs-composite.log" 2>&1 &
PIDS+=($!)
for port in 38501 38502; do
 for i in $(seq 1 80); do (echo > /dev/tcp/127.0.0.1/$port) 2>/dev/null && break; sleep 0.25; done
done

export ROOT CP
export CLI_BIN
java "${JOPTS[@]}" -Xmx512m -cp "$ROOT/conf:$ROOT/classes:$CP" DiffChecksum create hdfs://127.0.0.1:38320
"$PYTHON" "$HERE/compare.py"
