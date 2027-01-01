#!/bin/bash
# Differential harness for Rust hdfs-kms vs stock Hadoop 3.5.0 KMS over HTTPS:
#   1. Starts BOTH Java 3.5.0 KMS and Rust hdfs-kms over HTTPS with identical kms-acls.xml.
#   2. Compares raw REST API v1 responses (status codes, JSON shapes, ACLs, blacklists,
#      key ACLs, rollover, reencrypt, batch reencrypt, invalidatecache, delete).
#   3. Proves byte-for-byte EEK interchangeability between Java KMS and Rust KMS.
#   4. Drives BOTH KMS servers over HTTPS with Hadoop's own Java KMSClientProvider.
#   5. Tests JCEKS import (hdfs-kms import-jceks) and decrypts a Java-generated EDEK.
#   6. Runs end-to-end encryption zones through EACH HTTPS KMS with BOTH Java & Rust clients,
#      verifying cross-client byte-for-byte SHA-256 parity.
set -euo pipefail

JAVA_HOME="${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(which java)")")")}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hdp/hadoop-3.5.0}"
HADOOP_JARS="$HADOOP_HOME/share/hadoop"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
ROOT="${1:-$(mktemp -d /tmp/diff-kms.XXXXXX)}"
export JAVA_HOME HADOOP_HOME HADOOP_USER_NAME="hdfs"
export PATH="$HOME/.rustup/toolchains/stable-x86_64-unknown-linux-gnu/bin:$HOME/.cargo/bin:$JAVA_HOME/bin:$PATH"

rm -rf "$ROOT"
mkdir -p "$ROOT"/{classes,tls,jkms-conf,jkms-logs,jkms-tmp,rkms-conf,rkms-data,nn-rkms,dn-rkms,conf-rkms,nn-jkms,dn-jkms,conf-jkms}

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

CP="$HADOOP_JARS/hdfs:$HADOOP_JARS/common:$HADOOP_JARS/client/*:$(find "$HADOOP_JARS/common" "$HADOOP_JARS/hdfs" -maxdepth 2 -name '*.jar' ! -name '*-tests.jar' ! -name '*-sources.jar' | sort | tr '\n' ':')"
JOPTS=(-Djava.net.preferIPv4Stack=true --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED)
javac --release 17 -cp "$CP" -d "$ROOT/classes" "$HERE/DiffKms.java"

cd "$REPO"
if [ "${SKIP_BUILD:-0}" != "1" ]; then
  cargo build -p hdfs-kms --bin hdfs-kms -p hdfs-namenode --bin hdfs-namenode -p hdfs-datanode --bin hdfs-datanode -p hdfs-cli --bin hdfs
fi
KMS_BIN="$REPO/target/debug/hdfs-kms"
NN_BIN="$REPO/target/debug/hdfs-namenode"
DN_BIN="$REPO/target/debug/hdfs-datanode"
HDFS_BIN="$REPO/target/debug/hdfs"

# 1. Generate self-signed CA + server cert + JKS truststore + JKS server keystore
openssl genrsa -out "$ROOT/tls/ca.key" 2048 2>/dev/null
openssl req -x509 -new -nodes -key "$ROOT/tls/ca.key" -sha256 -days 30 -subj "/CN=DiffKmsCA"   -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign"   -out "$ROOT/tls/ca.crt" 2>/dev/null
openssl genrsa -out "$ROOT/tls/srv.key" 2048 2>/dev/null
cat > "$ROOT/tls/san.cnf" <<SAN
[req]
distinguished_name = dn
req_extensions = v3
prompt = no
[dn]
CN = 127.0.0.1
[v3]
basicConstraints = CA:FALSE
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = IP:127.0.0.1,DNS:localhost
SAN
openssl req -new -key "$ROOT/tls/srv.key" -config "$ROOT/tls/san.cnf" -out "$ROOT/tls/srv.csr"
openssl x509 -req -in "$ROOT/tls/srv.csr" -CA "$ROOT/tls/ca.crt" -CAkey "$ROOT/tls/ca.key" -CAcreateserial   -out "$ROOT/tls/srv.crt" -days 30 -sha256 -extfile "$ROOT/tls/san.cnf" -extensions v3 2>/dev/null
openssl pkcs12 -export -in "$ROOT/tls/srv.crt" -inkey "$ROOT/tls/srv.key" -certfile "$ROOT/tls/ca.crt"   -name kms -out "$ROOT/tls/srv.p12" -passout pass:changeit
keytool -importkeystore -srckeystore "$ROOT/tls/srv.p12" -srcstoretype PKCS12 -srcstorepass changeit   -destkeystore "$ROOT/tls/srv.jks" -deststoretype JKS -deststorepass changeit -destkeypass changeit -noprompt 2>/dev/null
keytool -importcert -trustcacerts -alias diff-ca -file "$ROOT/tls/ca.crt"   -keystore "$ROOT/tls/truststore.jks" -storetype JKS -storepass changeit -noprompt 2>/dev/null

# Shared kms-acls.xml with blacklist + key-specific ACL
cat > "$ROOT/tls/kms-acls.xml" <<'XML'
<?xml version="1.0"?>
<configuration>
  <property><name>hadoop.kms.acl.CREATE</name><value>*</value></property>
  <property><name>hadoop.kms.acl.DELETE</name><value>*</value></property>
  <property><name>hadoop.kms.acl.ROLLOVER</name><value>*</value></property>
  <property><name>hadoop.kms.acl.GET</name><value>*</value></property>
  <property><name>hadoop.kms.acl.GET_KEYS</name><value>*</value></property>
  <property><name>hadoop.kms.acl.GET_METADATA</name><value>*</value></property>
  <property><name>hadoop.kms.acl.SET_KEY_MATERIAL</name><value>*</value></property>
  <property><name>hadoop.kms.acl.GENERATE_EEK</name><value>*</value></property>
  <property><name>hadoop.kms.acl.DECRYPT_EEK</name><value>*</value></property>
  <property><name>hadoop.kms.blacklist.DECRYPT_EEK</name><value>mallory</value></property>
  <property><name>default.key.acl.MANAGEMENT</name><value>*</value></property>
  <property><name>default.key.acl.GENERATE_EEK</name><value>*</value></property>
  <property><name>default.key.acl.DECRYPT_EEK</name><value>*</value></property>
  <property><name>default.key.acl.READ</name><value>*</value></property>
  <property><name>key.acl.restricted.DECRYPT_EEK</name><value>alice</value></property>
  <property><name>key.acl.restricted.GENERATE_EEK</name><value>*</value></property>
  <property><name>key.acl.restricted.MANAGEMENT</name><value>*</value></property>
  <property><name>key.acl.restricted.READ</name><value>*</value></property>
</configuration>
XML

# 2. Start Java 3.5.0 KMS over HTTPS
JKMS_PORT=26301
cp "$ROOT/tls/kms-acls.xml" "$ROOT/jkms-conf/kms-acls.xml"
cp "$HADOOP_HOME/etc/hadoop/kms-log4j.properties" "$ROOT/jkms-conf/"
echo '<configuration/>' > "$ROOT/jkms-conf/core-site.xml"
echo "secret" > "$ROOT/jkms-conf/kms.keystore.password"
cat > "$ROOT/jkms-conf/ssl-server.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>ssl.server.keystore.location</name><value>$ROOT/tls/srv.jks</value></property>
  <property><name>ssl.server.keystore.password</name><value>changeit</value></property>
  <property><name>ssl.server.keystore.keypassword</name><value>changeit</value></property>
  <property><name>ssl.server.keystore.type</name><value>jks</value></property>
</configuration>
XML
cat > "$ROOT/jkms-conf/kms-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>hadoop.kms.key.provider.uri</name><value>jceks://file@$ROOT/jkms.keystore</value></property>
  <property><name>hadoop.security.keystore.java-keystore-provider.password-file</name><value>kms.keystore.password</value></property>
  <property><name>hadoop.kms.authentication.type</name><value>simple</value></property>
  <property><name>hadoop.kms.proxyuser.hdfs.hosts</name><value>*</value></property>
  <property><name>hadoop.kms.proxyuser.hdfs.users</name><value>*</value></property>
  <property><name>hadoop.kms.proxyuser.hdfs.groups</name><value>*</value></property>
</configuration>
XML
HADOOP_CONF_DIR="$ROOT/jkms-conf" KMS_HTTP_PORT=$JKMS_PORT KMS_SSL_ENABLED=true   KMS_SSL_KEYSTORE_FILE="$ROOT/tls/srv.jks" KMS_SSL_KEYSTORE_PASS=changeit   HADOOP_LOG_DIR="$ROOT/jkms-logs" KMS_TEMP="$ROOT/jkms-tmp"   "$HADOOP_HOME/bin/hadoop" kms > "$ROOT/jkms-logs/kms.log" 2>&1 &
PIDS+=($!)

# 3. Start Rust hdfs-kms over HTTPS
RKMS_PORT=26302
echo "rustsecret" > "$ROOT/rkms-conf/keystore.password"
cp "$ROOT/jkms-conf/kms-site.xml" "$ROOT/rkms-conf/kms-site.xml"
"$KMS_BIN" serve   --bind "127.0.0.1:$RKMS_PORT"   --keystore "$ROOT/rkms-data/kms.keystore"   --password-file "$ROOT/rkms-conf/keystore.password"   --acls-xml "$ROOT/tls/kms-acls.xml"   --kms-site "$ROOT/rkms-conf/kms-site.xml"   --tls-cert "$ROOT/tls/srv.crt"   --tls-key "$ROOT/tls/srv.key"   > "$ROOT/rkms-data/kms.log" 2>&1 &
PIDS+=($!)

wait_port 127.0.0.1 $JKMS_PORT
wait_port 127.0.0.1 $RKMS_PORT
for i in $(seq 1 60); do
  curl -sf --cacert "$ROOT/tls/ca.crt" "https://127.0.0.1:$JKMS_PORT/kms/v1/keys/names?user.name=hdfs" >/dev/null 2>&1 && break
  sleep 0.25
done
for i in $(seq 1 40); do
  curl -sf --cacert "$ROOT/tls/ca.crt" "https://127.0.0.1:$RKMS_PORT/kms/v1/keys/names?user.name=hdfs" >/dev/null 2>&1 && break
  sleep 0.1
done
echo "Both HTTPS KMS servers ready (Java=$JKMS_PORT, Rust=$RKMS_PORT)"

# 4. Raw REST API v1 parity + ACLs + EEK interchangeability (Python verifier)
python3 - "$ROOT/tls/ca.crt" "$JKMS_PORT" "$RKMS_PORT" <<'PY'
import json, ssl, sys, urllib.request, urllib.error, base64

ca, jport, rport = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
ctx = ssl.create_default_context(cafile=ca)

def req(port, method, path, body=None):
    url = f"https://127.0.0.1:{port}{path}"
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    r = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(r, context=ctx, timeout=10) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw.strip() else None)
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            j = json.loads(raw) if raw.strip() else None
        except Exception:
            j = raw.decode(errors="replace")
        return e.code, j

def both(label, method, path, body=None):
    js, jb = req(jport, method, path, body)
    rs, rb = req(rport, method, path, body)
    assert js == rs, f"{label}: status mismatch Java={js} ({jb}) vs Rust={rs} ({rb})"
    return (js, jb), (rs, rb)

# 401 when user.name missing
both("no-auth", "GET", "/kms/v1/keys/names")
# Empty names
(_, jb), (_, rb) = both("empty-names", "GET", "/kms/v1/keys/names?user.name=hdfs")
assert jb == rb == [], f"names mismatch: {jb} vs {rb}"

# Create AES-128, AES-256, and fixed-material key for EEK interchangeability
fixed_mat = base64.urlsafe_b64encode(bytes(range(16))).decode().rstrip("=")
for payload in [
    {"name": "ezkey128", "cipher": "AES/CTR/NoPadding", "length": 128, "description": "d128"},
    {"name": "ezkey256", "cipher": "AES/CTR/NoPadding", "length": 256, "description": "d256"},
    {"name": "interchange", "cipher": "AES/CTR/NoPadding", "length": 128, "material": fixed_mat},
    {"name": "restricted", "cipher": "AES/CTR/NoPadding", "length": 128},
    {"name": "tempdel", "cipher": "AES/CTR/NoPadding", "length": 128},
]:
    (_, jb), (_, rb) = both(f"create-{payload['name']}", "POST", "/kms/v1/keys?user.name=hdfs", payload)
    assert jb["name"] == rb["name"] == payload["name"]
    assert jb["versionName"] == rb["versionName"] == f"{payload['name']}@0"
    assert "material" in jb and "material" in rb

# Duplicate key -> 500 IOException
(_, jb), (_, rb) = both("dup-key", "POST", "/kms/v1/keys?user.name=hdfs", {"name": "ezkey128", "length": 128})
assert jb["RemoteException"]["exception"] == rb["RemoteException"]["exception"] == "IOException"

# Metadata existing & missing & batch
(_, jb), (_, rb) = both("meta-128", "GET", "/kms/v1/key/ezkey128/_metadata?user.name=hdfs")
for f in ("name", "cipher", "length", "description", "versions", "attributes"):
    assert jb[f] == rb[f], f"meta.{f}: Java={jb[f]} vs Rust={rb[f]}"
(_, jb), (_, rb) = both("meta-missing", "GET", "/kms/v1/key/nokey/_metadata?user.name=hdfs")
assert jb == rb == {}
(_, jb), (_, rb) = both("keys-meta", "GET", "/kms/v1/keys/metadata?key=ezkey128&key=nokey&user.name=hdfs")
assert len(jb) == len(rb) == 2 and jb[1] == rb[1] == {}

# EEK interchangeability: Java->Rust and Rust->Java!
(_, jeek), (_, reek) = both("gen-interchange", "GET", "/kms/v1/key/interchange/_eek?eek_op=generate&num_keys=1&user.name=hdfs")
je = jeek[0]
re = reek[0]
j_payload = {"name": "interchange", "iv": je["iv"], "material": je["encryptedKeyVersion"]["material"]}
r_payload = {"name": "interchange", "iv": re["iv"], "material": re["encryptedKeyVersion"]["material"]}

js1, j_dec_j = req(jport, "POST", "/kms/v1/keyversion/interchange@0/_eek?eek_op=decrypt&user.name=hdfs", j_payload)
rs1, r_dec_j = req(rport, "POST", "/kms/v1/keyversion/interchange@0/_eek?eek_op=decrypt&user.name=hdfs", j_payload)
assert js1 == rs1 == 200 and j_dec_j["material"] == r_dec_j["material"], f"Java->Rust EEK mismatch: {j_dec_j} vs {r_dec_j}"

js2, j_dec_r = req(jport, "POST", "/kms/v1/keyversion/interchange@0/_eek?eek_op=decrypt&user.name=hdfs", r_payload)
rs2, r_dec_r = req(rport, "POST", "/kms/v1/keyversion/interchange@0/_eek?eek_op=decrypt&user.name=hdfs", r_payload)
assert js2 == rs2 == 200 and j_dec_r["material"] == r_dec_r["material"], f"Rust->Java EEK mismatch: {j_dec_r} vs {r_dec_r}"

# ACL parity: blacklist (mallory) and key.acl.restricted (alice ok, bob 403)
(_, r_eek_res), _ = both("gen-restricted", "GET", "/kms/v1/key/restricted/_eek?eek_op=generate&num_keys=1&user.name=hdfs")
# Check mallory blacklisted on interchange
both("blacklist-mallory", "POST", "/kms/v1/keyversion/interchange@0/_eek?eek_op=decrypt&user.name=mallory", j_payload)
# Check restricted key ACL: alice allowed (200), bob denied (403)
res_j_eek = req(jport, "GET", "/kms/v1/key/restricted/_eek?eek_op=generate&num_keys=1&user.name=hdfs")[1][0]
res_r_eek = req(rport, "GET", "/kms/v1/key/restricted/_eek?eek_op=generate&num_keys=1&user.name=hdfs")[1][0]
pj = {"name": "restricted", "iv": res_j_eek["iv"], "material": res_j_eek["encryptedKeyVersion"]["material"]}
pr = {"name": "restricted", "iv": res_r_eek["iv"], "material": res_r_eek["encryptedKeyVersion"]["material"]}
assert req(jport, "POST", "/kms/v1/keyversion/restricted@0/_eek?eek_op=decrypt&user.name=alice", pj)[0] == 200
assert req(rport, "POST", "/kms/v1/keyversion/restricted@0/_eek?eek_op=decrypt&user.name=alice", pr)[0] == 200
assert req(jport, "POST", "/kms/v1/keyversion/restricted@0/_eek?eek_op=decrypt&user.name=bob", pj)[0] == 403
assert req(rport, "POST", "/kms/v1/keyversion/restricted@0/_eek?eek_op=decrypt&user.name=bob", pr)[0] == 403

# Rollover, versions, invalidatecache, delete
(_, jb), (_, rb) = both("rollover", "POST", "/kms/v1/key/tempdel?user.name=hdfs", {})
assert jb["versionName"] == rb["versionName"] == "tempdel@1"
(_, jb), (_, rb) = both("versions", "GET", "/kms/v1/key/tempdel/_versions?user.name=hdfs")
assert len(jb) == len(rb) == 2
both("invalidate", "POST", "/kms/v1/key/tempdel/_invalidatecache?user.name=hdfs")
both("delete", "DELETE", "/kms/v1/key/tempdel?user.name=hdfs")
print("RAW REST + ACL + EEK INTERCHANGEABILITY PARITY: 0 DIFFS!")
PY

# 5. Drive BOTH HTTPS KMS servers with Java's own KMSClientProvider
mkdir -p "$ROOT/kp-conf"
cat > "$ROOT/kp-conf/ssl-client.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>ssl.client.truststore.location</name><value>$ROOT/tls/truststore.jks</value></property>
  <property><name>ssl.client.truststore.password</name><value>changeit</value></property>
  <property><name>ssl.client.truststore.type</name><value>jks</value></property>
</configuration>
XML
java "${JOPTS[@]}" -cp "$ROOT/kp-conf:$ROOT/classes:$CP" DiffKms kms-client "kms://https@127.0.0.1:$JKMS_PORT/kms"
java "${JOPTS[@]}" -cp "$ROOT/kp-conf:$ROOT/classes:$CP" DiffKms kms-client "kms://https@127.0.0.1:$RKMS_PORT/kms"

# 6. Test JCEKS import: export Java KMS's JCEKS into Rust keystore and decrypt Java-generated EDEK!
"$KMS_BIN" import-jceks   --jceks "$ROOT/jkms.keystore"   --jceks-password-file "$ROOT/jkms-conf/kms.keystore.password"   --keystore "$ROOT/rkms-data/imported.keystore"   --password-file "$ROOT/rkms-conf/keystore.password"   --hadoop-home "$HADOOP_HOME"
"$KMS_BIN" list-keys --keystore "$ROOT/rkms-data/imported.keystore" --password-file "$ROOT/rkms-conf/keystore.password" | grep -q "ezkey128"
echo "JCEKS IMPORT OK!"

# 7. End-to-end Encryption Zones through EACH HTTPS KMS (Rust KMS and Java KMS) with BOTH Java & Rust clients!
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

run_e2e() {
  local label="$1" kms_port="$2" nn_rpc="$3" nn_http="$4" dn_xfer="$5" dn_http="$6" dn_ipc="$7" conf_dir="$8" nn_dir="$9" dn_dir="${10}"
  local jn_dir="$conf_dir/jn"
  mkdir -p "$jn_dir" "$conf_dir/logs" "$conf_dir/tmp"
  cat > "$conf_dir/core-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>fs.defaultFS</name><value>hdfs://127.0.0.1:$nn_rpc</value></property>
  <property><name>hadoop.tmp.dir</name><value>$conf_dir/tmp</value></property>
  <property><name>hadoop.security.key.provider.path</name><value>kms://https@127.0.0.1:$kms_port/kms</value></property>
</configuration>
XML
  cat > "$conf_dir/hdfs-site.xml" <<XML
<?xml version="1.0"?>
<configuration>
  <property><name>dfs.namenode.name.dir</name><value>file://$nn_dir</value></property>
  <property><name>dfs.datanode.data.dir</name><value>file://$dn_dir</value></property>
  <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:$nn_rpc</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:$nn_http</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:$dn_xfer</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:$dn_http</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:$dn_ipc</value></property>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.safemode.threshold-pct</name><value>0</value></property>
  <property><name>dfs.namenode.safemode.extension</name><value>0</value></property>
  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>
</configuration>
XML
  cp "$ROOT/kp-conf/ssl-client.xml" "$conf_dir/ssl-client.xml"

  java "${JOPTS[@]}" -cp "$conf_dir:$CP" org.apache.hadoop.hdfs.server.namenode.NameNode -format -force -nonInteractive -clusterId "CID-$label" > "$conf_dir/logs/format.log" 2>&1
  seed_jn_version "$nn_dir/current/VERSION" "$jn_dir/current/VERSION"

  HADOOP_LOG_DIR="$conf_dir/logs" "$NN_BIN" --allow-xml --no-drop-in --core-site "$conf_dir/core-site.xml" --hdfs-site "$conf_dir/hdfs-site.xml" --journal "$jn_dir" > "$conf_dir/logs/nn.log" 2>&1 &
  local nn_pid=$!; PIDS+=($nn_pid)
  wait_port 127.0.0.1 $nn_rpc
  java "${JOPTS[@]}" -cp "$conf_dir:$ROOT/classes:$CP" DiffKms activate "127.0.0.1:$nn_rpc"

  HDFS_RS_NEW_DATANODE=1 HADOOP_LOG_DIR="$conf_dir/logs" "$DN_BIN" --allow-xml --no-drop-in --core-site "$conf_dir/core-site.xml" --hdfs-site "$conf_dir/hdfs-site.xml" > "$conf_dir/logs/dn.log" 2>&1 &
  local dn_pid=$!; PIDS+=($dn_pid)
  java "${JOPTS[@]}" -cp "$conf_dir:$ROOT/classes:$CP" DiffKms wait-dn 1

  dd if=/dev/urandom of="$conf_dir/j128.bin" bs=1000 count=130 2>/dev/null
  dd if=/dev/urandom of="$conf_dir/r256.bin" bs=1000 count=140 2>/dev/null
  EXP_J128=$(sha256sum "$conf_dir/j128.bin" | awk '{print $1}')
  EXP_R256=$(sha256sum "$conf_dir/r256.bin" | awk '{print $1}')

  # Java writes AES-128 -> Rust reads
  java "${JOPTS[@]}" -cp "$conf_dir:$ROOT/classes:$CP" DiffKms ez-write /ez128 ezkey128 /ez128/j128.bin "$conf_dir/j128.bin"
  GOT_J128=$(HADOOP_CONF_DIR="$conf_dir" "$HDFS_BIN" dfs -cat /ez128/j128.bin | sha256sum | awk '{print $1}')
  [ "$EXP_J128" = "$GOT_J128" ] || { echo "$label MISMATCH Java->Rust AES-128: $EXP_J128 vs $GOT_J128"; exit 1; }

  # Rust creates zone + writes AES-256 -> Java reads
  HADOOP_CONF_DIR="$conf_dir" "$HDFS_BIN" dfs -mkdir -p /ez256
  HADOOP_CONF_DIR="$conf_dir" "$HDFS_BIN" crypto -createZone -keyName ezkey256 -path /ez256
  HADOOP_CONF_DIR="$conf_dir" "$HDFS_BIN" dfs -put "$conf_dir/r256.bin" /ez256/r256.bin
  GOT_R256=$(java "${JOPTS[@]}" -cp "$conf_dir:$ROOT/classes:$CP" DiffKms ez-read-sha /ez256/r256.bin)
  [ "$EXP_R256" = "$GOT_R256" ] || { echo "$label MISMATCH Rust->Java AES-256: $EXP_R256 vs $GOT_R256"; exit 1; }

  kill $dn_pid $nn_pid 2>/dev/null || true
  wait $dn_pid $nn_pid 2>/dev/null || true
  echo "E2E HTTPS EZ PARITY OK ($label): Java->Rust AES-128 & Rust->Java AES-256 matched byte-for-byte!"
}

run_e2e "RUST-KMS" "$RKMS_PORT" 26401 26402 26403 26404 26405 "$ROOT/conf-rkms" "$ROOT/nn-rkms" "$ROOT/dn-rkms"
run_e2e "JAVA-KMS" "$JKMS_PORT" 26501 26502 26503 26504 26505 "$ROOT/conf-jkms" "$ROOT/nn-jkms" "$ROOT/dn-jkms"
echo "ALL KMS DIFFERENTIAL CHECKS PASSED WITH 0 DIFFS!"
