#!/bin/bash
# Run Hadoop's TestQuorumJournalManager against external Rust JournalNodes.
# A test-only MiniJournalCluster, compiled ahead of the Hadoop test jar,
# launches one process per node.
set -euo pipefail
ROOT="${1:-/tmp/jn-qjm}"
rm -rf "$ROOT"
mkdir -p "$ROOT/classes" "$ROOT/junit"
REPO="$(cd "$(dirname "$0")/../../.." && pwd)"
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-/tmp/hadoop-dist/hadoop-3.5.0}"
LIB="${JUNIT_LIB:-/tmp/junit}"
mkdir -p "$LIB"
JUNIT="${JUNIT_CONSOLE:-$LIB/junit-platform-console-standalone.jar}"
if [ ! -f "$JUNIT" ]; then
  curl -fsSL -o "$JUNIT" \
    https://repo1.maven.org/maven2/org/junit/platform/junit-platform-console-standalone/1.11.4/junit-platform-console-standalone-1.11.4.jar
fi
fetch() {
  local url="$1" dest="$2"
  if [ ! -f "$dest" ]; then
    curl -fsSL -o "$dest" "$url"
  fi
}
fetch https://repo1.maven.org/maven2/org/mockito/mockito-core/5.14.2/mockito-core-5.14.2.jar "$LIB/mockito-core-5.14.2.jar"
fetch https://repo1.maven.org/maven2/net/bytebuddy/byte-buddy/1.15.11/byte-buddy-1.15.11.jar "$LIB/byte-buddy-1.15.11.jar"
fetch https://repo1.maven.org/maven2/net/bytebuddy/byte-buddy-agent/1.15.11/byte-buddy-agent-1.15.11.jar "$LIB/byte-buddy-agent-1.15.11.jar"
fetch https://repo1.maven.org/maven2/org/objenesis/objenesis/3.3/objenesis-3.3.jar "$LIB/objenesis-3.3.jar"
MOCK="$LIB/mockito-core-5.14.2.jar:$LIB/byte-buddy-1.15.11.jar:$LIB/byte-buddy-agent-1.15.11.jar:$LIB/objenesis-3.3.jar"
cargo build --locked -p hdfs-journalnode --manifest-path "$REPO/Cargo.toml"
export HDFS_RS_JOURNALNODE="$REPO/target/debug/hdfs-journalnode"
export JAVA_HOME HADOOP_HOME
export HADOOP_OPTS="-Djava.net.preferIPv4Stack=true"
CP="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
HDFS="$HADOOP_HOME/share/hadoop/hdfs"
COMMON="$HADOOP_HOME/share/hadoop/common"
TESTS="$HDFS/hadoop-hdfs-3.5.0-tests.jar:$HDFS/hadoop-hdfs-client-3.5.0-tests.jar:$COMMON/hadoop-common-3.5.0-tests.jar"
"$JAVA_HOME/bin/javac" --release 17 -cp "$CP:$TESTS" -d "$ROOT/classes" \
  "$REPO/crates/hdfs-journalnode/harness/MiniJournalCluster.java"
set +e
"$JAVA_HOME/bin/java" -Djava.net.preferIPv4Stack=true \
  -jar "$JUNIT" \
  -cp "$ROOT/classes:$TESTS:$MOCK:$CP" \
  --select-class org.apache.hadoop.hdfs.qjournal.client.TestQuorumJournalManager \
  --reports-dir "$ROOT/junit" \
  --details=tree
status=$?
set -e
STORE="/cursor/stores/bc-cdf69eeb-aeac-5caa-9a9c-2f92548355d8/internal/pr16-gate"
if mkdir -p "$STORE" 2>/dev/null; then
  find "$ROOT/junit" -name 'TEST-*.xml' -exec cp {} "$STORE/" \;
fi
exit "$status"
