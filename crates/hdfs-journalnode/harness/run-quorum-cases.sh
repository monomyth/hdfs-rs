#!/bin/bash
# Fetch JUnit, Hamcrest, and Mockito, then run the QuorumJournalManager cases
# against three Rust JournalNodes.
set -eu
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop/hadoop-3.5.0}"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
LIB="${LIB:-/tmp/jn-test-libs}"
export JAVA_HOME HADOOP_HOME
export PATH="$JAVA_HOME/bin:$PATH"
mkdir -p "$LIB"
fetch() {
  local url="$1"
  local name
  name="$(basename "$url")"
  if [ ! -s "$LIB/$name" ]; then
    curl -fsSL -o "$LIB/$name" "$url"
  fi
}
BASE=https://repo1.maven.org/maven2
fetch "$BASE/org/junit/jupiter/junit-jupiter-api/5.11.4/junit-jupiter-api-5.11.4.jar"
fetch "$BASE/org/junit/jupiter/junit-jupiter-engine/5.11.4/junit-jupiter-engine-5.11.4.jar"
fetch "$BASE/org/junit/platform/junit-platform-console-standalone/1.11.4/junit-platform-console-standalone-1.11.4.jar"
fetch "$BASE/org/hamcrest/hamcrest/2.2/hamcrest-2.2.jar"
fetch "$BASE/org/mockito/mockito-core/5.14.2/mockito-core-5.14.2.jar"
fetch "$BASE/net/bytebuddy/byte-buddy/1.15.11/byte-buddy-1.15.11.jar"
fetch "$BASE/net/bytebuddy/byte-buddy-agent/1.15.11/byte-buddy-agent-1.15.11.jar"
fetch "$BASE/org/objenesis/objenesis/3.3/objenesis-3.3.jar"

cd "$REPO"
cargo build -p hdfs-journalnode --offline
export RUST_BIN="${RUST_BIN:-$REPO/target/debug/hdfs-journalnode}"

HCP="$("$HADOOP_HOME/bin/hadoop" classpath)"
TESTS_JAR="$HADOOP_HOME/share/hadoop/hdfs/hadoop-hdfs-3.5.0-tests.jar"
JARS="$LIB/junit-jupiter-api-5.11.4.jar:$LIB/junit-platform-console-standalone-1.11.4.jar:$LIB/hamcrest-2.2.jar:$LIB/mockito-core-5.14.2.jar:$LIB/byte-buddy-1.15.11.jar:$LIB/byte-buddy-agent-1.15.11.jar:$LIB/objenesis-3.3.jar"
OUT="$HERE/out"
rm -rf "$OUT"
mkdir -p "$OUT"
javac --release 17 -cp "$HCP:$TESTS_JAR:$JARS" -d "$OUT" "$HERE/QuorumCases.java"
java -cp "$LIB/junit-platform-console-standalone-1.11.4.jar:$JARS:$HCP:$TESTS_JAR:$OUT" \
  org.junit.platform.console.ConsoleLauncher \
  --select-class org.hdfs.journal.harness.QuorumCases \
  --disable-banner \
  --details=tree
