#!/usr/bin/env bash
# Eugene runs this on crusher. It does not SSH anywhere.
# It checks out ~/hdfs-rs-gate/<commit>, builds a Java 17 image, and runs
# the checks verify/affected.sh selects. No secrets. The container rejects
# 192.168.1.41 through 192.168.1.50 before any gate.
#
#   verify/run-on-crusher.sh [--all] <commit>
#   verify/run-on-crusher.sh --build-map [--all] <commit>
#   verify/run-on-crusher.sh --build-map --local --repo <checkout>
#
# --local --build-map writes the coverage map in an existing checkout and
# does not start Docker. The planted-bug proof uses that because this agent
# cannot reach crusher.
set -euo pipefail

ALL=0
BUILD_MAP=0
LOCAL=0
INSIDE=0
REPO=""
COMMIT=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --all)
      ALL=1
      shift
      ;;
    --build-map)
      BUILD_MAP=1
      shift
      ;;
    --local)
      LOCAL=1
      shift
      ;;
    --inside)
      INSIDE=1
      shift
      ;;
    --repo)
      REPO="$2"
      shift 2
      ;;
    -h | --help)
      sed -n '2,14p' "$0" >&2
      exit 0
      ;;
    *)
      COMMIT="$1"
      shift
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SCRIPT_REPO="$(cd "$SCRIPT_DIR/.." && pwd)"
unset TYPESAFE_API_KEY AI_GATEWAY_API_KEY || true

if [[ "$LOCAL" == "1" && "$BUILD_MAP" == "1" ]]; then
  REPO="${REPO:-$SCRIPT_REPO}"
  exec "$SCRIPT_DIR/build-test-map.sh" --repo "$REPO"
fi

if [[ -z "$COMMIT" ]]; then
  echo "run-on-crusher: commit required" >&2
  exit 2
fi

reject_cluster() {
  local addr
  if ! command -v iptables >/dev/null 2>&1; then
    echo "run-on-crusher: iptables is missing; refusing to run gates" >&2
    exit 1
  fi
  for addr in 192.168.1.{41..50}; do
    iptables -I OUTPUT -d "$addr" -j REJECT
  done
}

summary_line() {
  printf '%s\n' "$1"
}

run_logged() {
  local name="$1"
  local logfile="$2"
  shift 2
  set +e
  "$@" >"$logfile" 2>&1
  local status=$?
  set -e
  return "$status"
}

# off: nonzero, and the only failure is the paxos crash test.
# armed: exit 0 and 32/32, including that test.
qjm_pair_ok() {
  local mode="$1"
  local junit="$2"
  local status="$3"
  python3 - "$mode" "$junit" "$status" <<'PY'
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

mode, junit, status = sys.argv[1], Path(sys.argv[2]), int(sys.argv[3])
path = junit / "TEST-junit-jupiter.xml"
want = "testCrashBetweenSyncLogAndPersistPaxosData"
if not path.is_file():
    print(f"qjm-{mode}: missing {path}", file=sys.stderr)
    sys.exit(1)
cases = list(ET.parse(path).getroot().iter("testcase"))
bad = []
skipped = 0
for case in cases:
    name = case.get("name") or ""
    if case.find("skipped") is not None:
        skipped += 1
    if case.find("failure") is not None or case.find("error") is not None:
        bad.append(name)
if len(cases) != 32 or skipped:
    print(f"qjm-{mode}: cases={len(cases)} skipped={skipped} bad={bad}", file=sys.stderr)
    sys.exit(1)
if mode == "off":
    if status == 0 or len(bad) != 1 or want not in bad[0]:
        print(f"qjm-off: status={status} bad={bad}", file=sys.stderr)
        sys.exit(1)
else:
    if status != 0 or bad or not any(want in name for name in (case.get("name") or "" for case in cases)):
        print(f"qjm-armed: status={status} bad={bad}", file=sys.stderr)
        sys.exit(1)
PY
}

run_qjm_pair() {
  local root="$1"
  local logs="$2"
  local script="$root/crates/hdfs-journalnode/harness/run-qjm-tests.sh"
  rm -rf "$logs/qjm-off" "$logs/qjm-armed"
  local off=0
  set +e
  HDFS_RS_JN_FAILPOINT_MODE=off "$script" "$logs/qjm-off" >"$logs/qjm-off.log" 2>&1
  off=$?
  set -e
  if ! qjm_pair_ok off "$logs/qjm-off/junit" "$off"; then
    echo "qjm-off FAIL exit=$off log=$logs/qjm-off.log" >&2
    return 1
  fi
  echo "qjm-off PASS only testCrashBetweenSyncLogAndPersistPaxosData exit=$off"
  local armed=0
  set +e
  env -u HDFS_RS_JN_FAILPOINT_MODE "$script" "$logs/qjm-armed" >"$logs/qjm-armed.log" 2>&1
  armed=$?
  set -e
  if ! qjm_pair_ok armed "$logs/qjm-armed/junit" "$armed"; then
    echo "qjm-armed FAIL exit=$armed log=$logs/qjm-armed.log" >&2
    return 1
  fi
  echo "qjm-armed PASS 32/32 exit=$armed"
}

inside_main() {
  local root="${REPO:-$PWD}"
  local logs="$root/logs"
  mkdir -p "$logs"
  # The checkout is bind-mounted, so it is not owned by root. Git then
  # refuses the repo as dubious ownership, and affected.sh reports
  # "HEAD is not a commit".
  git config --global --add safe.directory "$root"
  git config --global --add safe.directory '*'
  reject_cluster
  local select_args=(--repo "$root")
  if [[ "$ALL" == "1" ]]; then
    select_args+=(--all)
  else
    local base
    base="$(git -C "$root" merge-base HEAD origin/main)"
    select_args+=(--base "$base" --head HEAD)
  fi
  local envfile="$logs/affected.env"
  "$root/verify/affected.sh" "${select_args[@]}" >"$envfile"
  # shellcheck disable=SC1090
  source "$envfile"
  local failed=0
  local -a slow=()

  if [[ "$BUILD_MAP" == "1" ]]; then
    if run_logged test-map "$logs/test-map.log" "$root/verify/build-test-map.sh" --repo "$root"; then
      summary_line "test-map PASS commit=$(git -C "$root" rev-parse HEAD) log=$logs/test-map.log"
    else
      summary_line "test-map FAIL log=$logs/test-map.log"
      failed=1
    fi
  fi

  if [[ "${gate_fmt:-0}" == "1" ]]; then
    if run_logged fmt "$logs/fmt.log" cargo fmt --all -- --check; then
      summary_line "fmt PASS log=$logs/fmt.log"
    else
      summary_line "fmt FAIL log=$logs/fmt.log"
      failed=1
    fi
    if run_logged clippy "$logs/clippy.log" cargo clippy --workspace --all-targets -- -D warnings; then
      summary_line "clippy PASS log=$logs/clippy.log"
    else
      summary_line "clippy FAIL log=$logs/clippy.log"
      failed=1
    fi
  fi

  if [[ "${gate_build:-0}" == "1" || "${gate_unit:-0}" == "1" ]]; then
    if run_logged build "$logs/build.log" cargo build --locked --workspace; then
      summary_line "build PASS log=$logs/build.log"
    else
      summary_line "build FAIL log=$logs/build.log"
      failed=1
    fi
  fi

  if [[ "${gate_unit:-0}" == "1" && "$failed" == "0" ]]; then
    local filter="${filter:-all()}"
    if run_logged unit "$logs/unit.log" cargo nextest run --locked --workspace -E "$filter"; then
      local counts
      counts="$(grep -E 'Summary' "$logs/unit.log" | tail -1 | sed 's/^ *//')"
      summary_line "unit PASS ${counts:-ok} filter=$filter log=$logs/unit.log"
    else
      summary_line "unit FAIL filter=$filter log=$logs/unit.log"
      failed=1
    fi
  fi

  if [[ "${gate_portcheck:-0}" == "1" ]]; then
    if run_logged portcheck "$logs/portcheck.log" python3 "$root/crates/hdfs-journalnode/verify/portcheck.py" --check; then
      local line
      line="$(grep -E '^portcheck ok' "$logs/portcheck.log" | tail -1)"
      summary_line "portcheck PASS ${line:-ok} log=$logs/portcheck.log"
    else
      summary_line "portcheck FAIL log=$logs/portcheck.log"
      failed=1
    fi
  fi

  if [[ "${gate_cross:-0}" == "1" ]]; then
    local target cross_ok=1
    : >"$logs/cross.log"
    for target in \
      x86_64-unknown-linux-gnu \
      aarch64-unknown-linux-gnu \
      armv7-unknown-linux-gnueabihf \
      i686-unknown-linux-gnu
    do
      if ! cargo zigbuild --workspace --target "$target" >>"$logs/cross.log" 2>&1; then
        cross_ok=0
        break
      fi
    done
    if [[ "$cross_ok" == "1" ]]; then
      summary_line "cross PASS targets=4 log=$logs/cross.log"
    else
      summary_line "cross FAIL log=$logs/cross.log"
      failed=1
    fi
  fi

  [[ "${gate_crash_images:-0}" == "1" ]] && slow+=(crash-images)
  [[ "${gate_differential:-0}" == "1" ]] && slow+=(differential)
  [[ "${gate_qjm:-0}" == "1" ]] && slow+=(qjm)
  if [[ ${#slow[@]} -gt 0 && "$failed" == "0" ]]; then
    local name pid
    local -a pids=()
    for name in "${slow[@]}"; do
      case "$name" in
        crash-images)
          python3 "$root/crates/hdfs-journalnode/verify/crash-images.py" "$logs/crash-work" >"$logs/crash-images.log" 2>&1 &
          ;;
        differential)
          rm -rf "$logs/diff-work"
          "$root/crates/hdfs-journalnode/harness/run-differential.sh" "$logs/diff-work" >"$logs/differential.log" 2>&1 &
          ;;
        qjm)
          run_qjm_pair "$root" "$logs" >"$logs/qjm.log" 2>&1 &
          ;;
        *)
          echo "run-on-crusher: unknown gate $name" >&2
          exit 1
          ;;
      esac
      pids+=($!)
    done
    local i=0
    for pid in "${pids[@]}"; do
      name="${slow[$i]}"
      i=$((i + 1))
      if wait "$pid"; then
        summary_line "$name PASS log=$logs/${name}.log"
      else
        summary_line "$name FAIL log=$logs/${name}.log"
        failed=1
      fi
    done
  fi

  exit "$failed"
}

if [[ "$INSIDE" == "1" ]]; then
  inside_main
fi

# Drop userinfo (a token) from origin. Never print the URL.
strip_origin() {
  python3 - "$1" <<'PY'
import subprocess
import sys
from urllib.parse import urlsplit, urlunsplit

repo = sys.argv[1]
try:
    url = subprocess.check_output(
        ["git", "-C", repo, "remote", "get-url", "origin"], text=True
    ).strip()
except subprocess.CalledProcessError:
    sys.exit(0)
parts = urlsplit(url)
host = parts.hostname or ""
if parts.port:
    host = f"{host}:{parts.port}"
clean = urlunsplit((parts.scheme, host, parts.path, "", ""))
if clean and parts.username:
    subprocess.check_call(["git", "-C", repo, "remote", "set-url", "origin", clean])
PY
}

GATE_ROOT="${HDFS_RS_GATE_ROOT:-$HOME/hdfs-rs-gate}"
DEST="$GATE_ROOT/$COMMIT"
mkdir -p "$GATE_ROOT"
if ! git -C "$SCRIPT_REPO" cat-file -e "${COMMIT}^{commit}" 2>/dev/null; then
  if ! git -C "$SCRIPT_REPO" fetch origin "$COMMIT" >/tmp/hdfs-rs-gate-fetch.log 2>&1; then
    rm -f /tmp/hdfs-rs-gate-fetch.log
    echo "run-on-crusher: the commit is not in this repository" >&2
    exit 1
  fi
  rm -f /tmp/hdfs-rs-gate-fetch.log
fi
if [[ ! -d "$DEST/.git" ]]; then
  git clone --local --no-hardlinks "$SCRIPT_REPO" "$DEST"
  strip_origin "$DEST"
fi
git -C "$DEST" checkout --force "$COMMIT"
git -C "$DEST" clean -fdx -e target -e internal/test-map
strip_origin "$DEST"

IMAGE="${HDFS_RS_GATE_IMAGE:-hdfs-rs-gate:17}"
CTX="$(mktemp -d)"
cat >"$CTX/Dockerfile" <<'EOF'
FROM eclipse-temurin:17-jdk-jammy
RUN apt-get update && apt-get install -y --no-install-recommends \
      maven python3 gcc libc6-dev strace iptables curl ca-certificates pkg-config git xz-utils \
    && rm -rf /var/lib/apt/lists/*
ENV RUSTUP_HOME=/usr/local/rustup CARGO_HOME=/usr/local/cargo
ENV PATH=/usr/local/cargo/bin:$PATH
RUN curl --proto '=https' --tlsv1.2 -fsSL https://sh.rustup.rs | \
      sh -s -- -y --default-toolchain stable --profile minimal --component llvm-tools,rustfmt,clippy
RUN rustup target add \
      x86_64-unknown-linux-gnu \
      aarch64-unknown-linux-gnu \
      armv7-unknown-linux-gnueabihf \
      i686-unknown-linux-gnu
RUN arch="$(uname -m)" \
    && curl -fsSL -o /tmp/zig.tar.xz "https://ziglang.org/download/0.17.1/zig-${arch}-linux-0.17.1.tar.xz" \
    && tar -C /usr/local -xJf /tmp/zig.tar.xz \
    && ln -sf "/usr/local/zig-${arch}-linux-0.17.1/zig" /usr/local/bin/zig \
    && rm /tmp/zig.tar.xz
RUN cargo install cargo-nextest --locked \
    && cargo install cargo-llvm-cov --locked \
    && cargo install jevtest --locked \
    && cargo install cargo-zigbuild --locked
EOF
docker build -t "$IMAGE" "$CTX"
rm -rf "$CTX"

HADOOP_CACHE="${HDFS_RS_HADOOP_CACHE:-hdfs-rs-hadoop}"
CARGO_REG="${HDFS_RS_CARGO_REGISTRY:-hdfs-rs-cargo-registry}"
CARGO_GIT="${HDFS_RS_CARGO_GIT:-hdfs-rs-cargo-git}"
CARGO_TARGET="${HDFS_RS_CARGO_TARGET:-hdfs-rs-target}"
M2_CACHE="${HDFS_RS_M2:-hdfs-rs-m2}"

extra=""
[[ "$ALL" == "1" ]] && extra+=" --all"
[[ "$BUILD_MAP" == "1" ]] && extra+=" --build-map"

# The checkout script is the commit's copy, so the container runs that commit's gates.
docker run --rm --cap-add NET_ADMIN \
  -e JAVA_HOME=/opt/java/openjdk \
  -e HADOOP_HOME=/var/cache/hdfs-rs/hadoop/hadoop-3.5.0 \
  -e JUNIT_LIB=/var/cache/hdfs-rs/junit \
  -v "$DEST":/src \
  -v "$HADOOP_CACHE":/var/cache/hdfs-rs/hadoop \
  -v "$M2_CACHE":/root/.m2 \
  -v "$CARGO_REG":/usr/local/cargo/registry \
  -v "$CARGO_GIT":/usr/local/cargo/git \
  -v "$CARGO_TARGET":/src/target \
  -w /src \
  "$IMAGE" \
  bash -lc "$(cat <<EOF
set -euo pipefail
unset TYPESAFE_API_KEY AI_GATEWAY_API_KEY || true
mkdir -p /var/cache/hdfs-rs/junit "\$HADOOP_HOME"
pin=/src/crates/hdfs-journalnode/verify/hadoop-3.5.0
tarball=/var/cache/hdfs-rs/hadoop/hadoop-3.5.0.tar.gz
if ! (cd /var/cache/hdfs-rs/hadoop && sha256sum -c "\$pin/tarball.sha256"); then
  curl -fsSL -o "\$tarball" https://dlcdn.apache.org/hadoop/common/hadoop-3.5.0/hadoop-3.5.0.tar.gz
  (cd /var/cache/hdfs-rs/hadoop && sha256sum -c "\$pin/tarball.sha256")
fi
if [[ ! -x "\$HADOOP_HOME/bin/hadoop" ]]; then
  tar -C /var/cache/hdfs-rs/hadoop -xzf "\$tarball"
fi
exec /src/verify/run-on-crusher.sh --inside${extra} "${COMMIT}"
EOF
)"
