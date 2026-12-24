#!/usr/bin/env bash
# Check out ~/hdfs-rs-gate/<commit>, build a Java 17 image, and run the
# gates verify/affected.sh selects. No secrets. Before any gate, the
# container rejects every address in HDFS_RS_BLOCKED_HOSTS or
# verify/local/blocked-hosts. If neither is set, the script refuses to
# run. An empty blocked-hosts file means no addresses, and the script
# warns and continues.
#
#   verify/run-gates.sh [--all] <commit>
#   verify/run-gates.sh --build-map [--all] <commit>
#   verify/run-gates.sh --build-map --local --repo <checkout>
#
# --local --build-map writes the coverage map in an existing checkout and
# does not start Docker.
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
    --*)
      echo "run-gates: unknown option $1" >&2
      exit 2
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

# Addresses from the environment and from an untracked local file.
# The file is gitignored. Addresses are not printed.
load_blocked_hosts() {
  local file="$1"
  local raw item
  BLOCKED_HOSTS=()
  BLOCKED_FILE_PRESENT=0
  if [[ -n "${HDFS_RS_BLOCKED_HOSTS:-}" ]]; then
    raw="${HDFS_RS_BLOCKED_HOSTS//,/ }"
    # shellcheck disable=SC2086
    for item in $raw; do
      [[ -n "$item" ]] && BLOCKED_HOSTS+=("$item")
    done
  fi
  if [[ -n "$file" && -f "$file" ]]; then
    BLOCKED_FILE_PRESENT=1
    while IFS= read -r raw || [[ -n "$raw" ]]; do
      raw="${raw%%#*}"
      raw="${raw#"${raw%%[![:space:]]*}"}"
      raw="${raw%"${raw##*[![:space:]]}"}"
      [[ -z "$raw" ]] && continue
      BLOCKED_HOSTS+=("$raw")
    done <"$file"
  fi
}

warn_empty_block_list() {
  echo "run-gates: WARNING" >&2
  echo "run-gates: WARNING: blocked-hosts is empty. No addresses will be rejected." >&2
  echo "run-gates: WARNING" >&2
}

require_block_list() {
  local file="$1"
  load_blocked_hosts "$file"
  if [[ ${#BLOCKED_HOSTS[@]} -gt 0 ]]; then
    return 0
  fi
  if [[ "$BLOCKED_FILE_PRESENT" == "1" ]]; then
    warn_empty_block_list
    return 0
  fi
  echo "run-gates: refusing to run. Set HDFS_RS_BLOCKED_HOSTS or create ${file}." >&2
  exit 1
}

reject_cluster() {
  local addr file="${1:-}"
  require_block_list "$file"
  if [[ ${#BLOCKED_HOSTS[@]} -eq 0 ]]; then
    return 0
  fi
  if ! command -v iptables >/dev/null 2>&1; then
    echo "run-gates: iptables is missing; refusing to run gates" >&2
    exit 1
  fi
  for addr in "${BLOCKED_HOSTS[@]}"; do
    iptables -I OUTPUT -d "$addr" -j REJECT
  done
}

require_block_list "$SCRIPT_REPO/verify/local/blocked-hosts"

if [[ "$LOCAL" == "1" && "$BUILD_MAP" == "1" ]]; then
  REPO="${REPO:-$SCRIPT_REPO}"
  exec "$SCRIPT_DIR/build-test-map.sh" --repo "$REPO"
fi

if [[ -z "$COMMIT" ]]; then
  echo "run-gates: commit required" >&2
  exit 2
fi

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
  python3 "$SCRIPT_DIR/gate-check.py" qjm --mode "$mode" --junit "$junit" --status "$status"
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
  echo "qjm-off PASS tests=32 failed=1 exit=$off"
  local armed=0
  set +e
  env -u HDFS_RS_JN_FAILPOINT_MODE "$script" "$logs/qjm-armed" >"$logs/qjm-armed.log" 2>&1
  armed=$?
  set -e
  if ! qjm_pair_ok armed "$logs/qjm-armed/junit" "$armed"; then
    echo "qjm-armed FAIL exit=$armed log=$logs/qjm-armed.log" >&2
    return 1
  fi
  echo "qjm-armed PASS tests=32 failed=0 exit=$armed"
  echo "qjm counts off_tests=32 off_failed=1 armed_tests=32 armed_failed=0"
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
  reject_cluster "$root/verify/local/blocked-hosts"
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
  local check="$root/verify/gate-check.py"

  if [[ "$ALL" == "1" ]]; then
    if run_logged selftest "$logs/selftest.log" "$root/verify/gate-selftest.sh"; then
      local self_n
      self_n="$(grep -c '^selftest .* PASS$' "$logs/selftest.log" || true)"
      if [[ "$self_n" -ge 9 ]]; then
        summary_line "selftest PASS gates=$self_n log=$logs/selftest.log"
      else
        summary_line "selftest FAIL gates=$self_n log=$logs/selftest.log"
        failed=1
      fi
    else
      summary_line "selftest FAIL log=$logs/selftest.log"
      failed=1
    fi
  fi

  if [[ "$BUILD_MAP" == "1" ]]; then
    if run_logged test-map "$logs/test-map.log" "$root/verify/build-test-map.sh" --repo "$root"; then
      summary_line "test-map PASS commit=$(git -C "$root" rev-parse HEAD) log=$logs/test-map.log"
    else
      summary_line "test-map FAIL log=$logs/test-map.log"
      failed=1
    fi
  fi

  if [[ "${gate_fmt:-0}" == "1" ]]; then
    local files
    files="$(find "$root" -path '*/target/*' -prune -o -name '*.rs' -print | wc -l | tr -d ' ')"
    if run_logged fmt "$logs/fmt.log" cargo fmt --all -- --check \
      && python3 "$check" fmt --files "$files" >>"$logs/fmt.log" 2>&1; then
      summary_line "fmt PASS files=$files log=$logs/fmt.log"
    else
      summary_line "fmt FAIL files=${files:-0} log=$logs/fmt.log"
      failed=1
    fi
    local crates
    crates="$(grep -cE '^[[:space:]]*"crates/' "$root/Cargo.toml")"
    if run_logged clippy "$logs/clippy.log" cargo clippy --workspace --all-targets -- -D warnings \
      && python3 "$check" clippy --crates "$crates" >>"$logs/clippy.log" 2>&1; then
      summary_line "clippy PASS crates=$crates log=$logs/clippy.log"
    else
      summary_line "clippy FAIL crates=${crates:-0} log=$logs/clippy.log"
      failed=1
    fi
  fi

  if [[ "${gate_build:-0}" == "1" || "${gate_unit:-0}" == "1" ]]; then
    local packages
    packages="$(grep -cE '^[[:space:]]*"crates/' "$root/Cargo.toml")"
    if run_logged build "$logs/build.log" cargo build --locked --workspace \
      && python3 "$check" build --packages "$packages" >>"$logs/build.log" 2>&1; then
      summary_line "build PASS packages=$packages log=$logs/build.log"
    else
      summary_line "build FAIL packages=${packages:-0} log=$logs/build.log"
      failed=1
    fi
  fi

  if [[ "${gate_unit:-0}" == "1" && "$failed" == "0" ]]; then
    local filter="${filter:-all()}"
    local unit_args=(unit --tests 0)
    if run_logged unit "$logs/unit.log" cargo nextest run --locked --workspace -E "$filter"; then
      local tests
      tests="$(grep -E '[0-9]+ tests run' "$logs/unit.log" | tail -1 | grep -oE '[0-9]+ tests run' | awk '{print $1}')"
      tests="${tests:-0}"
      unit_args=(unit --tests "$tests")
      if [[ "$filter" == "all()" || "$ALL" == "1" ]]; then
        unit_args+=(--full)
      fi
      if python3 "$check" "${unit_args[@]}" >>"$logs/unit.log" 2>&1; then
        summary_line "unit PASS tests=$tests filter=$filter log=$logs/unit.log"
      else
        summary_line "unit FAIL tests=$tests filter=$filter log=$logs/unit.log"
        failed=1
      fi
    else
      local snippet
      snippet="$(grep -E 'FAIL \[' "$logs/unit.log" | head -8 | tr '\n' '; ' || true)"
      if [[ -z "$snippet" ]]; then
        snippet="$(tail -n 12 "$logs/unit.log" | tr '\n' '; ' || true)"
      fi
      summary_line "unit FAIL tests=0 filter=$filter ${snippet} log=$logs/unit.log"
      failed=1
    fi
  fi

  if [[ "${gate_portcheck:-0}" == "1" ]]; then
    if run_logged portcheck "$logs/portcheck.log" python3 "$root/crates/hdfs-journalnode/verify/portcheck.py" --check; then
      local methods mutations
      methods="$(grep -E '^portcheck ok' "$logs/portcheck.log" | tail -1 | sed -n 's/.*methods=\([0-9]*\).*/\1/p')"
      mutations="$(grep -E '^portcheck ok' "$logs/portcheck.log" | tail -1 | sed -n 's/.*mutations=\([0-9]*\).*/\1/p')"
      methods="${methods:-0}"
      mutations="${mutations:-0}"
      if python3 "$check" portcheck --methods "$methods" --mutations "$mutations" >>"$logs/portcheck.log" 2>&1; then
        summary_line "portcheck PASS methods=$methods mutations=$mutations log=$logs/portcheck.log"
      else
        summary_line "portcheck FAIL methods=$methods mutations=$mutations log=$logs/portcheck.log"
        failed=1
      fi
    else
      summary_line "portcheck FAIL methods=0 mutations=0 log=$logs/portcheck.log"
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
    local finished=0
    finished="$(grep -cE '^[[:space:]]*Finished ' "$logs/cross.log" || true)"
    if [[ "$cross_ok" == "1" ]] && python3 "$check" cross --targets "$finished" >>"$logs/cross.log" 2>&1; then
      summary_line "cross PASS targets=$finished log=$logs/cross.log"
    else
      summary_line "cross FAIL targets=${finished:-0} log=$logs/cross.log"
      failed=1
    fi
  fi

  [[ "${gate_crash_images:-0}" == "1" ]] && slow+=(crash-images)
  [[ "${gate_differential:-0}" == "1" ]] && slow+=(differential)
  [[ "${gate_qjm:-0}" == "1" ]] && slow+=(qjm)
  [[ "${gate_namespace:-0}" == "1" ]] && slow+=(namespace)
  [[ "${gate_parity:-0}" == "1" ]] && slow+=(parity)
  [[ "${gate_ui:-0}" == "1" ]] && slow+=(ui)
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
        namespace)
          "$root/crates/hdfs-namenode/harness/run-namespace-state.sh" "$logs/namespace-work" >"$logs/namespace.log" 2>&1 &
          ;;
        parity)
          "$root/crates/hdfs-namenode/harness/run-wire-parity.sh" "$logs/parity-work" >"$logs/parity.log" 2>&1 &
          ;;
        ui)
          "$root/crates/hdfs-namenode/harness/run-ui-compare.sh" "$logs/ui-work" >"$logs/ui.log" 2>&1 &
          ;;
        *)
          echo "run-gates: unknown gate $name" >&2
          exit 1
          ;;
      esac
      pids+=($!)
    done
    local i=0
    for pid in "${pids[@]}"; do
      name="${slow[$i]}"
      i=$((i + 1))
      local detail=""
      local status=0
      if ! wait "$pid"; then
        status=1
      fi
      case "$name" in
        crash-images)
          detail="$(grep -E '^(java|rust) images ' "$logs/crash-images.log" | tr '\n' ' ' | sed 's/ *$//' || true)"
          ;;
        differential)
          detail="$(grep -E '^differential checks=' "$logs/differential.log" | tail -1 || true)"
          ;;
        qjm)
          detail="$(grep -E '^qjm counts ' "$logs/qjm.log" | tail -1 || true)"
          ;;
        namespace)
          detail="$(grep -E '^(namespace fields=|datanode lines=|random steps=|coverage |client lines=|client steps=|client coverage |ha steps=|ha coverage |long steps=|long coverage |standby steps=|standby coverage |standby rss=|duration cases=|merge steps=|merge coverage |merge rss=|proc steps=|proc coverage |promo steps=|promo coverage |live steps=|live coverage )' "$logs/namespace.log" | tr '\n' ' ' | sed 's/ *$//' || true)"
          ;;
        parity)
          detail="$(grep -E '^parity checks=' "$logs/parity.log" | tail -1 || true)"
          if [[ "$status" == "0" ]]; then
            checks="$(sed -n 's/^parity checks=\([0-9]*\).*/\1/p' "$logs/parity.log" | tail -1)"
            if ! python3 "$check" parity --checks "${checks:-0}" >>"$logs/parity.log" 2>&1; then
              status=1
            fi
          fi
          ;;
        ui)
          detail="$(grep -E '^ui checks=' "$logs/ui.log" | tail -1 || true)"
          if [[ "$status" == "0" ]]; then
            checks="$(sed -n 's/^ui checks=\([0-9]*\).*/\1/p' "$logs/ui.log" | tail -1)"
            if ! python3 "$check" ui --checks "${checks:-0}" >>"$logs/ui.log" 2>&1; then
              status=1
            fi
          fi
          ;;
      esac
      if [[ "$status" == "0" && -n "$detail" ]]; then
        summary_line "$name PASS $detail log=$logs/${name}.log"
      else
        # A missing count used to abort here under set -e, so the summary
        # never named the slow gate. Keep the failure and the log tail.
        local tail
        tail="$(tail -n 40 "$logs/${name}.log" 2>/dev/null | tr '\n' '; ' || true)"
        summary_line "$name FAIL ${detail:-count=0} ${tail} log=$logs/${name}.log"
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

if [[ ${#BLOCKED_HOSTS[@]} -gt 0 ]]; then
  joined="$(IFS=,; echo "${BLOCKED_HOSTS[*]}")"
  export HDFS_RS_BLOCKED_HOSTS="$joined"
fi

GATE_ROOT="${HDFS_RS_CHECKOUT_ROOT:-$HOME/hdfs-rs-gate}"
DEST="$GATE_ROOT/$COMMIT"
mkdir -p "$GATE_ROOT"
if ! git -C "$SCRIPT_REPO" cat-file -e "${COMMIT}^{commit}" 2>/dev/null; then
  if ! git -C "$SCRIPT_REPO" fetch origin "$COMMIT" >/tmp/hdfs-rs-gate-fetch.log 2>&1; then
    rm -f /tmp/hdfs-rs-gate-fetch.log
    echo "run-gates: the commit is not in this repository" >&2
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
if [[ -f "$SCRIPT_REPO/verify/local/blocked-hosts" ]]; then
  mkdir -p "$DEST/verify/local"
  cp "$SCRIPT_REPO/verify/local/blocked-hosts" "$DEST/verify/local/blocked-hosts"
fi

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
guard_env=()
if [[ -n "${HDFS_RS_BLOCKED_HOSTS:-}" ]]; then
  guard_env+=(-e "HDFS_RS_BLOCKED_HOSTS=${HDFS_RS_BLOCKED_HOSTS}")
fi

# The checkout script is the commit's copy, so the container runs that commit's gates.
docker run --rm --cap-add NET_ADMIN \
  -e JAVA_HOME=/opt/java/openjdk \
  -e HADOOP_HOME=/var/cache/hdfs-rs/hadoop/hadoop-3.5.0 \
  -e JUNIT_LIB=/var/cache/hdfs-rs/junit \
  "${guard_env[@]}" \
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
exec /src/verify/run-gates.sh --inside${extra} "${COMMIT}"
EOF
)"
