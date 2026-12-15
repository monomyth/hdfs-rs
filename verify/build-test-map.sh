#!/usr/bin/env bash
# One cargo-llvm-cov run per nextest test. Writes internal/test-map/<commit>.json
# run-on-crusher.sh calls this. No network, no API key, no cluster.
set -euo pipefail

REPO=""
OUT_DIR=""
FILTER="all()"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo)
      REPO="$2"
      shift 2
      ;;
    --out)
      OUT_DIR="$2"
      shift 2
      ;;
    --filter)
      FILTER="$2"
      shift 2
      ;;
    *)
      echo "unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

REPO="${REPO:-$(cd "$(dirname "$0")/.." && pwd)}"
COMMIT="$(git -C "$REPO" rev-parse HEAD)"
if ! git -C "$REPO" diff --quiet || ! git -C "$REPO" diff --cached --quiet; then
  echo "build-test-map: $REPO has uncommitted changes; the map commit would not match the sources" >&2
  exit 2
fi
OUT_DIR="${OUT_DIR:-$REPO/internal/test-map}"
mkdir -p "$OUT_DIR"
OUT="$OUT_DIR/${COMMIT}.json"
LIST="$(mktemp)"
PARTS="$(mktemp -d)"
trap 'rm -rf "$LIST" "$PARTS"' EXIT

unset TYPESAFE_API_KEY AI_GATEWAY_API_KEY || true

cargo nextest list --manifest-path "$REPO/Cargo.toml" --workspace -E "$FILTER" \
  --message-format json >"$LIST"

python3 - "$LIST" "$PARTS/tests.tsv" <<'PY'
import json
import sys

src, dest = sys.argv[1], sys.argv[2]
data = json.load(open(src))
rows = []
for suite in data.get("rust-suites", {}).values():
    package = suite.get("package-name") or ""
    binary = suite.get("binary-id") or ""
    for name, case in suite.get("testcases", {}).items():
        if case.get("ignored"):
            continue
        if not package or not binary or not name:
            continue
        rows.append(f"{package}\t{binary}\t{name}")
rows.sort()
open(dest, "w").write("\n".join(rows) + ("\n" if rows else ""))
print(len(rows), file=sys.stderr)
PY

COUNT="$(wc -l <"$PARTS/tests.tsv" | tr -d ' ')"
echo "build-test-map: $COUNT tests at $COMMIT" >&2
if [[ "$COUNT" == "0" ]]; then
  echo "build-test-map: no tests matched $FILTER" >&2
  exit 1
fi

index=0
first=1
while IFS=$'\t' read -r package binary name; do
  index=$((index + 1))
  lcov="$PARTS/${index}.lcov"
  # binary ids for integration tests contain "::". Quote them.
  expr="package(=${package}) and binary_id(${binary}) and test(=${name})"
  echo "build-test-map: $index/$COUNT $package $name" >&2
  # --no-clean keeps the instrumented build. Profraw from the previous test
  # would otherwise be merged into this report.
  if [[ -d "$REPO/target/llvm-cov-target" ]]; then
    find "$REPO/target/llvm-cov-target" \( -name '*.profraw' -o -name '*.profdata' \) -delete
  fi
  set +e
  if [[ "$first" == "1" ]]; then
    timeout 180 cargo llvm-cov nextest --manifest-path "$REPO/Cargo.toml" --locked \
      --lcov --output-path "$lcov" -E "$expr"
    status=$?
    first=0
  else
    timeout 180 cargo llvm-cov nextest --manifest-path "$REPO/Cargo.toml" --locked \
      --no-clean --lcov --output-path "$lcov" -E "$expr"
    status=$?
  fi
  set -e
  if [[ "$status" -ne 0 ]]; then
    echo "build-test-map: $name exited $status" >&2
    printf '%s\n' "$status" >"$PARTS/${index}.err"
  fi
done <"$PARTS/tests.tsv"

python3 - "$REPO" "$COMMIT" "$PARTS" "$OUT" <<'PY'
import json
import sys
from pathlib import Path

repo, commit, parts, out = sys.argv[1:]
root = Path(repo).resolve()
parts = Path(parts)
tests = []
for line in (parts / "tests.tsv").read_text().splitlines():
    package, binary, name = line.split("\t")
    index = len(tests) + 1
    lcov = parts / f"{index}.lcov"
    err = parts / f"{index}.err"
    files: dict[str, list[int]] = {}
    current = None
    if lcov.is_file():
        for raw in lcov.read_text(errors="replace").splitlines():
            if raw.startswith("SF:"):
                sf = raw[3:]
                path = Path(sf)
                if path.is_absolute():
                    try:
                        rel = path.resolve().relative_to(root).as_posix()
                    except ValueError:
                        current = None
                        continue
                else:
                    rel = path.as_posix()
                current = rel
                files.setdefault(current, [])
            elif raw.startswith("DA:") and current is not None:
                num, hits = raw[3:].split(",", 1)
                if int(hits) > 0:
                    files[current].append(int(num))
    ranges = {}
    for rel, lines in files.items():
        if not lines:
            continue
        ordered = sorted(set(lines))
        spans = []
        start = prev = ordered[0]
        for num in ordered[1:]:
            if num == prev + 1:
                prev = num
                continue
            spans.append([start, prev])
            start = prev = num
        spans.append([start, prev])
        ranges[rel] = spans
    entry = {
        "package": package,
        "binary": binary,
        "name": name,
        "files": ranges,
    }
    if err.is_file():
        entry["error"] = err.read_text().strip()
    tests.append(entry)

payload = {
    "commit": commit,
    "generator": "cargo-llvm-cov nextest, one run per test",
    "tests": tests,
}
Path(out).write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
print(out)
PY
