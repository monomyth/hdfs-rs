#!/usr/bin/env python3
"""Decide which hdfs-rs checks a diff must run.

Stdout is a shell env file. Stderr logs the selection, the reason, and precise
test picks. Keyless: this never reads TYPESAFE_API_KEY or AI_GATEWAY_API_KEY.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
NAME = re.compile(r"^[A-Za-z0-9_:]+$")
PKG = re.compile(r"^[A-Za-z0-9_-]+$")
MUST_KINDS = {"changed", "direct", "helper"}
FALLBACK_FILES = {"Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "rust-toolchain"}


def git(repo: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=False,
        text=True,
        capture_output=True,
    )


def rev(repo: Path, commit: str) -> str | None:
    result = git(repo, "rev-parse", "--verify", f"{commit}^{{commit}}")
    if result.returncode != 0:
        return None
    return result.stdout.strip()


def is_ancestor(repo: Path, older: str, newer: str) -> bool:
    return git(repo, "merge-base", "--is-ancestor", older, newer).returncode == 0


def log(message: str) -> None:
    print(f"affected: {message}", file=sys.stderr)


def emit(values: dict[str, str]) -> None:
    journal = (
        values.get("gate_crash_images") == "1"
        or values.get("gate_differential") == "1"
        or values.get("gate_qjm") == "1"
    )
    log(
        "selection={selection} reason={reason} journal={journal} "
        "cross_full={cross_full} map={map} tests={test_count} filter={filter}".format(
            selection=values.get("selection", ""),
            reason=values.get("reason", ""),
            journal="1" if journal else "0",
            cross_full=values.get("cross_full", "0"),
            map=values.get("map") or "-",
            test_count=values.get("test_count", "0"),
            filter=values.get("filter") or "-",
        )
    )
    for key, value in values.items():
        print(f"{key}={shlex.quote(value)}")


def package_names(repo: Path) -> dict[str, str]:
    found: dict[str, str] = {}
    for cargo in sorted((repo / "crates").glob("*/Cargo.toml")):
        name = None
        for line in cargo.read_text().splitlines():
            stripped = line.strip()
            if stripped.startswith("name") and "=" in stripped:
                name = stripped.split("=", 1)[1].strip().strip('"').strip("'")
                break
        if name:
            found[cargo.parent.name] = name
    return found


def crate_of(path: str, packages: dict[str, str]) -> str | None:
    parts = path.split("/")
    if len(parts) < 2 or parts[0] != "crates":
        return None
    return packages.get(parts[1])


def is_meta(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    return name in {".gitignore", ".gitattributes"} or path.startswith("internal/")


def is_doc(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    if name in {"README", "README.md", "LIMITS.md", "LICENSE", "LICENSE-APACHE", "LICENSE-MIT"}:
        return True
    if path.startswith("docs/"):
        return True
    return path.endswith(".md")


def is_harness(path: str) -> bool:
    return (
        path.startswith("crates/hdfs-journalnode/harness/")
        or path.startswith("crates/hdfs-journalnode/verify/")
        or path.startswith("verify/")
        or path == ".github/workflows/ci.yml"
        or path == "jevtest.toml"
    )


def is_journal_path(path: str) -> bool:
    return path.startswith("crates/hdfs-journalnode/") or path.startswith("verify/")


def is_ci_config(path: str) -> bool:
    return path.startswith(".github/") or path == "jevtest.toml"


def needs_full_cross(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    return name in {"Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "rust-toolchain"}


def is_journal_rust(path: str) -> bool:
    if not path.startswith("crates/hdfs-journalnode/"):
        return False
    return (
        path.startswith("crates/hdfs-journalnode/src/")
        or path.startswith("crates/hdfs-journalnode/tests/")
        or path.endswith("/build.rs")
        or path.endswith("Cargo.toml")
    )


def is_crate_code(path: str) -> bool:
    if not path.startswith("crates/"):
        return False
    return (
        "/src/" in path
        or "/tests/" in path
        or path.endswith("build.rs")
        or path.endswith("Cargo.toml")
        or path.endswith(".rs")
    )


def fallback_path(path: str) -> bool:
    name = path.rsplit("/", 1)[-1]
    return name in FALLBACK_FILES or name == "build.rs"


def parse_files_uncommitted(repo: Path) -> list[str]:
    result = git(repo, "status", "--porcelain", "-uall")
    if result.returncode != 0:
        sys.exit(result.stderr or "git status failed")
    files: list[str] = []
    for line in result.stdout.splitlines():
        if len(line) < 4:
            continue
        path = line[3:]
        if " -> " in path:
            path = path.split(" -> ", 1)[1]
        files.append(path)
    return files


def parse_files_range(repo: Path, base: str, head: str) -> list[str]:
    result = git(repo, "diff", "--name-only", base, head)
    if result.returncode != 0:
        sys.stderr.write(result.stderr)
        sys.exit(1)
    return [line for line in result.stdout.splitlines() if line]


def parse_hunks(repo: Path, args: list[str]) -> dict[str, list[tuple[int, int]]]:
    result = git(repo, "diff", "-U0", *args)
    if result.returncode != 0:
        sys.stderr.write(result.stderr)
        sys.exit(1)
    spans: dict[str, list[tuple[int, int]]] = {}
    path: str | None = None
    for line in result.stdout.splitlines():
        if line.startswith("+++ "):
            raw = line[4:].strip()
            if raw.startswith("b/"):
                raw = raw[2:]
            path = None if raw == "/dev/null" else raw.strip('"')
            continue
        match = HUNK.match(line)
        if match is None or path is None:
            continue
        old_start = int(match.group(1))
        old_count = int(match.group(2) or "1")
        new_start = int(match.group(3))
        new_count = int(match.group(4) or "1")
        if os.environ.get("AFFECTED_DIFF_SIDE") == "new":
            start, count = new_start, new_count
        else:
            start, count = old_start, old_count
        if count <= 0:
            continue
        spans.setdefault(path, []).append((start, start + count - 1))
    return spans


def intersects(spans: list[tuple[int, int]], start: int, end: int) -> bool:
    return any(start <= span_end and end >= span_start for span_start, span_end in spans)


def load_maps(repo: Path, extra: str) -> list[tuple[str, dict[str, object], Path]]:
    dirs: list[Path] = [repo / "internal" / "test-map"]
    env_dir = os.environ.get("HDFS_RS_TEST_MAP_DIR", "").strip()
    for raw in (extra, env_dir):
        if not raw:
            continue
        path = Path(raw)
        if path not in dirs:
            dirs.append(path)
    found = []
    seen: set[Path] = set()
    for directory in dirs:
        if not directory.is_dir():
            log(f"map dir missing {directory}")
            continue
        log(f"map dir {directory}")
        for path in sorted(directory.glob("*.json")):
            resolved = path.resolve()
            if resolved in seen:
                continue
            seen.add(resolved)
            try:
                data = json.loads(path.read_text())
            except json.JSONDecodeError:
                log(f"map unreadable {path}")
                continue
            commit = str(data.get("commit") or path.stem)
            found.append((commit, data, path))
    if not found:
        log("no test-map json found")
    return found


def choose_map(
    repo: Path,
    found: list[tuple[str, dict[str, object], Path]],
    base: str,
    head: str,
) -> tuple[str, dict[str, object], Path] | None:
    usable = []
    for commit, data, path in found:
        full = rev(repo, commit)
        if full is None:
            continue
        if not is_ancestor(repo, base, full):
            continue
        if not is_ancestor(repo, full, head):
            continue
        usable.append((full, data, path))
    if not usable:
        return None
    newest = usable[0]
    for cand in usable[1:]:
        if is_ancestor(repo, newest[0], cand[0]) and newest[0] != cand[0]:
            newest = cand
    return newest


def ensure_cargo_path() -> None:
    cargo_home = Path(os.environ.get("CARGO_HOME") or (Path.home() / ".cargo"))
    bin_dir = str(cargo_home / "bin")
    path = os.environ.get("PATH", "")
    parts = path.split(os.pathsep) if path else []
    if bin_dir not in parts:
        os.environ["PATH"] = bin_dir + (os.pathsep + path if path else "")


def jevtest_must(repo: Path, uncommitted: bool, base: str, head: str) -> set[str]:
    ensure_cargo_path()
    cargo = shutil.which("cargo")
    jevtest = shutil.which("cargo-jevtest") or shutil.which("jevtest")
    if cargo is None:
        raise RuntimeError("jevtest failed: cargo is not on PATH")
    if jevtest is None:
        raise RuntimeError("jevtest failed: cargo-jevtest is not installed")
    report = Path(os.environ.get("TMPDIR", "/tmp")) / f"jevtest-affected-{os.getpid()}.json"
    cmd = [
        cargo,
        "jevtest",
        "--no-jev",
        "--without-jev",
        "evidence",
        "--format",
        "json",
        "--json",
        str(report),
    ]
    if uncommitted:
        cmd.append("--uncommitted")
        log("jevtest --uncommitted")
    else:
        cmd.extend(["--base", base, "--head", head])
        log(f"jevtest --base {base} --head {head}")
    env = os.environ.copy()
    env.pop("TYPESAFE_API_KEY", None)
    env.pop("AI_GATEWAY_API_KEY", None)
    try:
        result = subprocess.run(cmd, cwd=repo, env=env, text=True, capture_output=True)
    except OSError as exc:
        raise RuntimeError(f"jevtest failed: {exc}") from exc
    if result.stderr:
        sys.stderr.write(result.stderr)
        if not result.stderr.endswith("\n"):
            sys.stderr.write("\n")
    if result.returncode != 0 or not report.is_file():
        if result.stdout:
            sys.stderr.write(result.stdout)
        raise RuntimeError(
            f"jevtest failed: exit {result.returncode} report={'yes' if report.is_file() else 'missing'}"
        )
    data = json.loads(report.read_text())
    log(f"jevtest ok candidates={len(data.get('candidates') or [])}")
    picked: set[str] = set()
    for cand in data.get("candidates", []):
        evidence = cand.get("evidence") or {}
        kind = str(evidence.get("kind") or "").split("(", 1)[0].lower()
        must = str(cand.get("must") or "").split("(", 1)[0].lower()
        if kind not in MUST_KINDS and must not in MUST_KINDS:
            continue
        module = cand.get("module") or ""
        name = cand.get("name") or ""
        full = f"{module}::{name}" if module else str(name)
        if NAME.fullmatch(full):
            picked.add(full)
    return picked


def covered_tests(data: dict[str, object], hunks: dict[str, list[tuple[int, int]]]) -> set[str]:
    picked: set[str] = set()
    tests = data.get("tests")
    if not isinstance(tests, list):
        return picked
    for test in tests:
        if not isinstance(test, dict):
            continue
        name = str(test.get("name") or "")
        if not NAME.fullmatch(name):
            continue
        if test.get("error"):
            picked.add(name)
            continue
        files = test.get("files") or {}
        if not isinstance(files, dict):
            continue
        hit = False
        for path, spans in files.items():
            changed = hunks.get(str(path))
            if not changed or not isinstance(spans, list):
                continue
            for span in spans:
                if (
                    isinstance(span, list)
                    and len(span) == 2
                    and intersects(changed, int(span[0]), int(span[1]))
                ):
                    hit = True
                    break
            if hit:
                break
        if hit:
            picked.add(name)
    return picked


def reach_filter(packages: list[str]) -> str:
    return " or ".join(f"rdeps({pkg})" for pkg in packages)


def main() -> None:
    repo = Path(os.environ["AFFECTED_REPO"]).resolve()
    uncommitted = os.environ.get("AFFECTED_UNCOMMITTED") == "1"
    run_all = os.environ.get("AFFECTED_ALL") == "1"
    map_dir = os.environ.get("AFFECTED_MAP_DIR", "")
    head = rev(repo, os.environ.get("AFFECTED_HEAD") or "HEAD")
    if head is None:
        sys.exit("affected: HEAD is not a commit")
    base_arg = os.environ.get("AFFECTED_BASE") or ""
    if run_all:
        base = head
    elif base_arg:
        base = rev(repo, base_arg)
        if base is None:
            sys.exit(f"affected: base {base_arg} is not a commit")
    elif uncommitted:
        base = head
    else:
        base_result = git(repo, "merge-base", head, "origin/main")
        if base_result.returncode != 0:
            sys.exit(base_result.stderr or "affected: no merge-base with origin/main")
        base = base_result.stdout.strip()

    values = {
        "selection": "none",
        "reason": "docs-only",
        "base": base,
        "head": head,
        "map": "",
        "filter": "",
        "gate_build": "0",
        "gate_unit": "0",
        "gate_fmt": "0",
        "gate_cross": "0",
        "gate_portcheck": "0",
        "gate_crash_images": "0",
        "gate_differential": "0",
        "gate_qjm": "0",
        "gate_namespace": "0",
        "gate_parity": "0",
        "gate_ui": "0",
        "test_count": "0",
        "cross_full": "0",
    }
    if run_all:
        values.update(
            {
                "selection": "all",
                "reason": "pre-review",
                "filter": "all()",
                "gate_build": "1",
                "gate_unit": "1",
                "gate_fmt": "1",
                "gate_cross": "1",
                "gate_portcheck": "1",
                "gate_crash_images": "1",
                "gate_differential": "1",
                "gate_qjm": "1",
                "gate_namespace": "1",
                "gate_parity": "1",
                "gate_ui": "1",
                "test_count": "-1",
                "cross_full": "1",
            }
        )
        emit(values)
        return

    files = parse_files_uncommitted(repo) if uncommitted else parse_files_range(repo, base, head)
    files = [path for path in files if not is_meta(path)]
    if not files or all(is_doc(path) for path in files):
        values["reason"] = "empty" if not files else "docs-only"
        emit(values)
        return

    packages = package_names(repo)
    journal = any(is_journal_rust(path) for path in files)
    harness = any(is_harness(path) for path in files)
    journal_scope = any(is_journal_path(path) for path in files)
    crate_code = any(is_crate_code(path) for path in files)
    ci_config = any(is_ci_config(path) for path in files)
    outside = [
        path
        for path in files
        if not is_doc(path)
        and not is_harness(path)
        and not is_crate_code(path)
        and not is_ci_config(path)
    ]
    changed_packages = sorted(
        {
            name
            for path in files
            if is_crate_code(path)
            for name in [crate_of(path, packages)]
            if name and PKG.fullmatch(name)
        }
    )
    workspace_fallback = any(
        path in {"Cargo.toml", "Cargo.lock", "rust-toolchain.toml", "rust-toolchain"}
        for path in files
    )
    build_file = any(fallback_path(path) for path in files) or workspace_fallback

    if outside or workspace_fallback:
        values.update(
            {
                "selection": "all",
                "reason": "toolchain" if any(path.startswith("rust-toolchain") for path in files) else "outside",
                "filter": "all()",
                "gate_build": "1",
                "gate_unit": "1",
                "gate_fmt": "1",
                "gate_cross": "1",
                "gate_portcheck": "1",
                "gate_crash_images": "1",
                "gate_differential": "1",
                "gate_qjm": "1",
                "gate_namespace": "1",
                "gate_parity": "1",
                "gate_ui": "1",
                "test_count": "-1",
                "cross_full": "1",
            }
        )
        if workspace_fallback and not any(path.startswith("rust-toolchain") for path in files):
            values["reason"] = "workspace-manifest"
        emit(values)
        return

    values["cross_full"] = "1" if any(needs_full_cross(path) for path in files) else "0"
    values["gate_build"] = "1" if (journal or harness or crate_code or ci_config) else "0"
    values["gate_fmt"] = "1" if crate_code else "0"
    values["gate_cross"] = "1" if crate_code or any(needs_full_cross(path) for path in files) else "0"
    values["gate_portcheck"] = "1" if journal or any(path.startswith("crates/hdfs-journalnode/verify/") for path in files) else "0"
    # Java journal-gate runs only when JournalNode or verify/ changed.
    slow = journal_scope
    values["gate_crash_images"] = "1" if slow else "0"
    values["gate_differential"] = "1" if slow else "0"
    values["gate_qjm"] = "1" if slow else "0"
    namenode = "hdfs-namenode" in changed_packages or any(
        path.startswith("crates/hdfs-namenode/") for path in files
    )
    values["gate_namespace"] = "1" if slow or namenode else "0"
    values["gate_parity"] = "1" if slow or namenode else "0"
    values["gate_ui"] = "1" if namenode else "0"
    if not crate_code:
        if any(path == "jevtest.toml" for path in files):
            values["gate_unit"] = "1"
            values["selection"] = "all"
            values["reason"] = "jevtest-config"
            values["filter"] = "all()"
            values["test_count"] = "-1"
            emit(values)
            return
        values["selection"] = "harness" if harness or journal_scope else "none"
        values["reason"] = "harness" if harness or journal_scope else "ci-config"
        emit(values)
        return

    values["gate_unit"] = "1"
    if not changed_packages:
        values["selection"] = "all"
        values["reason"] = "no-package"
        values["filter"] = "all()"
        values["test_count"] = "-1"
        emit(values)
        return

    reach = reach_filter(changed_packages)
    if build_file:
        values.update(
            {
                "selection": "reach",
                "reason": "build-file",
                "filter": reach,
                "test_count": "-1",
            }
        )
        emit(values)
        return

    chosen = choose_map(repo, load_maps(repo, map_dir), base, head)
    if uncommitted and (chosen is None or chosen[0] != head):
        log("uncommitted tree needs a map at HEAD")
        chosen = None
    if chosen is None:
        log("map-missing-or-stale: no usable internal/test-map commit between base and head")
        values.update(
            {
                "selection": "reach",
                "reason": "map-missing-or-stale",
                "filter": reach,
                "test_count": "-1",
            }
        )
        emit(values)
        return
    log(f"using map {chosen[2]} commit={chosen[0]}")

    map_commit, data, map_path = chosen
    values["map"] = str(map_path)
    if uncommitted:
        os.environ["AFFECTED_DIFF_SIDE"] = "old"
        hunks = parse_hunks(repo, ["HEAD"])
    elif map_commit == head:
        os.environ["AFFECTED_DIFF_SIDE"] = "new"
        hunks = parse_hunks(repo, [base, head])
    else:
        os.environ["AFFECTED_DIFF_SIDE"] = "old"
        hunks = parse_hunks(repo, [map_commit, head])

    try:
        must = jevtest_must(repo, uncommitted, base, head)
    except RuntimeError as exc:
        log(str(exc))
        if os.environ.get("AFFECTED_REQUIRE_JEVTEST") == "1":
            sys.exit(str(exc))
        values.update(
            {
                "selection": "reach",
                "reason": "jevtest-failed",
                "filter": reach,
                "test_count": "-1",
            }
        )
        emit(values)
        return

    covered = covered_tests(data, hunks)
    # rdeps() is applied to the filter below, so a covered test from a crate
    # outside the reach set does not run.
    picked = sorted(covered | must)
    if not picked:
        values.update(
            {
                "selection": "reach",
                "reason": "empty-selection",
                "filter": reach,
                "test_count": "-1",
            }
        )
        emit(values)
        return
    tests_expr = " or ".join(f"test(={name})" for name in picked)
    if len(changed_packages) == 1:
        reach_expr = reach
    else:
        reach_expr = f"({reach})"
    values.update(
        {
            "selection": "precise",
            "reason": "coverage+static",
            "filter": f"{reach_expr} and ({tests_expr})",
            "test_count": str(len(picked)),
        }
    )
    for name in sorted(must):
        print(f"must {name}", file=sys.stderr)
    for name in sorted(covered):
        print(f"covered {name}", file=sys.stderr)
    emit(values)


if __name__ == "__main__":
    main()
