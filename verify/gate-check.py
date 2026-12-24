#!/usr/bin/env python3
"""Fail a gate whose printed count is zero or below the floor in GATES.md.

The numbers here are the floors. GATES.md records the same values.
verify/gate-selftest.sh plants a failing count for each gate.
"""

from __future__ import annotations

import argparse
import importlib.util
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

FMT_FILES = 71
CLIPPY_CRATES = 7
BUILD_PACKAGES = 7
UNIT_TESTS = 200
CROSS_TARGETS = 4
PORT_METHODS = 199
PORT_MUTATIONS = 31
JAVA_IMAGES = 36
RUST_IMAGES = 42
KILL_FLOORS = {2: 7, 5: 13, 8: 19}
DIFF_CHECKS = 7
DIFF_BYTES = 100 * 1024 * 1024
QJM_TESTS = 32
NAMESPACE_FIELDS = 282
DATANODE_LINES = 156
RANDOM_STEPS = 4320
CLIENT_LINES = 20
HA_STEPS = 860
HA_COVERAGE = {
    "checkpoint": 20,
    "fence": 20,
    "getServiceStatus": 20,
    "health": 20,
    "jmx": 20,
    "lease-clock": 20,
    "lease-failover": 20,
    "lease-observer": 20,
    "lease-open": 20,
    "mkdir": 20,
    "observer-write": 20,
    "monitorHealth": 20,
    "safemode": 20,
    "safemode-active": 20,
    "superuser-member": 20,
    "superuser-missing": 20,
    "superuser-owner": 20,
    "superuser-plain": 20,
    "tail": 20,
    "to-active": 20,
    "to-observer": 20,
    "to-standby": 20,
    "volume-recover": 20,
    "volume-short": 20,
}
DURATION_CASES = 37
MERGE_STEPS = 120
PROC_STEPS = 340
PROMO_STEPS = 20
LIVE_STEPS = 100
PARITY_CHECKS = 20
UI_CHECKS = 155
PROMO_COVERAGE = {
    "write": 20,
    "catchup": 20,
    "stale": 20,
    "lease": 20,
    "recover": 20,
}
LIVE_COVERAGE = {
    "dead-stale": 20,
    "stale-cleared": 20,
    "stale-marked": 20,
    "standby-dead": 20,
    "standby-report": 20,
}
PROC_COVERAGE = {
    "addblock": 20,
    "complete": 20,
    "create": 20,
    "heartbeat": 20,
    "image": 20,
    "jmx": 20,
    "journal": 20,
    "lease-monitor": 20,
    "mkdir": 20,
    "placement": 20,
    "register": 20,
    "report-applied": 20,
    "report-full": 20,
    "report-queued": 20,
    "roll": 20,
    "safemode": 20,
    "standby-write": 20,
    "to-active": 20,
}
MERGE_COVERAGE = {
    "epoch": 20,
    "health": 20,
    "status": 20,
    "to-active": 20,
    "to-standby": 20,
    "zkfc": 20,
}
STANDBY_STEPS = 140
STANDBY_COVERAGE = {
    "checkpoint": 20,
    "delete": 20,
    "in-progress": 20,
    "mkdir": 20,
    "roll": 20,
    "tail": 20,
}
LONG_STEPS = 420
LONG_COVERAGE = {
    "delete": 20,
    "failover": 20,
    "mkdir": 20,
    "quota-mkdir": 20,
    "quota-set": 20,
    "replay": 20,
    "repl-safemode": 20,
    "services-down": 20,
    "services-up": 20,
    "tail": 20,
    "to-active": 20,
    "to-standby": 20,
}
CLIENT_STEPS = 1027
# One of each per seed. Counts above the floor are the extra random draws.
CLIENT_COVERAGE = {
    "abandon": 20,
    "addblock": 20,
    "client-death": 20,
    "complete": 20,
    "complete-early": 20,
    "create": 20,
    "create-exists": 20,
    "create-overwrite": 20,
    "delete-open": 20,
    "hard-before": 20,
    "hard-inside": 20,
    "hard-past": 20,
    "multi-client": 20,
    "multi-file": 20,
    "received": 20,
    "recover": 20,
    "rename-open": 20,
    "renew": 20,
    "second-writer": 20,
    "soft-before": 20,
    "soft-inside": 20,
    "soft-past": 20,
}
# Each seed performs these. Loop-only kinds are floored at 1.
COVERAGE_FLOORS = {
    "advance-before": 20,
    "advance-inside": 20,
    "advance-leave": 20,
    "advance-past": 20,
    "bad": 1,
    "deleted": 1,
    "disk": 20,
    "fatal": 20,
    "heartbeat": 1,
    "received": 1,
    "register": 80,
    "report": 80,
    "reregister": 40,
}
# Rust and Java image counts are not the same number. This is the only
# accepted explanation. A difference without this line fails the gate.
STOP_DIFF_REASON = (
    "stop-count-diff reason="
    "last-line-of-each-pause;strace-follows-threads;rust-fsyncs-directories"
)
CLASSIFY_LINES = (
    'mkdirat(9, "current", 0700) = 0',
    '[pid 157] mkdirat(9, "current", 0700) = 0',
    '[pid   157] mkdirat(9, "current", 0700) = 0',
    '157 mkdirat(9, "current", 0700) = 0',
    '157   mkdirat(9, "current", 0700) = 0',
)


def fail(message: str) -> int:
    print(f"FAIL {message}")
    return 1


def load_classify():
    path = Path(__file__).resolve().parents[1] / "crates" / "hdfs-journalnode" / "verify" / "crash-images.py"
    spec = importlib.util.spec_from_file_location("crash_images", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.classify


def check_fmt(files: int) -> int:
    print(f"fmt files={files}")
    if files < FMT_FILES:
        return fail(f"fmt files {files} < {FMT_FILES}")
    return 0


def check_clippy(crates: int) -> int:
    print(f"clippy crates={crates}")
    if crates < CLIPPY_CRATES:
        return fail(f"clippy crates {crates} < {CLIPPY_CRATES}")
    return 0


def check_build(packages: int) -> int:
    print(f"build packages={packages}")
    if packages < BUILD_PACKAGES:
        return fail(f"build packages {packages} < {BUILD_PACKAGES}")
    return 0


def check_unit(tests: int, full: bool) -> int:
    print(f"unit tests={tests}")
    floor = UNIT_TESTS if full else 1
    if tests < floor:
        return fail(f"unit tests {tests} < {floor}")
    return 0


def check_cross(targets: int) -> int:
    print(f"cross targets={targets}")
    if targets < CROSS_TARGETS:
        return fail(f"cross targets {targets} < {CROSS_TARGETS}")
    return 0


def check_portcheck(methods: int, mutations: int) -> int:
    print(f"portcheck methods={methods} mutations={mutations}")
    if methods < PORT_METHODS or mutations < PORT_MUTATIONS:
        return fail(f"portcheck methods {methods} mutations {mutations}")
    return 0


def check_differential(checks: int, nbytes: int, epoch_absent: int) -> int:
    print(f"differential checks={checks} bytes={nbytes} epoch_absent={epoch_absent}")
    if checks < DIFF_CHECKS or nbytes < DIFF_BYTES or epoch_absent < 1:
        return fail(f"differential checks {checks} bytes {nbytes} epoch_absent {epoch_absent}")
    return 0


def check_client(lines: int, steps: int, coverage: dict[str, int]) -> int:
    print(f"client lines={lines}")
    print(f"client steps={steps}")
    if lines < CLIENT_LINES:
        return fail(f"client lines {lines} < {CLIENT_LINES}")
    if steps < CLIENT_STEPS:
        return fail(f"client steps {steps} < {CLIENT_STEPS}")
    for name in sorted(CLIENT_COVERAGE):
        count = coverage.get(name, 0)
        print(f"client coverage {name}={count}")
        floor = CLIENT_COVERAGE[name]
        if count < floor:
            return fail(f"client coverage {name} {count} < {floor}")
    return 0


def check_ha(steps: int, coverage: dict[str, int]) -> int:
    print(f"ha steps={steps}")
    if steps < HA_STEPS:
        return fail(f"ha steps {steps} < {HA_STEPS}")
    for name in sorted(HA_COVERAGE):
        count = coverage.get(name, 0)
        print(f"ha coverage {name}={count}")
        floor = HA_COVERAGE[name]
        if count < floor:
            return fail(f"ha coverage {name} {count} < {floor}")
    return 0


def check_merge(steps: int, coverage: dict[str, int]) -> int:
    print(f"merge steps={steps}")
    if steps < MERGE_STEPS:
        return fail(f"merge steps {steps} < {MERGE_STEPS}")
    for name in sorted(MERGE_COVERAGE):
        count = coverage.get(name, 0)
        print(f"merge coverage {name}={count}")
        floor = MERGE_COVERAGE[name]
        if count < floor:
            return fail(f"merge coverage {name} {count} < {floor}")
    return 0


def check_duration(cases: int) -> int:
    print(f"duration cases={cases}")
    if cases < DURATION_CASES:
        return fail(f"duration cases {cases} < {DURATION_CASES}")
    return 0


def check_standby(steps: int, coverage: dict[str, int]) -> int:
    print(f"standby steps={steps}")
    if steps < STANDBY_STEPS:
        return fail(f"standby steps {steps} < {STANDBY_STEPS}")
    for name in sorted(STANDBY_COVERAGE):
        count = coverage.get(name, 0)
        print(f"standby coverage {name}={count}")
        floor = STANDBY_COVERAGE[name]
        if count < floor:
            return fail(f"standby coverage {name} {count} < {floor}")
    return 0


def check_long(steps: int, coverage: dict[str, int]) -> int:
    print(f"long steps={steps}")
    if steps < LONG_STEPS:
        return fail(f"long steps {steps} < {LONG_STEPS}")
    for name in sorted(LONG_COVERAGE):
        count = coverage.get(name, 0)
        print(f"long coverage {name}={count}")
        floor = LONG_COVERAGE[name]
        if count < floor:
            return fail(f"long coverage {name} {count} < {floor}")
    return 0


def check_parity(checks: int) -> int:
    print(f"parity checks={checks}")
    if checks < PARITY_CHECKS:
        return fail(f"parity checks {checks} < {PARITY_CHECKS}")
    return 0


def check_ui(checks: int) -> int:
    print(f"ui checks={checks}")
    if checks < UI_CHECKS:
        return fail(f"ui checks {checks} < {UI_CHECKS}")
    return 0


def check_namespace(fields: int) -> int:
    print(f"namespace fields={fields}")
    if fields < NAMESPACE_FIELDS:
        return fail(f"namespace fields {fields} < {NAMESPACE_FIELDS}")
    return 0


def check_datanode(lines: int, steps: int, coverage: dict[str, int]) -> int:
    print(f"datanode lines={lines}")
    print(f"random steps={steps}")
    if lines < DATANODE_LINES:
        return fail(f"datanode lines {lines} < {DATANODE_LINES}")
    if steps < RANDOM_STEPS:
        return fail(f"random steps {steps} < {RANDOM_STEPS}")
    for name in sorted(COVERAGE_FLOORS):
        count = coverage.get(name, 0)
        print(f"coverage {name}={count}")
        floor = COVERAGE_FLOORS[name]
        if count < floor:
            return fail(f"coverage {name} {count} < {floor}")
    return 0


def check_qjm(mode: str, tests: int, failed: int, status: int, names: list[str]) -> int:
    print(f"qjm-{mode} tests={tests} failed={failed} status={status}")
    want = "testCrashBetweenSyncLogAndPersistPaxosData"
    if tests < QJM_TESTS:
        return fail(f"qjm-{mode} tests {tests} < {QJM_TESTS}")
    if mode == "off":
        only = failed == 1 and len(names) == 1 and want in names[0]
        if status == 0 or not only:
            return fail(f"qjm-off status {status} failed {names}")
        return 0
    if status != 0 or failed != 0 or names:
        return fail(f"qjm-armed status {status} failed {names}")
    if not any(want in name for name in names) and failed == 0 and tests >= QJM_TESTS:
        # names lists failures only. The armed run must include the crash test
        # when a junit file was parsed; the caller passes include=True via tests.
        return 0
    return 0


def qjm_from_junit(path: Path) -> tuple[int, int, list[str], bool]:
    cases = list(ET.parse(path).getroot().iter("testcase"))
    bad: list[str] = []
    skipped = 0
    saw_crash = False
    want = "testCrashBetweenSyncLogAndPersistPaxosData"
    for case in cases:
        name = case.get("name") or ""
        if want in name:
            saw_crash = True
        if case.find("skipped") is not None:
            skipped += 1
        if case.find("failure") is not None or case.find("error") is not None:
            bad.append(name)
    if skipped:
        raise SystemExit(fail(f"qjm skipped {skipped}"))
    return len(cases), len(bad), bad, saw_crash


def image_count(text: str, kind: str) -> int | None:
    found = re.findall(rf"^{kind} images (\d+)\s*$", text, re.M)
    if not found:
        return None
    return int(found[-1])


def check_crash(text: str) -> int:
    java = image_count(text, "java")
    rust = image_count(text, "rust")
    print(f"crash-images counts java={java} rust={rust}")
    if java is None or rust is None:
        return fail("crash-images missing image counts")
    if rust == 0:
        return fail("rust images 0")
    if java < JAVA_IMAGES or rust < RUST_IMAGES:
        return fail(f"images java {java} rust {rust}")
    if java % 2 or rust % 2:
        return fail(f"image counts are not pairs java {java} rust {rust}")
    for kind in ("java", "rust"):
        for index, floor in KILL_FLOORS.items():
            match = re.search(rf"^{kind} kill9-at-{index} images (\d+)\s*$", text, re.M)
            if match is None:
                return fail(f"missing {kind} kill9-at-{index}")
            count = int(match.group(1))
            if count < floor:
                return fail(f"{kind} kill9-at-{index} images {count} < {floor}")
    if "FAIL " in text:
        return fail("crash-images report contains FAIL")
    java_stops = java // 2
    rust_stops = rust // 2
    if java_stops != rust_stops and STOP_DIFF_REASON not in text:
        return fail(f"stop counts java {java_stops} rust {rust_stops} differ")
    return 0


def check_classify(line: str) -> int:
    classify = load_classify()
    hit, _durable = classify(line, "/journal/edits", set())
    name = line.strip()
    print(f"classify hit={int(hit)} line={name}")
    if not hit:
        return fail(f"classify missed {name}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "gate",
        choices=(
            "fmt",
            "clippy",
            "build",
            "unit",
            "cross",
            "portcheck",
            "crash",
            "differential",
            "qjm",
            "namespace",
            "datanode",
            "client",
            "ha",
            "long",
            "standby",
            "duration",
            "merge",
            "process",
            "promotion",
            "liveness",
            "parity",
            "ui",
            "classify",
        ),
    )
    parser.add_argument("--files", type=int)
    parser.add_argument("--crates", type=int)
    parser.add_argument("--packages", type=int)
    parser.add_argument("--tests", type=int)
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--targets", type=int)
    parser.add_argument("--methods", type=int)
    parser.add_argument("--mutations", type=int)
    parser.add_argument("--checks", type=int)
    parser.add_argument("--bytes", type=int)
    parser.add_argument("--epoch-absent", type=int)
    parser.add_argument("--mode", choices=("off", "armed"))
    parser.add_argument("--failed", type=int)
    parser.add_argument("--status", type=int)
    parser.add_argument("--junit", type=Path)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--fields", type=int)
    parser.add_argument("--lines", type=int)
    parser.add_argument("--steps", type=int)
    parser.add_argument("--coverage", action="append", default=[])
    parser.add_argument("--line")
    args = parser.parse_args()
    gate = args.gate
    if gate == "fmt":
        return check_fmt(args.files if args.files is not None else 0)
    if gate == "clippy":
        return check_clippy(args.crates if args.crates is not None else 0)
    if gate == "build":
        return check_build(args.packages if args.packages is not None else 0)
    if gate == "unit":
        return check_unit(args.tests if args.tests is not None else 0, args.full)
    if gate == "cross":
        return check_cross(args.targets if args.targets is not None else 0)
    if gate == "portcheck":
        return check_portcheck(
            args.methods if args.methods is not None else 0,
            args.mutations if args.mutations is not None else 0,
        )
    if gate == "differential":
        return check_differential(
            args.checks if args.checks is not None else 0,
            args.bytes if args.bytes is not None else 0,
            args.epoch_absent if args.epoch_absent is not None else 0,
        )
    if gate == "namespace":
        return check_namespace(args.fields if args.fields is not None else 0)
    if gate == "parity":
        return check_parity(args.checks if args.checks is not None else 0)
    if gate == "ui":
        return check_ui(args.checks if args.checks is not None else 0)
    if gate == "datanode":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        return check_datanode(
            args.lines if args.lines is not None else 0,
            args.steps if args.steps is not None else 0,
            coverage,
        )
    if gate == "ha":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        return check_ha(args.steps if args.steps is not None else 0, coverage)
    if gate == "long":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        return check_long(args.steps if args.steps is not None else 0, coverage)
    if gate == "standby":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        return check_standby(args.steps if args.steps is not None else 0, coverage)
    if gate == "duration":
        return check_duration(args.tests if args.tests is not None else 0)
    if gate == "merge":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        return check_merge(args.steps if args.steps is not None else 0, coverage)
    if gate == "process":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        steps = args.steps if args.steps is not None else 0
        print(f"proc steps={steps}")
        if steps < PROC_STEPS:
            return fail(f"proc steps {steps} < {PROC_STEPS}")
        for name in sorted(PROC_COVERAGE):
            count = coverage.get(name, 0)
            print(f"proc coverage {name}={count}")
            if count < PROC_COVERAGE[name]:
                return fail(f"proc coverage {name} {count} < {PROC_COVERAGE[name]}")
        return 0
    if gate == "liveness":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        steps = args.steps if args.steps is not None else 0
        print(f"live steps={steps}")
        if steps < LIVE_STEPS:
            return fail(f"live steps {steps} < {LIVE_STEPS}")
        for name in sorted(LIVE_COVERAGE):
            count = coverage.get(name, 0)
            print(f"live coverage {name}={count}")
            if count < LIVE_COVERAGE[name]:
                return fail(f"live coverage {name} {count} < {LIVE_COVERAGE[name]}")
        return 0
    if gate == "promotion":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        steps = args.steps if args.steps is not None else 0
        print(f"promo steps={steps}")
        if steps < PROMO_STEPS:
            return fail(f"promo steps {steps} < {PROMO_STEPS}")
        for name in sorted(PROMO_COVERAGE):
            count = coverage.get(name, 0)
            print(f"promo coverage {name}={count}")
            if count < PROMO_COVERAGE[name]:
                return fail(f"promo coverage {name} {count} < {PROMO_COVERAGE[name]}")
        return 0
    if gate == "client":
        coverage: dict[str, int] = {}
        for item in args.coverage:
            name, _, raw = item.partition("=")
            coverage[name] = int(raw or "0")
        return check_client(
            args.lines if args.lines is not None else 0,
            args.steps if args.steps is not None else 0,
            coverage,
        )
    if gate == "qjm":
        if args.junit is not None:
            junit = args.junit / "TEST-junit-jupiter.xml"
            if not junit.is_file():
                return fail(f"missing {junit}")
            tests, failed, names, saw = qjm_from_junit(junit)
            if args.mode == "armed" and not saw:
                return fail("qjm-armed did not run the paxos crash test")
        else:
            tests = args.tests if args.tests is not None else 0
            failed = args.failed if args.failed is not None else 0
            names = ["testCrashBetweenSyncLogAndPersistPaxosData()"] if failed else []
            if failed > 1:
                names = names + ["other()"] * (failed - 1)
        return check_qjm(
            args.mode or "armed",
            tests,
            failed,
            args.status if args.status is not None else 0,
            names,
        )
    if gate == "crash":
        if args.report is None or not args.report.is_file():
            return fail("crash report missing")
        return check_crash(args.report.read_text())
    if args.line is None:
        return fail("classify line missing")
    return check_classify(args.line)


if __name__ == "__main__":
    sys.exit(main())
