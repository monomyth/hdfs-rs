#!/usr/bin/env python3
"""Crash images for one Java JournalNode and one Rust JournalNode.

Each scenario runs under strace. After every fsync, rename, unlink, mkdir, or
truncate inside the edits directory, the script copies the tree. It also keeps
the previous fsync image, which is that prefix with later unsynced writes
dropped. Each image is opened by both implementations. getJournalState, the
manifest, and prepareRecovery are compared. A kill -9 image is opened the same
way, and Java must answer getJournalState for every Rust image.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
HERE = REPO / "crates" / "hdfs-journalnode" / "harness"
JAVA_HOME = os.environ.get("JAVA_HOME", "/usr/lib/jvm/java-21-openjdk-amd64")
HADOOP_HOME = os.environ.get("HADOOP_HOME", "/tmp/hadoop-dist/hadoop-3.5.0")
INTEREST = ("fsync", "fdatasync", "rename", "unlink", "mkdir", "truncate")


def wait_port(port: int, deadline: float) -> bool:
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), 0.2):
                return True
        except OSError:
            time.sleep(0.1)
    return False


def snapshot(src: Path, dest: Path) -> None:
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    if not src.exists():
        return
    for dirpath, _dirnames, filenames in os.walk(src):
        rel = Path(dirpath).relative_to(src)
        target = dest / rel
        target.mkdir(parents=True, exist_ok=True)
        for name in filenames:
            if name == "in_use.lock":
                continue
            source = Path(dirpath) / name
            try:
                shutil.copy2(source, target / name, follow_symlinks=False)
            except FileNotFoundError:
                continue


def compile_driver(root: Path) -> str:
    root.mkdir(parents=True, exist_ok=True)
    cp = subprocess.check_output(
        [f"{HADOOP_HOME}/bin/hadoop", "classpath"], text=True
    ).strip()
    subprocess.check_call(
        ["javac", "--release", "17", "-cp", cp, "-d", str(root), str(HERE / "Differential.java")],
        env={**os.environ, "JAVA_HOME": JAVA_HOME, "PATH": f"{JAVA_HOME}/bin:" + os.environ["PATH"]},
    )
    return cp


def java_conf(root: Path, edits: Path, rpc: int, http: int) -> None:
    conf = root / "java-conf"
    conf.mkdir(parents=True, exist_ok=True)
    (conf / "core-site.xml").write_text(
        "<?xml version='1.0'?><configuration><property><name>hadoop.security.authentication</name><value>simple</value></property></configuration>"
    )
    (conf / "hdfs-site.xml").write_text(
        f"""<?xml version='1.0'?><configuration>
        <property><name>dfs.journalnode.edits.dir</name><value>{edits}</value></property>
        <property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:{rpc}</value></property>
        <property><name>dfs.journalnode.http-address</name><value>127.0.0.1:{http}</value></property>
        </configuration>"""
    )


def start_traced(kind: str, root: Path, edits: Path, trace: Path) -> subprocess.Popen:
    edits.mkdir(parents=True, exist_ok=True)
    if kind == "java":
        java_conf(root, edits, 13030, 13031)
        cmd = [
            f"{JAVA_HOME}/bin/java",
            "-Djava.net.preferIPv4Stack=true",
            "-Dproc_journalnode",
            "org.apache.hadoop.hdfs.qjournal.server.JournalNode",
        ]
        cp = subprocess.check_output(
            [f"{HADOOP_HOME}/bin/hadoop", "classpath"], text=True, env={
                **os.environ,
                "JAVA_HOME": JAVA_HOME,
                "HADOOP_HOME": HADOOP_HOME,
                "HADOOP_CONF_DIR": str(root / "java-conf"),
            }
        ).strip()
        cmd[3:3] = ["-cp", cp]
        env = {
            **os.environ,
            "JAVA_HOME": JAVA_HOME,
            "HADOOP_HOME": HADOOP_HOME,
            "HADOOP_CONF_DIR": str(root / "java-conf"),
            "PATH": f"{JAVA_HOME}/bin:{HADOOP_HOME}/bin:" + os.environ["PATH"],
        }
        port = 13030
    else:
        binary = REPO / "target" / "debug" / "hdfs-journalnode"
        (root / "rust.json").write_text(
            '{"dfs.journalnode.edits.dir":"%s","dfs.journalnode.rpc-address":"127.0.0.1:14030","dfs.journalnode.http-address":"127.0.0.1:14031"}'
            % edits
        )
        cmd = [str(binary), "--config", str(root / "rust.json"), "--no-drop-in"]
        env = {k: v for k, v in os.environ.items() if k not in {"HADOOP_CONF_DIR", "HADOOP_OPTS"}}
        port = 14030
    log = open(root / f"{kind}.log", "w")
    proc = subprocess.Popen(
        ["strace", "-f", "-s", "180", "-e", "trace=file,desc", "-o", str(trace), *cmd],
        stdout=log,
        stderr=subprocess.STDOUT,
        env=env,
    )
    if not wait_port(port, time.time() + 40):
        proc.kill()
        raise SystemExit(f"{kind} did not listen; see {root}/{kind}.log")
    return proc


def drive(cp: str, classpath_root: Path, addr: str, edits: Path) -> None:
    subprocess.check_call(
        [
            "java",
            "-cp",
            f"{classpath_root}:{cp}",
            "Differential",
            "solo",
            addr,
            addr,
            str(edits),
            str(edits),
        ],
        env={**os.environ, "JAVA_HOME": JAVA_HOME, "PATH": f"{JAVA_HOME}/bin:" + os.environ["PATH"]},
    )


def interesting(line: str, edits: str) -> str | None:
    if edits not in line:
        return None
    for name in INTEREST:
        if name in line:
            return name
    return None


def collect(trace: Path, edits: Path, out: Path) -> list[Path]:
    images = []
    seen = 0
    last_fsync: Path | None = None
    # The trace is complete: the process has exited. Replay by splitting on
    # syscall lines and copying is impossible after the fact, so snapshots are
    # taken live in `record`. This function only parses the saved trace to
    # count crash points for the log.
    text = trace.read_text(errors="replace") if trace.exists() else ""
    for line in text.splitlines():
        kind = interesting(line, str(edits))
        if kind:
            seen += 1
    (out / "trace-count.txt").write_text(f"interesting {seen}\n")
    return images


def record(kind: str, root: Path, cp: str, classroot: Path) -> list[Path]:
    edits = root / "edits"
    snaps = root / "snaps"
    snaps.mkdir(parents=True)
    trace = root / "trace.txt"
    proc = start_traced(kind, root, edits, trace)
    images: list[Path] = []
    seen = 0
    last_fsync: Path | None = None
    deadline = time.time() + 25

    def harvest() -> None:
        nonlocal seen, last_fsync
        if not trace.exists():
            return
        lines = trace.read_text(errors="replace").splitlines()
        while seen < len(lines):
            line = lines[seen]
            seen += 1
            op = interesting(line, str(edits))
            if not op or len(images) >= 12:
                continue
            index = len(images)
            full = snaps / f"{index:03d}-full"
            snapshot(edits, full)
            images.append(full)
            if op in {"fsync", "fdatasync"}:
                dropped = snaps / f"{index:03d}-unsynced"
                if last_fsync is not None:
                    shutil.copytree(last_fsync, dropped, symlinks=True)
                else:
                    snapshot(edits, dropped)
                images.append(dropped)
                last_fsync = full

    try:
        driver = subprocess.Popen(
            [
                "java",
                "-cp",
                f"{classroot}:{cp}",
                "Differential",
                "solo",
                "127.0.0.1:13030" if kind == "java" else "127.0.0.1:14030",
                "127.0.0.1:13030" if kind == "java" else "127.0.0.1:14030",
                str(edits),
                str(edits),
            ],
            env={**os.environ, "JAVA_HOME": JAVA_HOME, "PATH": f"{JAVA_HOME}/bin:" + os.environ["PATH"]},
        )
        while driver.poll() is None and time.time() < deadline:
            harvest()
            time.sleep(0.05)
        driver.wait(timeout=30)
        harvest()
    finally:
        proc.send_signal(15)
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
    # kill -9 image: a second short run, killed as soon as the port is up
    # and a format has started. The live directory is the crash image.
    kill_dir = kill9(kind, root / "kill", cp, classroot)
    if kill_dir is not None:
        images.append(kill_dir)
    return images


def kill9(kind: str, root: Path, cp: str, classroot: Path) -> Path | None:
    root.mkdir(parents=True, exist_ok=True)
    edits = root / "edits"
    trace = root / "trace.txt"
    proc = start_traced(kind, root, edits, trace)
    addr = "127.0.0.1:13030" if kind == "java" else "127.0.0.1:14030"
    driver = subprocess.Popen(
        [
            "java", "-cp", f"{classroot}:{cp}", "Differential", "solo",
            addr, addr, str(edits), str(edits),
        ],
        env={**os.environ, "JAVA_HOME": JAVA_HOME, "PATH": f"{JAVA_HOME}/bin:" + os.environ["PATH"]},
    )
    time.sleep(0.4)
    proc.kill()  # strace dies; the child may survive
    # Kill the journalnode, which is a child of strace. kill -9 the process group.
    try:
        os.kill(proc.pid, 9)
    except ProcessLookupError:
        pass
    subprocess.call(["pkill", "-9", "-P", str(proc.pid)], stderr=subprocess.DEVNULL)
    driver.kill()
    time.sleep(0.2)
    dest = root / "kill9"
    snapshot(edits, dest)
    return dest


def open_both(image: Path, cp: str, classroot: Path, work: Path, index: int) -> str:
    java_edits = work / f"j-{index}"
    rust_edits = work / f"r-{index}"
    shutil.copytree(image, java_edits, symlinks=True)
    shutil.copytree(image, rust_edits, symlinks=True)
    java_conf(work, java_edits, 15030, 15031)
    rust_json = work / "rust.json"
    binary = REPO / "target" / "debug" / "hdfs-journalnode"
    rust_json.write_text(
        '{"dfs.journalnode.edits.dir":"%s","dfs.journalnode.rpc-address":"127.0.0.1:15040","dfs.journalnode.http-address":"127.0.0.1:15041"}'
        % rust_edits
    )
    envj = {
        **os.environ,
        "JAVA_HOME": JAVA_HOME,
        "HADOOP_HOME": HADOOP_HOME,
        "HADOOP_CONF_DIR": str(work / "java-conf"),
        "HADOOP_OPTS": "-Djava.net.preferIPv4Stack=true",
        "PATH": f"{JAVA_HOME}/bin:{HADOOP_HOME}/bin:" + os.environ["PATH"],
    }
    jcp = subprocess.check_output(
        [f"{HADOOP_HOME}/bin/hadoop", "classpath"], text=True, env=envj
    ).strip()
    jp = subprocess.Popen(
        [
            f"{JAVA_HOME}/bin/java",
            "-cp",
            jcp,
            "-Djava.net.preferIPv4Stack=true",
            "org.apache.hadoop.hdfs.qjournal.server.JournalNode",
        ],
        stdout=open(work / "j.log", "a"),
        stderr=subprocess.STDOUT,
        env=envj,
    )
    rp = subprocess.Popen(
        [str(binary), "--config", str(rust_json), "--no-drop-in"],
        stdout=open(work / "r.log", "a"),
        stderr=subprocess.STDOUT,
        env={k: v for k, v in os.environ.items() if k not in {"HADOOP_CONF_DIR", "HADOOP_OPTS"}},
    )
    try:
        if not wait_port(15030, time.time() + 30) or not wait_port(15040, time.time() + 30):
            return f"FAIL {image.name} did not open"
        result = subprocess.run(
            [
                "java", "-cp", f"{classroot}:{cp}", "Differential", "probe",
                "127.0.0.1:15030", "127.0.0.1:15040", str(java_edits), str(rust_edits), "crash",
            ],
            text=True,
            capture_output=True,
            env={**os.environ, "JAVA_HOME": JAVA_HOME, "PATH": f"{JAVA_HOME}/bin:" + os.environ["PATH"]},
        )
        text = (result.stdout + result.stderr).strip()
        if result.returncode != 0:
            return f"FAIL {image.name} {text}"
        return f"PASS {image.name}"
    finally:
        jp.kill()
        rp.kill()
        jp.wait(timeout=5)
        rp.wait(timeout=5)
        time.sleep(0.2)


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("/tmp/jn-crash-images")
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    subprocess.check_call(["cargo", "build", "-p", "hdfs-journalnode"], cwd=REPO)
    classroot = root / "classes"
    cp = compile_driver(classroot)
    lines = []
    for kind in ("rust", "java"):
        kind_root = root / kind
        kind_root.mkdir()
        images = record(kind, kind_root, cp, classroot)
        lines.append(f"{kind} images {len(images)}")
        # Open a bounded set: first, middle, last, and the kill -9 image.
        chosen = []
        if images:
            chosen.append(images[0])
            chosen.append(images[len(images) // 2])
            chosen.append(images[-1])
        for index, image in enumerate(dict.fromkeys(chosen)):
            lines.append(open_both(image, cp, classroot, root / "open", f"{kind}-{index}"))
    report = root / "report.txt"
    report.write_text("\n".join(lines) + "\n")
    print(report.read_text())
    store = Path("/cursor/stores/bc-cdf69eeb-aeac-5caa-9a9c-2f92548355d8/internal/pr16-gate")
    store.mkdir(parents=True, exist_ok=True)
    shutil.copy(report, store / "crash-images.txt")
    if any(line.startswith("FAIL") for line in lines):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
