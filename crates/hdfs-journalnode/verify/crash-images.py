#!/usr/bin/env python3
"""Stop a JournalNode at every watched mutating syscall and open each image.

The preload raises SIGSTOP after open/rename/unlink/mkdir/fsync/ftruncate on
the edits tree. This process copies the tree (and the last fsync image, which
drops unsynced writes) at every stop, then continues. Every image is opened
by both a Java 3.5.0 JournalNode and the Rust JournalNode. Java must answer
getJournalState for every Rust image. Separate runs kill -9 at several stops.
"""

from __future__ import annotations

import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
HERE = REPO / "crates" / "hdfs-journalnode" / "harness"
VERIFY = Path(__file__).resolve().parent
JAVA_HOME = os.environ.get("JAVA_HOME", "/usr/lib/jvm/java-21-openjdk-amd64")
HADOOP_HOME = os.environ.get("HADOOP_HOME", "/tmp/hadoop-dist/hadoop-3.5.0")
KILL_AT = {2, 5, 8}


def gate_log_dir() -> Path:
    override = os.environ.get("HDFS_RS_GATE_ROOT", "").strip()
    if override:
        return Path(override)
    return REPO / "target" / "gate"


def port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), 0.05):
            return True
    except OSError:
        return False


def wait_port(port: int, deadline: float) -> bool:
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), 0.2):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def snapshot(src: Path, dest: Path) -> None:
    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True)
    if not src.exists():
        return
    for dirpath, _dirs, files in os.walk(src):
        rel = Path(dirpath).relative_to(src)
        target = dest / rel
        target.mkdir(parents=True, exist_ok=True)
        for name in files:
            if name == "in_use.lock":
                continue
            try:
                shutil.copy2(Path(dirpath) / name, target / name, follow_symlinks=False)
            except FileNotFoundError:
                continue


def hadoop_cp(conf: Path | None = None) -> str:
    env = {**os.environ, "JAVA_HOME": JAVA_HOME, "HADOOP_HOME": HADOOP_HOME}
    if conf is not None:
        env["HADOOP_CONF_DIR"] = str(conf)
    return subprocess.check_output([f"{HADOOP_HOME}/bin/hadoop", "classpath", "--glob"], text=True, env=env).strip()


def compile_driver(classroot: Path) -> str:
    classroot.mkdir(parents=True, exist_ok=True)
    cp = hadoop_cp()
    subprocess.check_call(
        [f"{JAVA_HOME}/bin/javac", "--release", "17", "-cp", cp, "-d", str(classroot), str(HERE / "Differential.java")]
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


def drive(classroot: Path, cp: str, addr: str, edits: Path) -> subprocess.Popen:
    return subprocess.Popen(
        [f"{JAVA_HOME}/bin/java", "-cp", f"{classroot}:{cp}", "Differential", "solo", addr, addr, str(edits), str(edits)],
        stdout=open(edits.parent / "client.log", "w"),
        stderr=subprocess.STDOUT,
    )


def process_alive(pid: int) -> bool:
    return Path(f"/proc/{pid}").exists()


def process_stopped(pid: int) -> bool:
    # strace -f stops every thread. A thread can still be listed under
    # /proc/<pid>/task after it has exited. status.exists() is then true, and
    # the following open returns ESRCH. Python 3.10 raises that as
    # ProcessLookupError [Errno 3], which used to abort the run before any
    # image was checked. A thread that has already exited is not a stop.
    # Threads that are still stopped are still read, and those stops are
    # still snapshotted and opened by Java.
    task = Path(f"/proc/{pid}/task")
    try:
        entries = list(task.iterdir())
    except (FileNotFoundError, ProcessLookupError):
        return False
    for tid in entries:
        status = tid / "status"
        try:
            text = status.read_text()
        except (FileNotFoundError, ProcessLookupError):
            continue
        for line in text.splitlines():
            if line.startswith("State:") and ("stopped" in line or "tracing" in line):
                return True
    return False


def resume(pid: int) -> None:
    task = Path(f"/proc/{pid}/task")
    try:
        tids = [int(tid.name) for tid in task.iterdir()]
    except (FileNotFoundError, ProcessLookupError):
        tids = [pid]
    for tid in tids:
        try:
            os.kill(tid, signal.SIGCONT)
        except ProcessLookupError:
            continue


def classify(line: str, watch: str, watched: set[int]) -> tuple[bool, bool]:
    # strace -f prints one of these leaders, then the syscall:
    #   mkdirat(...)
    #   [pid 157] mkdirat(...)
    #   [pid   157] mkdirat(...)          width-padded inside the brackets
    #   157 mkdirat(...)
    #   157   mkdirat(...)                width-padded pid column
    # `^\d+ ` removes one space only, so the padded column leaves the name
    # as `  mkdirat`, which matches none of the syscall sets.
    body = line.strip()
    body = re.sub(r"^\[pid\s+\d+\]\s+", "", body)
    body = re.sub(r"^\d+\s+", "", body)
    body = body.lstrip()
    body = re.sub(r"\)\s+=", ") =", body)
    if ") =" not in body or "(" not in body:
        return False, False
    call, result = body.rsplit(") =", 1)
    if "(" not in call:
        return False, False
    name, args = call.split("(", 1)
    name = name.strip()
    try:
        ret = int(result.strip().split()[0])
    except ValueError:
        return False, False
    parts = split_args(args)
    if name in {"openat", "mkdirat", "unlinkat"} and len(parts) >= 2:
        dirfd = fd_arg(parts[0])
        path = unquote(parts[1])
        relative = not path.startswith("/")
        hit = watch in path or relative or (dirfd is not None and dirfd in watched)
        if name == "openat" and ret >= 0 and hit:
            watched.add(ret)
        flags = parts[2] if len(parts) > 2 else ""
        if name == "openat":
            return hit and ret >= 0 and ("O_CREAT" in flags or "O_TRUNC" in flags), False
        return hit and ret == 0, False
    if name in {"renameat", "renameat2"} and len(parts) >= 4:
        old_fd = fd_arg(parts[0])
        new_fd = fd_arg(parts[2])
        old = unquote(parts[1])
        new = unquote(parts[3])
        hit = (
            watch in old
            or watch in new
            or not old.startswith("/")
            or not new.startswith("/")
            or old_fd in watched
            or new_fd in watched
        )
        return hit and ret == 0, False
    if name in {"fsync", "fdatasync", "ftruncate"} and parts:
        fd = fd_arg(parts[0])
        hit = fd is not None and fd in watched and ret == 0
        return hit, hit and name != "ftruncate"
    return False, False


def split_args(args: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    quote = False
    for char in args:
        if char == '"':
            quote = not quote
            current.append(char)
        elif char == "," and not quote:
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(char)
    if current:
        parts.append("".join(current).strip())
    return parts


def fd_arg(text: str) -> int | None:
    text = text.strip()
    if text == "AT_FDCWD":
        return None
    try:
        return int(text)
    except ValueError:
        return None


def unquote(text: str) -> str:
    text = text.strip()
    if text.startswith('"') and '"' in text[1:]:
        return text[1:text.rfind('"')]
    return text


def record_preload(
    root: Path,
    cmd: list[str],
    env: dict[str, str],
    port: int,
    edits: Path,
    snaps: Path,
    log: Path,
    classroot: Path,
    cp: str,
    kill_at: set[int],
) -> list[Path]:
    so = root.parent / "watch.so"
    if not so.exists():
        subprocess.check_call(["gcc", "-shared", "-fPIC", "-o", str(so), str(VERIFY / "watch.c")])
    env = {**env, "LD_PRELOAD": str(so), "HDFS_WATCH": str(edits), "HDFS_WATCH_LOG": str(log)}
    proc = subprocess.Popen(
        cmd,
        stdout=open(root / "java.log", "w"),
        stderr=subprocess.STDOUT,
        env=env,
        start_new_session=True,
    )
    images: list[Path] = []
    last_fsync: Path | None = None
    client: subprocess.Popen | None = None
    started = time.time()
    stop = 0
    killed = False
    while True:
        if client is None and port_open(port):
            client = drive(classroot, cp, f"127.0.0.1:{port}", edits)
        if client is None and time.time() - started > 60:
            os.killpg(proc.pid, signal.SIGKILL)
            raise SystemExit(f"java did not listen; see {root}/java.log")
        try:
            waited, status = os.waitpid(proc.pid, os.WUNTRACED | os.WNOHANG)
        except ChildProcessError:
            break
        if waited == 0:
            if client is not None and client.poll() is not None:
                time.sleep(0.3)
                if client.poll() is not None:
                    break
            time.sleep(0.02)
            continue
        if not os.WIFSTOPPED(status):
            break
        text = log.read_text(errors="replace") if log.exists() else ""
        line = text.splitlines()[-1] if text.splitlines() else ""
        index = stop
        stop += 1
        full = snaps / f"{index:04d}-full"
        snapshot(edits, full)
        unsynced = snaps / f"{index:04d}-unsynced"
        if last_fsync is None:
            unsynced.mkdir(parents=True)
        else:
            shutil.copytree(last_fsync, unsynced, symlinks=True)
        images.extend([full, unsynced])
        if line.startswith("fsync") or line.startswith("fdatasync"):
            last_fsync = full
        if index in kill_at:
            os.killpg(proc.pid, signal.SIGKILL)
            if client is not None:
                client.kill()
            killed = True
            death = snaps / f"{index:04d}-kill9"
            snapshot(edits, death)
            images.append(death)
            break
        os.kill(proc.pid, signal.SIGCONT)
    if not killed and client is not None:
        client.kill()
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait(timeout=5)
    return images


def record(kind: str, root: Path, classroot: Path, cp: str, kill_at: set[int]) -> list[Path]:
    edits = root / "edits"
    edits.mkdir(parents=True)
    snaps = root / "snaps"
    snaps.mkdir()
    log = root / "stops.log"
    if kind == "java":
        java_conf(root, edits, 13030, 13031)
        jcp = hadoop_cp(root / "java-conf")
        cmd = [
            f"{JAVA_HOME}/bin/java", "-cp", jcp, "-Djava.net.preferIPv4Stack=true",
            "org.apache.hadoop.hdfs.qjournal.server.JournalNode",
        ]
        port = 13030
        env = {**os.environ, "JAVA_HOME": JAVA_HOME, "HADOOP_HOME": HADOOP_HOME, "HADOOP_CONF_DIR": str(root / "java-conf")}
        return record_preload(root, cmd, env, port, edits, snaps, log, classroot, cp, kill_at)
    else:
        (root / "rust.json").write_text(
            '{"dfs.journalnode.edits.dir":"%s","dfs.journalnode.rpc-address":"127.0.0.1:14030","dfs.journalnode.http-address":"127.0.0.1:14031"}' % edits
        )
        cmd = [str(REPO / "target" / "debug" / "hdfs-journalnode"), "--config", str(root / "rust.json"), "--no-drop-in"]
        port = 14030
        env = {k: v for k, v in os.environ.items() if k not in {"HADOOP_CONF_DIR", "HADOOP_OPTS"}}
    traced = "openat,mkdirat,renameat,renameat2,unlinkat,fsync,fdatasync,ftruncate"
    proc = subprocess.Popen(
        ["strace", "-f", "-s", "240", "-e", f"trace={traced}", "-e", f"inject={traced}:signal=STOP", "-o", str(log), *cmd],
        stdout=open(root / f"{kind}.log", "w"),
        stderr=subprocess.STDOUT,
        env=env,
        start_new_session=True,
    )
    child = 0
    for _ in range(50):
        kids = subprocess.run(["pgrep", "-P", str(proc.pid)], text=True, capture_output=True).stdout.split()
        if kids:
            child = int(kids[0])
            break
        time.sleep(0.02)
    if child == 0:
        proc.kill()
        raise SystemExit(f"{kind} tracer has no child")
    images: list[Path] = []
    last_fsync: Path | None = None
    client: subprocess.Popen | None = None
    started = time.time()
    watched: set[int] = set()
    stop = 0
    killed = False
    offset = 0
    pending = ""
    idle_stopped = 0
    while True:
        if client is None and port_open(port):
            client = drive(classroot, cp, f"127.0.0.1:{port}", edits)
        if client is None and time.time() - started > 180:
            proc.kill()
            raise SystemExit(f"{kind} did not listen; see {root}/{kind}.log")
        if not process_stopped(child):
            idle_stopped = 0
            if client is not None and client.poll() is not None and not process_alive(child):
                break
            if client is not None and client.poll() is not None:
                time.sleep(0.3)
                if not process_stopped(child):
                    break
            time.sleep(0.01)
            continue
        if not log.exists():
            time.sleep(0.01)
            continue
        with log.open("rb") as handle:
            handle.seek(offset)
            chunk = handle.read()
            offset = handle.tell()
        if not chunk:
            idle_stopped += 1
            if idle_stopped >= 5:
                resume(child)
                idle_stopped = 0
            time.sleep(0.01)
            continue
        idle_stopped = 0
        pending += chunk.decode("utf-8", "replace")
        parts = pending.split("\n")
        pending = parts.pop()
        calls = [item for item in parts if re.search(r"\)\s+=", item)]
        if not calls:
            resume(child)
            continue
        line = calls[-1]
        for earlier in calls[:-1]:
            classify(earlier, str(edits), watched)
        hit, durable = classify(line, str(edits), watched)
        if hit:
            index = stop
            stop += 1
            full = snaps / f"{index:04d}-full"
            snapshot(edits, full)
            unsynced = snaps / f"{index:04d}-unsynced"
            if last_fsync is None:
                unsynced.mkdir(parents=True)
            else:
                shutil.copytree(last_fsync, unsynced, symlinks=True)
            images.extend([full, unsynced])
            if durable:
                last_fsync = full
            if index in kill_at:
                os.killpg(proc.pid, signal.SIGKILL)
                if client is not None:
                    client.kill()
                killed = True
                death = snaps / f"{index:04d}-kill9"
                snapshot(edits, death)
                images.append(death)
                break
        resume(child)
    if not killed and client is not None:
        client.kill()
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait(timeout=5)
    return images


def open_both(image: Path, cp: str, classroot: Path, work: Path, label: str, report) -> None:
    java_edits = work / f"j-{label}"
    rust_edits = work / f"r-{label}"
    if java_edits.exists():
        shutil.rmtree(java_edits)
    if rust_edits.exists():
        shutil.rmtree(rust_edits)
    shutil.copytree(image, java_edits, symlinks=True)
    shutil.copytree(image, rust_edits, symlinks=True)
    java_conf(work, java_edits, 15030, 15031)
    jcp = hadoop_cp(work / "java-conf")
    envj = {**os.environ, "JAVA_HOME": JAVA_HOME, "HADOOP_HOME": HADOOP_HOME, "HADOOP_CONF_DIR": str(work / "java-conf")}
    rust_json = work / "rust.json"
    rust_json.write_text(
        '{"dfs.journalnode.edits.dir":"%s","dfs.journalnode.rpc-address":"127.0.0.1:15040","dfs.journalnode.http-address":"127.0.0.1:15041"}'
        % rust_edits
    )
    jp: subprocess.Popen | None = None
    rp: subprocess.Popen | None = None
    java_up = False
    rust_up = False
    try:
        for _attempt in (1, 2):
            if jp is not None:
                jp.kill()
                jp.wait(timeout=5)
            if rp is not None:
                rp.kill()
                rp.wait(timeout=5)
            time.sleep(0.2)
            jp = subprocess.Popen(
                [f"{JAVA_HOME}/bin/java", "-cp", jcp, "-Djava.net.preferIPv4Stack=true",
                 "org.apache.hadoop.hdfs.qjournal.server.JournalNode"],
                stdout=open(work / "j.log", "a"), stderr=subprocess.STDOUT, env=envj,
            )
            rp = subprocess.Popen(
                [str(REPO / "target" / "debug" / "hdfs-journalnode"), "--config", str(rust_json), "--no-drop-in"],
                stdout=open(work / "r.log", "a"), stderr=subprocess.STDOUT,
                env={k: v for k, v in os.environ.items() if k not in {"HADOOP_CONF_DIR", "HADOOP_OPTS"}},
            )
            java_up = wait_port(15030, time.time() + 20)
            rust_up = wait_port(15040, time.time() + 20)
            if java_up and rust_up:
                break
        if not java_up or not rust_up:
            report.write(f"FAIL {label} java_up={java_up} rust_up={rust_up}\n")
            return
        result = subprocess.run(
            [f"{JAVA_HOME}/bin/java", "-cp", f"{classroot}:{cp}", "Differential", "probe",
             "127.0.0.1:15030", "127.0.0.1:15040", str(java_edits), str(rust_edits), "crash"],
            text=True, capture_output=True,
        )
        body = (result.stdout + result.stderr).strip().replace("\n", " | ")
        answered = "java=" in body or "PASS" in result.stdout or result.returncode == 0
        # A completed probe means Java answered, including a matching error class.
        if result.returncode == 0:
            report.write(f"PASS {label} java-answered {body}\n")
        else:
            report.write(f"FAIL {label} java-answered={answered} {body}\n")
    finally:
        if jp is not None:
            jp.kill()
            jp.wait(timeout=5)
        if rp is not None:
            rp.kill()
            rp.wait(timeout=5)


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("/tmp/jn-crash-images")
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True)
    subprocess.check_call(["cargo", "build", "-p", "hdfs-journalnode"], cwd=REPO)
    classroot = root / "classes"
    cp = compile_driver(classroot)
    report_path = root / "report.txt"
    counts: dict[str, int] = {}
    with report_path.open("w") as report:
        for kind in ("rust", "java"):
            images = record(kind, root / kind, classroot, cp, set())
            counts[kind] = len(images)
            report.write(f"{kind} images {len(images)}\n")
            report.flush()
            for image in images:
                open_both(image, cp, classroot, root / "open", f"{kind}-{image.name}", report)
                report.flush()
            # Targeted kill -9 at stops 2, 5, and 8. A fresh process each time.
            for stop in sorted(KILL_AT):
                killed = record(kind, root / f"{kind}-kill-{stop}", classroot, cp, {stop})
                report.write(f"{kind} kill9-at-{stop} images {len(killed)}\n")
                for image in killed:
                    if image.name.endswith("kill9"):
                        open_both(image, cp, classroot, root / "open", f"{kind}-kill{stop}-{image.name}", report)
                        report.flush()
        java_stops = counts.get("java", 0) // 2
        rust_stops = counts.get("rust", 0) // 2
        if java_stops != rust_stops:
            report.write(
                "stop-count-diff reason="
                "last-line-of-each-pause;strace-follows-threads;rust-fsyncs-directories\n"
            )
    text = report_path.read_text()
    print(text, end="" if text.endswith("\n") else "\n")
    try:
        log_dir = gate_log_dir()
        log_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy(report_path, log_dir / "crash-images.txt")
    except OSError:
        pass
    checker = REPO / "verify" / "gate-check.py"
    checked = subprocess.run([sys.executable, str(checker), "crash", "--report", str(report_path)])
    if "FAIL " in text or checked.returncode != 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
