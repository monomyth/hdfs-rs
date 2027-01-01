#!/usr/bin/env python3
"""Compare striped-file checksums with a stock Hadoop 3.5.0 Java cluster."""
import os
import select
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def wait_port(port):
    for _ in range(200):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} did not start")


def main():
    here = Path(__file__).resolve().parent
    binary = Path(sys.argv[1] if len(sys.argv) > 1 else here / "../../target/debug").resolve()
    hh = Path(os.environ.get("HADOOP_HOME", "/tmp/hdp/hadoop-3.5.0")) / "share/hadoop"
    jars = [str(hh / "hdfs"), str(hh / "common")]
    for d in ("common", "hdfs", "kms"):
        for j in sorted((hh / d).rglob("*.jar")):
            if j.name.endswith("-sources.jar"):
                continue
            if j.name.endswith("-tests.jar") and j.name not in (
                "hadoop-hdfs-3.5.0-tests.jar", "hadoop-common-3.5.0-tests.jar",
                "hadoop-hdfs-client-3.5.0-tests.jar"):
                continue
            jars.append(str(j))
    cp = ":".join(jars)
    ports = [39320, 39370, 39366, 39364, 39367, 38501, 38502] + list(range(39410, 39413)) + list(range(39420, 39423)) + list(range(39430, 39433))
    for port in ports:
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", port))
    processes = []
    with tempfile.TemporaryDirectory(prefix="hdfs-striped-checksum-") as tmp:
        root = Path(tmp)
        (root / "classes").mkdir()
        (root / "rust-dn").mkdir()
        env = dict(os.environ, HADOOP_USER_NAME="hdfs", HADOOP_LOG_DIR=str(root))
        def start(args, name, **kw):
            log = open(root / (name + ".log"), "w")
            p = subprocess.Popen(args, stderr=log, stdout=kw.pop("stdout", log), env=env, **kw)
            processes.append(p)
            return p
        try:
            subprocess.run(["javac", "--release", "17", "-cp", cp, "-d", str(root / "classes"),
                            str(here / "StripedChecksum.java"), str(here / "DiffChecksum.java")],
                           check=True, env=env)
            opts = ["-Xmx768m", "-Djava.net.preferIPv4Stack=true"]
            for pkg in ("java.io", "java.lang", "java.lang.reflect", "java.net", "java.util",
                        "java.util.concurrent", "java.nio", "sun.nio.ch"):
                opts.append(f"--add-opens=java.base/{pkg}=ALL-UNNAMED")
            def write_xml(path, values):
                import xml.etree.ElementTree as ET
                tree = ET.Element("configuration")
                for k, v in values.items():
                    prop = ET.SubElement(tree, "property")
                    ET.SubElement(prop, "name").text = k
                    ET.SubElement(prop, "value").text = str(v)
                ET.ElementTree(tree).write(path)

            java_dirs = []
            for i in range(4):
                confdir = root / f"java-conf-{i}"
                confdir.mkdir()
                nn = root / "java-nn"
                dn = root / f"java-dn-{i}"
                nn.mkdir(exist_ok=True)
                dn.mkdir(exist_ok=True)
                write_xml(confdir / "core-site.xml", {
                    "fs.defaultFS": "hdfs://127.0.0.1:39320",
                    "hadoop.tmp.dir": str(root / f"tmp-{i}"),
                })
                write_xml(confdir / "hdfs-site.xml", {
                    "dfs.namenode.name.dir": f"file://{nn}",
                    "dfs.datanode.data.dir": f"file://{dn}",
                    "dfs.namenode.rpc-address": "127.0.0.1:39320",
                    "dfs.namenode.http-address": "127.0.0.1:39370",
                    "dfs.datanode.address": f"127.0.0.1:{39400 + i * 10}",
                    "dfs.datanode.http.address": f"127.0.0.1:{39401 + i * 10}",
                    "dfs.datanode.ipc.address": f"127.0.0.1:{39402 + i * 10}",
                    "dfs.namenode.safemode.threshold-pct": 0,
                    "dfs.namenode.safemode.extension": 0,
                    "dfs.namenode.fs-limits.min-block-size": 65536,
                    "dfs.namenode.datanode.registration.ip-hostname-check": "false",
                })
                (confdir / "log4j.properties").write_text(
                    "log4j.rootLogger=ERROR, console\n"
                    "log4j.appender.console=org.apache.log4j.ConsoleAppender\n"
                    "log4j.appender.console.layout=org.apache.log4j.PatternLayout\n")
                java_dirs.append(confdir)
            server_opts = [o for o in opts if not o.startswith("-Xmx")] + ["-Xmx192m"]
            with open(root / "format.log", "w") as log:
                subprocess.run(["java", *server_opts, "-cp", f"{java_dirs[0]}:{cp}",
                                "org.apache.hadoop.hdfs.server.namenode.NameNode",
                                "-format", "-force", "-nonInteractive"],
                               check=True, env=env, stdout=log, stderr=log)
            start(["java", *server_opts, "-cp", f"{java_dirs[0]}:{cp}",
                   "org.apache.hadoop.hdfs.server.namenode.NameNode"], "java-nn")
            wait_port(39320)
            for i in range(1, 4):
                start(["java", *server_opts, "-cp", f"{java_dirs[i]}:{cp}",
                       "org.apache.hadoop.hdfs.server.datanode.DataNode"], f"java-dn-{i}")

            java = start(["java", *opts, f"-Dtest.build.data={root / 'mini'}",
                          "-cp", f"{root / 'classes'}:{cp}", "StripedChecksum", str(root)],
                         "java", stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

            def read_until(prefix, timeout=120):
                deadline = time.time() + timeout
                while time.time() < deadline:
                    ready, _, _ = select.select([java.stdout], [], [], 1)
                    if ready:
                        line = java.stdout.readline()
                        if not line:
                            break
                        print(line, end="", flush=True)
                        if line.startswith(prefix):
                            return line
                    elif java.poll() is not None:
                        break
                raise RuntimeError("Java cluster stopped or timed out")

            read_until("READY")
            conf = root / "conf"
            for name, c, port in (("httpfs", conf, 38501),
                                  ("httpfs-composite", root / "conf-composite", 38502)):
                start([str(binary / "hdfs-httpfs"), "--config-dir", str(c),
                       "--host", "127.0.0.1", "--port", str(port)], name)
                wait_port(port)
            compare_env = dict(env, ROOT=str(root), CP=cp, CLI_BIN=str(binary / "hdfs"),
                               RPC_PORT="39320", NN_HTTP_PORT="39370")
            result = subprocess.run([sys.executable, str(here / "compare.py"), "/striped"],
                                    env=compare_env)
            env["HDFS_RS_NEW_DATANODE"] = "1"
            dn = start([str(binary / "hdfs-datanode"), "--allow-xml", "--no-drop-in",
                        "--core-site", str(conf / "core-site.xml"),
                        "--hdfs-site", str(conf / "hdfs-site.xml")], "rust-dn")
            wait_port(39366)
            java.stdin.write("39366\n")
            java.stdin.flush()
            line = read_until("DATANODE ")
            failed = result.returncode != 0 or not line.strip().endswith("differences=0")
            if dn.poll() is not None:
                failed = True
            return 1 if failed else 0
        finally:
            if sys.exc_info()[0] is not None:
                for log in root.glob("*.log"):
                    print(f"--- {log.name} ---")
                    print("".join(log.read_text(errors="replace").splitlines(True)[-40:]))
            for p in reversed(processes):
                if p.poll() is None:
                    p.terminate()
            for p in processes:
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()


if __name__ == "__main__":
    sys.exit(main())
