#!/usr/bin/env python3
"""Compare Hadoop 3.5.0 Java checksums with the Rust CLI, NameNode WebHDFS and HttpFS."""
import json
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

root = Path(os.environ["ROOT"])
cp = os.environ["CP"]
cli = os.environ["CLI_BIN"]
rpc = os.environ.get("RPC_PORT", "38320")
nn_http = os.environ.get("NN_HTTP_PORT", "38370")
uri = f"hdfs://127.0.0.1:{rpc}"


def conf(mode):
    return root / ("conf-composite" if mode == "COMPOSITE_CRC" else "conf")


def java(mode, *args):
    p = subprocess.run(
        ["java", "-Xmx512m", "-Djava.net.preferIPv4Stack=true",
         "-cp", f"{conf(mode)}:{root / 'classes'}:{cp}", "DiffChecksum",
         args[0], uri, *args[1:]],
        text=True, capture_output=True, timeout=180,
    )
    if p.returncode:
        raise RuntimeError(f"Java failed: {p.stdout}\n{p.stderr}")
    return p.stdout


def web(port, path):
    url = f"http://127.0.0.1:{port}/webhdfs/v1{path}?op=GETFILECHECKSUM&user.name=hdfs"
    try:
        with urllib.request.urlopen(url, timeout=120) as r:
            c = json.load(r)["FileChecksum"]
            expected_length = 4 if c["algorithm"].startswith("COMPOSITE-") else 28
            expected_bytes = 4 if expected_length == 4 else 32
            if c["length"] != expected_length or len(c["bytes"]) != 2 * expected_bytes:
                return f"bad length {c}"
            return c["algorithm"] + " " + c["bytes"]
    except Exception as e:
        body = e.read().decode(errors="replace") if hasattr(e, "read") else str(e)
        return "ERROR " + body.strip()


def rust_cli(mode, paths):
    env = dict(os.environ, HADOOP_CONF_DIR=str(conf(mode)), HADOOP_USER_NAME="hdfs")
    out = {}
    # One process is normally enough; retry individually to identify failing files.
    p = subprocess.run([cli, "dfs", "-checksum", *paths], env=env, text=True,
                       capture_output=True, timeout=180)
    results = [p]
    if p.returncode:
        results = [
            subprocess.run([cli, "dfs", "-checksum", path], env=env, text=True,
                           capture_output=True, timeout=180)
            for path in paths
        ]
    for result in results:
        for line in result.stdout.splitlines():
            fields = line.split("\t")
            if len(fields) == 3:
                out[fields[0]] = fields[1] + " " + fields[2]
    for path in paths:
        if path not in out:
            out[path] = "ERROR " + p.stderr.strip()
    return out


def main():
    dirs = sys.argv[1:] or ["/cs", "/ez"]
    files = [line.split(" ", 1)[1] for line in java("MD5MD5CRC", "list", *dirs).splitlines()
             if line.startswith("FILE ")]
    if any("checksum" in f for f in files) and "/cs/f-0" in files:
        files += ["/cs/.snapshot/s1/f-513", "/cs/.snapshot/s1/f-0"]
    files.sort()
    if not files:
        raise SystemExit("no files to compare")
    failures = 0
    checks = 0
    baseline = {}
    for mode in ("MD5MD5CRC", "COMPOSITE_CRC"):
        expected = {}
        for line in java(mode, "checksum", mode, *files).splitlines():
            if line.startswith("SUM "):
                _, path, value = line.split(" ", 2)
                expected[path] = value
        rust = rust_cli(mode, files)
        for path in files:
            ref = expected.get(path, "MISSING")
            if mode == "MD5MD5CRC":
                baseline[path] = ref
            values = {
                "rust-cli": rust[path],
                # Hadoop's WebHDFS always returns MD5MD5CRC.
                "namenode-webhdfs": web(nn_http, path),
                "httpfs": web(38502 if mode == "COMPOSITE_CRC" else 38501, path),
            }
            bad = []
            if ref.startswith(("ERROR", "MISSING", "null")):
                bad.append("java")
            for name, value in values.items():
                want = baseline[path] if name == "namenode-webhdfs" else ref
                checks += 1
                if value != want:
                    bad.append(name)
            failures += len(bad)
            print(f"{'DIFF' if bad else 'OK'} {mode} {path} java={ref}", flush=True)
            for name, value in values.items():
                if name in bad:
                    print(f"    {name}={value}", flush=True)
    print(f"files={len(files)} comparisons={checks} differences={failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
