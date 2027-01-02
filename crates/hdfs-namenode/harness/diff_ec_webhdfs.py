#!/usr/bin/env python3
"""Side-by-side Hadoop 3.5.0 / hdfs-rs differential for erasure-coding WebHDFS and HttpFS."""
import getpass, json, os, shutil, socket, subprocess, sys, tempfile, time
import urllib.error, urllib.parse, urllib.request
from pathlib import Path
from xml.sax.saxutils import escape

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
HADOOP_HOME = os.environ.get("HADOOP_HOME", "/tmp/hdp/hadoop-3.5.0")
if not Path(HADOOP_HOME, "share/hadoop/hdfs").is_dir():
    HADOOP_HOME = str(Path.home() / ".cache/hdfs-rs/hadoop/hadoop-3.5.0")
H = Path(HADOOP_HOME) / "share/hadoop"
JOPTS = ["-Xmx512m", "-Djava.net.preferIPv4Stack=true"] + [
    "--add-opens=java.base/" + p + "=ALL-UNNAMED"
    for p in ["java.io", "java.lang", "java.lang.reflect", "java.net", "java.nio", "java.util", "java.util.concurrent"]
]

def free_ports(n):
    socks, ports = [], []
    for _ in range(n):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        socks.append(s)
        ports.append(s.getsockname()[1])
    for s in socks:
        s.close()
    return ports

def xml(path, props):
    body = "".join(
        "<property><name>%s</name><value>%s</value></property>\n" % (escape(k), escape(str(v)))
        for k, v in props.items()
    )
    Path(path).write_text("<configuration>\n" + body + "</configuration>\n")

def request(base, method, path, op, user, params=None):
    q = [("op", op), ("user.name", user)] + list((params or {}).items())
    url = base.rstrip("/") + path + "?" + urllib.parse.urlencode(q)
    req = urllib.request.Request(url, method=method, data=b"" if method in ("PUT", "POST") else None)

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None

    opener = urllib.request.build_opener(NoRedirect, urllib.request.ProxyHandler({}))
    try:
        res = opener.open(req, timeout=20)
    except urllib.error.HTTPError as e:
        res = e
    raw = res.read().decode("utf-8", "replace")
    try:
        body = json.loads(raw) if raw else ""
    except ValueError:
        body = raw
    return {"status": res.status, "content_type": res.headers.get("Content-Type"), "body": body}

class Cluster:
    def __init__(self, kind, root, nn_bin=None, httpfs_bin=None):
        self.kind = kind
        self.root = Path(root) / kind
        for d in ["conf", "nn", "dn", "jn/current", "tmp", "logs", "httpfs-temp"]:
            (self.root / d).mkdir(parents=True, exist_ok=True)
        self.rpc, self.http, self.hfs, self.dn, self.dnhttp, self.dnipc = free_ports(6)
        self.user = "hdfs" if kind == "java" else getpass.getuser()
        self.procs = {}
        self.nn_bin, self.httpfs_bin = nn_bin, httpfs_bin
        c = self.root
        self.cp = ":".join(
            [str(c / "conf"), str(H / "hdfs"), str(H / "common")]
            + sorted(
                str(p)
                for sub in ["common", "hdfs"]
                for p in list((H / sub).glob("*.jar")) + list((H / sub / "lib").glob("*.jar"))
                if not p.name.endswith("-tests.jar") and not p.name.endswith("-sources.jar")
            )
        )
        (c / "conf/log4j.properties").write_text(
            "log4j.rootLogger=WARN, console\n"
            "log4j.appender.console=org.apache.log4j.ConsoleAppender\n"
            "log4j.appender.console.target=System.err\n"
            "log4j.appender.console.layout=org.apache.log4j.PatternLayout\n"
        )
        core = {"fs.defaultFS": "hdfs://127.0.0.1:%d" % self.rpc, "hadoop.tmp.dir": c / "tmp"}
        hfs = {
            "httpfs.http.port": self.hfs,
            "httpfs.http.hostname": "127.0.0.1",
            "httpfs.hadoop.config.dir": c / "conf",
        }
        for u in set(["hdfs", "box", getpass.getuser(), self.user]):
            core["hadoop.proxyuser.%s.hosts" % u] = "*"
            core["hadoop.proxyuser.%s.users" % u] = "*"
            core["hadoop.proxyuser.%s.groups" % u] = "*"
            hfs["httpfs.proxyuser.%s.hosts" % u] = "*"
            hfs["httpfs.proxyuser.%s.groups" % u] = "*"
        hd = {
            "dfs.namenode.name.dir": "file://" + str(c / "nn"),
            "dfs.datanode.data.dir": "file://" + str(c / "dn"),
            "dfs.namenode.rpc-address": "127.0.0.1:%d" % self.rpc,
            "dfs.namenode.http-address": "127.0.0.1:%d" % self.http,
            "dfs.datanode.address": "127.0.0.1:%d" % self.dn,
            "dfs.datanode.http.address": "127.0.0.1:%d" % self.dnhttp,
            "dfs.datanode.ipc.address": "127.0.0.1:%d" % self.dnipc,
            "dfs.replication": 1,
            "dfs.namenode.replication.min": 1,
            "dfs.namenode.safemode.threshold-pct": 0,
            "dfs.namenode.safemode.extension": 0,
            "dfs.permissions.enabled": "true",
        }
        if kind == "rust":
            core["fs.defaultFS"] = "hdfs://ns1"
            hd.update({
                "dfs.nameservices": "ns1",
                "dfs.ha.namenodes.ns1": "nn1",
                "dfs.namenode.rpc-address.ns1.nn1": "127.0.0.1:%d" % self.rpc,
            })
        xml(c / "conf/core-site.xml", core)
        xml(c / "conf/hdfs-site.xml", hd)
        xml(c / "conf/httpfs-site.xml", hfs)
        (c / "conf/httpfs-signature.secret").write_text("ec-web-diff-secret")
        self.env = dict(os.environ, HADOOP_USER_NAME=self.user, HADOOP_LOG_DIR=str(c / "logs"))

    def java(self, *args):
        return ["java"] + JOPTS + ["-cp", self.cp] + list(args)

    def start_proc(self, name, cmd, env=None):
        f = open(self.root / "logs" / (name + ".log"), "a")
        self.procs[name] = subprocess.Popen(cmd, env=env or self.env, stdout=f, stderr=subprocess.STDOUT)
        f.close()

    def wait(self, name, port):
        for _ in range(160):
            p = self.procs[name]
            if p.poll() is not None:
                raise RuntimeError("%s %s exited:\n%s" % (self.kind, name, self.log(name)))
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.25)
        raise RuntimeError("%s %s did not listen on %d:\n%s" % (self.kind, name, port, self.log(name)))

    def log(self, name):
        return (self.root / "logs" / (name + ".log")).read_text(errors="replace")[-3000:]

    def stop(self, name):
        p = self.procs.pop(name, None)
        if p and p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    def close(self):
        for n in list(self.procs):
            self.stop(n)

    def start_nn(self):
        c = self.root
        if self.kind == "java":
            self.start_proc("nn", self.java("org.apache.hadoop.hdfs.server.namenode.NameNode"))
        else:
            self.start_proc("nn", [
                self.nn_bin, "--allow-xml", "--no-drop-in",
                "--core-site", str(c / "conf/core-site.xml"),
                "--hdfs-site", str(c / "conf/hdfs-site.xml"),
                "--journal", str(c / "jn"),
            ])
        self.wait("nn", self.rpc)
        self.wait("nn", self.http)
        if self.kind == "rust":
            self.rust_httpfs_http = self.http

    def activate(self):
        c = self.root
        if self.kind == "rust":
            r = subprocess.run(
                self.java("org.apache.hadoop.hdfs.tools.DFSHAAdmin", "-ns", "ns1", "-transitionToActive", "nn1"),
                env=self.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=60,
            )
            if r.returncode:
                raise RuntimeError("activate failed: " + r.stdout.decode(errors="replace"))
        for _ in range(120):
            r = request(self.web, "GET", "/", "GETECPOLICIES", self.user)
            if r["status"] == 200:
                return
            time.sleep(0.25)
        raise RuntimeError("%s NameNode not ready: %r\n%s" % (self.kind, r, self.log("nn")))

    @property
    def web(self):
        return "http://127.0.0.1:%d/webhdfs/v1" % self.http

    @property
    def gateway(self):
        return "http://127.0.0.1:%d/webhdfs/v1" % self.hfs

    def start(self):
        c = self.root
        with open(c / "logs/format.log", "w") as f:
            subprocess.run(
                self.java("org.apache.hadoop.hdfs.server.namenode.NameNode", "-format", "-force",
                          "-nonInteractive", "-clusterId", "CID-ecweb"),
                env=self.env, stdout=f, stderr=subprocess.STDOUT, check=True, timeout=60,
            )
        v = (c / "nn/current/VERSION").read_text()
        (c / "jn/current/VERSION").write_text(v.replace("storageType=NAME_NODE", "storageType=JOURNAL_NODE"))
        self.start_nn()
        if self.kind == "java":
            self.start_proc("dn", self.java("org.apache.hadoop.hdfs.server.datanode.DataNode"))
        self.activate()
        if self.kind == "rust":
            self.start_proc("dn", [
                self.dn_bin, "--allow-xml", "--no-drop-in",
                "--core-site", str(c / "conf/core-site.xml"),
                "--hdfs-site", str(c / "conf/hdfs-site.xml"),
            ], dict(self.env, HDFS_RS_NEW_DATANODE="1"))
        self.start_httpfs()

    def start_httpfs(self):
        c = self.root
        if self.kind == "java":
            env = dict(self.env, HTTPFS_HTTP_PORT=str(self.hfs), HTTPFS_HTTP_HOSTNAME="127.0.0.1")
            self.start_proc("httpfs", self.java(
                "-Dhttpfs.home.dir=" + str(H / "hdfs"),
                "-Dhttpfs.config.dir=" + str(c / "conf"),
                "-Dhttpfs.log.dir=" + str(c / "logs"),
                "-Dhttpfs.temp.dir=" + str(c / "httpfs-temp"),
                "org.apache.hadoop.fs.http.server.HttpFSServerWebServer"), env)
        else:
            self.start_proc("httpfs", [
                self.httpfs_bin, "--config-dir", str(c / "conf"), "--host", "127.0.0.1",
                "--port", str(self.hfs),
            ])
        self.wait("httpfs", self.hfs)
        time.sleep(1)

def scenario(c, kind):
    base = c.web if kind == "webhdfs" else c.gateway
    root = "/diff-" + kind
    out = {}

    def call(label, method, path, op, user=None, **params):
        p = root + path if path is not None else "/"
        u = c.user if user is None else user
        r = request(base, method, p, op, u, params)
        msg = r.get("body")
        if isinstance(msg, dict) and "RemoteException" in msg:
            m = msg["RemoteException"].get("message")
            if isinstance(m, str):
                msg["RemoteException"]["message"] = m.replace('":' + c.user + ":", '":<admin>:')
        out[kind + ": " + label] = r
        return r

    def setup(method, path, op, **params):
        r = request(c.web, method, root + path if path is not None else "/", op, c.user, params)
        if r["status"] >= 300:
            raise RuntimeError("setup %s %s failed on %s: %r" % (op, path, c.kind, r))
        return r

    setup("PUT", "", "MKDIRS", permission="755")
    setup("PUT", "/plain", "MKDIRS", permission="755")
    setup("PUT", "/d", "MKDIRS", permission="755")
    setup("PUT", "/private", "MKDIRS", permission="700")
    setup("PUT", "/alice", "MKDIRS", permission="777")
    # A symlink is a non-directory inode and needs no DataNode.
    for p in ["/link", "/d/link"]:
        r = subprocess.run(
            c.java("org.apache.hadoop.fs.FsShell", "-touchz", "hdfs://127.0.0.1:%d%s" % (c.rpc, root + p)),
            env=c.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=60,
        )
        if r.returncode:
            raise RuntimeError("file setup failed on %s: %s" % (c.kind, r.stdout.decode(errors="replace")))
    call("initial policies", "GET", None, "GETECPOLICIES")
    call("codecs", "GET", None, "GETECCODECS")
    call("non-admin reads policies", "GET", None, "GETECPOLICIES", user="alice")
    call("non-admin reads codecs", "GET", None, "GETECCODECS", user="alice")
    call("policy of replicated directory", "GET", "/plain", "GETECPOLICY")
    call("get missing path", "GET", "/missing", "GETECPOLICY")
    call("get private path as non-admin", "GET", "/private", "GETECPOLICY", user="alice")
    call("set disabled policy", "PUT", "/d", "SETECPOLICY", ecpolicy="RS-3-2-1024k")
    call("enable as non-admin", "PUT", None, "ENABLEECPOLICY", user="alice", ecpolicy="RS-3-2-1024k")
    call("enable unknown as non-admin", "PUT", None, "ENABLEECPOLICY", user="alice", ecpolicy="bogus")
    call("enable", "PUT", None, "ENABLEECPOLICY", ecpolicy="RS-3-2-1024k")
    call("enable already enabled", "PUT", None, "ENABLEECPOLICY", ecpolicy="RS-3-2-1024k")
    call("enable unknown", "PUT", None, "ENABLEECPOLICY", ecpolicy="bogus")
    if kind == "httpfs":
        # Java HttpFS has no ENABLEECPOLICY; enable through the NameNode so the
        # remaining HttpFS cases exercise an enabled policy.
        setup("PUT", None, "ENABLEECPOLICY", ecpolicy="RS-3-2-1024k")
    call("policies after enable", "GET", None, "GETECPOLICIES")
    call("set", "PUT", "/d", "SETECPOLICY", ecpolicy="RS-3-2-1024k")
    call("get", "GET", "/d", "GETECPOLICY")
    setup("PUT", "/d/child", "MKDIRS", permission="755")
    call("get inherited", "GET", "/d/child", "GETECPOLICY")
    for label, raw_path, u in [
        ("raw get", "/d", c.user),
        ("raw get private as non-admin", "/private", "alice"),
        ("raw get public as non-admin", "/d", "alice"),
        ("raw get private erasure-coded path", "/d/child/private", "alice"),
    ]:
        if raw_path == "/d/child/private":
            setup("PUT", "/d/child/private", "MKDIRS", permission="700")
        r = request(base, "GET", "/.reserved/raw" + root + raw_path, "GETECPOLICY", u)
        msg = r.get("body")
        if isinstance(msg, dict) and "RemoteException" in msg:
            m = msg["RemoteException"].get("message")
            if isinstance(m, str):
                msg["RemoteException"]["message"] = m.replace('":' + c.user + ":", '":<admin>:')
        out[kind + ": " + label] = r
    # Rust-only hardening: reject non-canonical WebHDFS prefixes that would
    # otherwise check a different path from the one the handler reads.
    if c.kind == "rust" and kind == "webhdfs":
        odd = request(base[:-len("/webhdfs/v1")], "GET", "/webhdfs/v1.reserved/raw" + root + "/private", "GETECPOLICY", "alice")
        assert odd["status"] == 403, odd
    call("replace policy", "PUT", "/d", "SETECPOLICY", ecpolicy="RS-6-3-1024k")
    call("get replaced", "GET", "/d", "GETECPOLICY")
    call("set missing parameter", "PUT", "/d", "SETECPOLICY")
    call("get after missing parameter", "GET", "/d", "GETECPOLICY")
    call("set empty parameter", "PUT", "/plain", "SETECPOLICY", ecpolicy="")
    call("get after empty parameter", "GET", "/plain", "GETECPOLICY")
    call("set unknown", "PUT", "/d", "SETECPOLICY", ecpolicy="bogus")
    call("set unknown on missing path", "PUT", "/missing", "SETECPOLICY", ecpolicy="bogus")
    call("set unknown as non-admin", "PUT", "/d", "SETECPOLICY", user="alice", ecpolicy="bogus")
    call("set missing path", "PUT", "/missing", "SETECPOLICY", ecpolicy="RS-3-2-1024k")
    call("set link", "PUT", "/link", "SETECPOLICY", ecpolicy="RS-3-2-1024k")
    call("set as non-admin", "PUT", "/d", "SETECPOLICY", user="alice", ecpolicy="RS-3-2-1024k")
    call("set writable directory as non-admin", "PUT", "/alice", "SETECPOLICY", user="alice", ecpolicy="RS-3-2-1024k")
    call("disable as non-admin", "PUT", None, "DISABLEECPOLICY", user="alice", ecpolicy="RS-3-2-1024k")
    call("disable", "PUT", None, "DISABLEECPOLICY", ecpolicy="RS-3-2-1024k")
    call("disable already disabled", "PUT", None, "DISABLEECPOLICY", ecpolicy="RS-3-2-1024k")
    call("disable unknown", "PUT", None, "DISABLEECPOLICY", ecpolicy="bogus")
    if kind == "httpfs":
        setup("PUT", None, "DISABLEECPOLICY", ecpolicy="RS-3-2-1024k")
    for op in ["ENABLEECPOLICY", "DISABLEECPOLICY"]:
        call(op + " missing parameter", "PUT", None, op)
        call(op + " empty parameter", "PUT", None, op, ecpolicy="")
        call(op + " with GET", "GET", None, op, ecpolicy="RS-3-2-1024k")
    call("get policy disabled after setting", "GET", "/alice", "GETECPOLICY")
    call("policies after disable", "GET", None, "GETECPOLICIES")
    call("unset with PUT", "PUT", "/d", "UNSETECPOLICY")
    call("unset as non-admin", "POST", "/d", "UNSETECPOLICY", user="alice")
    call("unset missing path", "POST", "/missing", "UNSETECPOLICY")
    call("unset link", "POST", "/link", "UNSETECPOLICY")
    call("unset inherited only", "POST", "/d/child", "UNSETECPOLICY")
    call("unset", "POST", "/d", "UNSETECPOLICY")
    call("get after unset", "GET", "/d/child", "GETECPOLICY")
    call("unset again", "POST", "/d", "UNSETECPOLICY")
    # Leave state behind for the restart check.
    setup("PUT", None, "ENABLEECPOLICY", ecpolicy="XOR-2-1-1024k")
    call("set before restart", "PUT", "/d", "SETECPOLICY", ecpolicy="XOR-2-1-1024k")
    setup("PUT", None, "DISABLEECPOLICY", ecpolicy="XOR-2-1-1024k")
    return out

def dn_overwrite_guard(c):
    """Rust DataNode WebHDFS must refuse EC creates before deleting existing data."""
    def ok(method, path, op, **params):
        r = request(c.web, method, path, op, c.user, params)
        assert r["status"] < 300, (op, path, r)
        return r

    ok("PUT", "/drop", "MKDIRS", permission="777")
    r = subprocess.run(
        c.java("org.apache.hadoop.fs.FsShell", "-touchz", "hdfs://127.0.0.1:%d/drop/f" % c.rpc),
        env=c.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=60,
    )
    assert r.returncode == 0, r.stdout
    before = ok("GET", "/drop/f", "GETFILESTATUS")["body"]["FileStatus"]["fileId"]
    ok("PUT", "/drop", "SETECPOLICY", ecpolicy="RS-6-3-1024k")
    ok("PUT", "/drop", "SETPERMISSION", permission="733")
    dn = "http://127.0.0.1:%d/webhdfs/v1" % c.dnhttp
    for path in ["/drop/f", "/drop/new"]:
        r = request(dn, "PUT", path, "CREATE", "alice", {"overwrite": "true"})
        assert r["status"] >= 400, (path, r)
        assert "UnsupportedOperationException" in json.dumps(r), (path, r)
    after = ok("GET", "/drop/f", "GETFILESTATUS")["body"]["FileStatus"]["fileId"]
    assert before == after, (before, after)
    for path in ["/drop/new", "/drop/missing"]:
        r = request(c.web, "GET", path, "GETFILESTATUS", c.user)
        assert r["status"] == 404, (path, r)
    r = request(dn, "PUT", "/replicated-after", "CREATE", c.user)
    assert r["status"] == 201, r
    st = ok("GET", "/replicated-after", "GETFILESTATUS")["body"]["FileStatus"]
    assert st["type"] == "FILE", st
    print("Rust DataNode WebHDFS overwrite guard: existing file preserved")


def persisted(c):
    out = {}
    for kind in ["webhdfs", "httpfs"]:
        base = c.web if kind == "webhdfs" else c.gateway
        out[kind + ": after restart get"] = request(base, "GET", "/diff-" + kind + "/d/child", "GETECPOLICY", c.user)
        out[kind + ": after restart policies"] = request(base, "GET", "/", "GETECPOLICIES", c.user)
    return out

def main():
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(tempfile.mkdtemp(prefix="diff-ecweb-"))
    root.mkdir(parents=True, exist_ok=True)
    target = Path(os.environ.get("CARGO_TARGET_DIR", str(REPO / "target")))
    nn = os.environ.get("NN_BIN", str(target / "debug/hdfs-namenode"))
    hf = os.environ.get("HTTPFS_BIN", str(target / "debug/hdfs-httpfs"))
    dn = os.environ.get("DN_BIN", str(target / "debug/hdfs-datanode"))
    if os.environ.get("SKIP_BUILD") != "1":
        subprocess.run(
            ["cargo", "build", "-p", "hdfs-namenode", "--bin", "hdfs-namenode",
             "-p", "hdfs-httpfs", "--bin", "hdfs-httpfs", "-p", "hdfs-datanode", "--bin", "hdfs-datanode"],
            cwd=REPO, check=True,
        )
    results = {}
    for kind in ["java", "rust"]:
        work = root / kind
        if work.exists():
            shutil.rmtree(work)
        c = Cluster(kind, root, nn, hf)
        c.dn_bin = dn
        try:
            c.start()
            res = {}
            # Restore a consistent policy state between the two endpoint runs.
            for ep in ["webhdfs", "httpfs"]:
                res.update(scenario(c, ep))
                for op, name in [
                    ("DISABLEECPOLICY", "RS-3-2-1024k"),
                    ("ENABLEECPOLICY", "RS-6-3-1024k"),
                ]:
                    request(c.web, "PUT", "/", op, c.user, {"ecpolicy": name})
            c.stop("httpfs")
            c.stop("nn")
            c.start_nn()
            c.activate()
            c.start_httpfs()
            res.update(persisted(c))
            if kind == "rust":
                dn_overwrite_guard(c)
            results[kind] = res
            (root / (kind + ".json")).write_text(json.dumps(res, indent=2, sort_keys=True))
        except Exception:
            print("%s run failed; logs in %s" % (kind, c.root / "logs"), file=sys.stderr)
            raise
        finally:
            c.close()

    j, r = results["java"], results["rust"]
    diffs = 0
    for key in sorted(set(j) | set(r)):
        a, b = j.get(key), r.get(key)
        if a != b:
            diffs += 1
            print("DIFF " + key)
            print("  java: " + json.dumps(a, sort_keys=True))
            print("  rust: " + json.dumps(b, sort_keys=True))
    print("EC WebHDFS/HttpFS differential: %d cases, %d differences" % (len(set(j) | set(r)), diffs))
    return 1 if diffs else 0

if __name__ == "__main__":
    sys.exit(main())
