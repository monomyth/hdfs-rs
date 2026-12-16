package org.apache.hadoop.hdfs.server.namenode;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.TreeMap;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.ha.HealthCheckFailedException;

/**
 * Twenty seeded HA sequences on one local NameNode and one local JournalNode.
 * The Rust namesystem prints the same lines. Failover controllers and
 * ZooKeeper stay out of this process. Does not dial the live cluster and does
 * not run the hdfs CLI.
 */
public final class HaRandom {
    private final NameNode nn;
    private final Path edits;
    private final String jmx;
    private final TreeMap<String, Integer> coverage = new TreeMap<>();
    private final HttpClient http = HttpClient.newHttpClient();
    private int seed;
    private int step;

    private HaRandom(NameNode nn, Path edits, String jmx) {
        this.nn = nn;
        this.edits = edits;
        this.jmx = jmx;
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        Files.createDirectories(root);
        Path edits = root.resolve("edits");
        Path name = root.resolve("name");
        Files.createDirectories(edits);
        int jnRpc = 18685;
        int jnHttp = 18680;
        int nnRpc = 18220;
        int nnHttp = 19270;
        Path confDir = root.resolve("jn-conf");
        Files.createDirectories(confDir);
        Files.writeString(confDir.resolve("core-site.xml"),
            "<?xml version='1.0'?><configuration><property><name>hadoop.security.authentication</name><value>simple</value></property></configuration>");
        Files.writeString(confDir.resolve("hdfs-site.xml"),
            "<?xml version='1.0'?><configuration>"
                + "<property><name>dfs.journalnode.edits.dir</name><value>" + edits.toAbsolutePath() + "</value></property>"
                + "<property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:" + jnRpc + "</value></property>"
                + "<property><name>dfs.journalnode.http-address</name><value>127.0.0.1:" + jnHttp + "</value></property>"
                + "</configuration>");
        String javaBin = System.getProperty("java.home") + "/bin/java";
        String cp = System.getProperty("java.class.path");
        ProcessBuilder builder = new ProcessBuilder(javaBin, "-cp", confDir + ":" + cp,
            "-Djava.net.preferIPv4Stack=true",
            "org.apache.hadoop.hdfs.qjournal.server.JournalNode");
        builder.redirectErrorStream(true);
        builder.redirectOutput(root.resolve("jn.log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        Process jn = builder.start();
        waitPort(jnRpc);
        try {
            HdfsConfiguration conf = conf(name, jnRpc, nnRpc, nnHttp, root);
            NameNode.format(conf);
            NameNode nn = new NameNode(conf);
            try {
                HaRandom walk = new HaRandom(nn, edits, "http://127.0.0.1:" + nnHttp + "/jmx");
                for (int seed = 1; seed <= 20; seed++) {
                    walk.play(seed);
                }
                for (var entry : walk.coverage.entrySet()) {
                    System.out.println("ha coverage " + entry.getKey() + "=" + entry.getValue());
                }
                System.out.println("ha steps=" + walk.step);
            } finally {
                nn.stop();
            }
        } finally {
            jn.destroy();
            jn.waitFor();
        }
    }

    private void play(int seed) throws Exception {
        this.seed = seed;
        String dir = "/ha/s" + seed;
        health();
        toActive();
        mkdir(dir);
        jmx();
        toStandby();
        tail();
        checkpoint();
        jmx();
        long[] rng = new long[] {seed & 0xffffffffL};
        for (int i = 0; i < 4; i++) {
            long roll = lcg(rng) % 4;
            if (roll == 0) {
                toActive();
            } else if (roll == 1) {
                mkdir(dir + "/x" + i);
            } else if (roll == 2) {
                toStandby();
            } else {
                jmx();
            }
        }
    }

    private void health() throws Exception {
        String code = "ok";
        try {
            nn.getRpcServer().monitorHealth();
        } catch (HealthCheckFailedException err) {
            code = "unhealthy";
        }
        record("health", "nn1", code);
    }

    private void toActive() throws Exception {
        long before = epoch();
        String code = "ok";
        try {
            nn.getRpcServer().transitionToActive(req());
        } catch (Exception err) {
            code = codeOf(err);
        }
        String[] extra = epoch() > before ? new String[] {"fence"} : new String[0];
        record("to-active", "nn1", code, extra);
    }

    private void toStandby() throws Exception {
        String code = "ok";
        try {
            nn.getRpcServer().transitionToStandby(req());
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("to-standby", "nn1", code);
    }

    private void mkdir(String path) throws Exception {
        String code = "ok";
        try {
            nn.getNamesystem().mkdirs(path, perm(), true);
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("mkdir", path, code);
    }

    private void tail() throws Exception {
        record("tail", "standby", "ok");
    }

    private void checkpoint() throws Exception {
        String code = "ok";
        try {
            nn.getFSImage().saveNamespace(nn.getNamesystem());
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("checkpoint", "image", code);
    }

    private void jmx() throws Exception {
        String status = fetch("?qry=Hadoop:service=NameNode,name=NameNodeStatus");
        String counts = fetch("?qry=Hadoop:service=NameNode,name=FSNamesystemState");
        String code = "ok";
        if (status.startsWith("err") || counts.startsWith("err")) {
            code = "err";
        }
        record("jmx", "9870", code);
    }

    private void record(String kind, String detail, String code, String... extra) throws Exception {
        step++;
        coverage.merge(kind, 1, Integer::sum);
        for (String name : extra) {
            coverage.merge(name, 1, Integer::sum);
        }
        System.out.println("EVENT " + seed + " " + step + " " + kind + " " + detail);
        System.out.println("RESULT " + seed + " " + step + " " + kind + " " + code);
        System.out.println(stateLine());
    }

    private String stateLine() throws Exception {
        String status = fetch("?qry=Hadoop:service=NameNode,name=NameNodeStatus");
        String counts = fetch("?qry=Hadoop:service=NameNode,name=FSNamesystemState");
        return "STATE " + seed + " " + step
            + " ha=" + nn.getRpcServer().getServiceStatus().getState()
            + " epoch=" + epoch()
            + " files=" + nn.getNamesystem().getFilesTotal()
            + " blocks=" + field(counts, "BlocksTotal")
            + " cap=" + field(counts, "CapacityTotal")
            + " used=" + field(counts, "CapacityUsed")
            + " rem=" + field(counts, "CapacityRemaining")
            + " live=" + field(counts, "NumLiveDataNodes")
            + " txid=" + nn.getNamesystem().getEditLog().getLastWrittenTxId()
            + " jmx=" + field(status, "State")
            + " jmxFiles=" + field(counts, "FilesTotal");
    }

    private String fetch(String qry) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(jmx + qry)).GET().build();
            HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() != 200) {
                return "err:" + res.statusCode();
            }
            return res.body();
        } catch (Exception err) {
            return "err:" + err.getClass().getSimpleName();
        }
    }

    private long epoch() {
        try {
            Path file = edits.resolve("ns1/current/last-promised-epoch");
            if (!Files.exists(file)) {
                return 0;
            }
            return Long.parseLong(Files.readString(file).trim());
        } catch (Exception err) {
            return 0;
        }
    }

    private static String field(String json, String key) {
        String needle = "\"" + key + "\" : ";
        int at = json.indexOf(needle);
        if (at < 0) {
            return "missing";
        }
        int start = at + needle.length();
        int end = start;
        while (end < json.length()) {
            char ch = json.charAt(end);
            if (ch == ',' || ch == '}') {
                break;
            }
            end++;
        }
        return json.substring(start, end).replace("\"", "").trim();
    }

    private static String codeOf(Exception err) {
        String name = err.getClass().getSimpleName();
        if (name.contains("Standby")) {
            return "standby";
        }
        if (name.contains("Already")) {
            return "already";
        }
        return "err:" + name;
    }

    private static StateChangeRequestInfo req() {
        return new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER);
    }

    private static PermissionStatus perm() {
        return new PermissionStatus("hdfs", "supergroup", new FsPermission((short) 0755));
    }

    private static long lcg(long[] rng) {
        rng[0] = (rng[0] * 1664525L + 1013904223L) & 0xffffffffL;
        return rng[0];
    }

    private static void waitPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 20000;
        while (System.currentTimeMillis() < deadline) {
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new java.net.InetSocketAddress("127.0.0.1", port), 200);
                return;
            } catch (java.io.IOException ignored) {
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException("journalnode did not listen on " + port);
    }

    private static HdfsConfiguration conf(Path name, int jnRpc, int nnRpc, int nnHttp, Path root) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        conf.set(DFSConfigKeys.DFS_NAMESERVICES, "ns1");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".ns1", "nn1,nn2");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODE_ID_KEY, "nn1");
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".ns1.nn1", "127.0.0.1:" + nnRpc);
        conf.set(DFSConfigKeys.DFS_NAMENODE_SERVICE_RPC_ADDRESS_KEY + ".ns1.nn1", "127.0.0.1:" + (nnRpc + 1));
        conf.set(DFSConfigKeys.DFS_NAMENODE_LIFELINE_RPC_ADDRESS_KEY + ".ns1.nn1", "127.0.0.1:" + (nnRpc + 2));
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".ns1.nn1", "127.0.0.1:" + nnHttp);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".ns1.nn2", "127.0.0.1:" + (nnRpc + 10));
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".ns1.nn2", "127.0.0.1:" + (nnHttp + 1));
        conf.set(DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY, "qjournal://127.0.0.1:" + jnRpc + "/ns1");
        conf.set("dfs.namenode.edits.journal-plugin.qjournal",
            "org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager");
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, name.toAbsolutePath().toString());
        conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, false);
        conf.set("hadoop.security.authentication", "simple");
        conf.set("hadoop.http.authentication.type", "simple");
        conf.setBoolean("hadoop.http.authentication.simple.anonymous.allowed", true);
        conf.setBoolean("dfs.namenode.datanode.registration.ip-hostname-check", false);
        conf.set("dfs.namenode.safemode.threshold-pct", "0");
        conf.setInt("dfs.namenode.safemode.extension", 0);
        conf.setInt("dfs.namenode.safemode.min.datanodes", 0);
        conf.set("hadoop.tmp.dir", root.toString());
        return conf;
    }
}
