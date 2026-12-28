package org.apache.hadoop.hdfs.server.namenode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.TreeMap;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction;

/**
 * Twenty seeded edits on one active NameNode. A second NameNode stays in
 * standby and tails the same JournalNode. After each step the process writes
 * the standby txid and file count and waits for an ack, so a Rust standby
 * on the same journal can be compared. Does not dial the live cluster.
 */
public final class StandbyTail {
    private final NameNode active;
    private final NameNode standby;
    private final Path expect;
    private final Path ack;
    private final TreeMap<String, Integer> coverage = new TreeMap<>();
    private int step;

    private StandbyTail(NameNode active, NameNode standby, Path expect, Path ack) {
        this.active = active;
        this.standby = standby;
        this.expect = expect;
        this.ack = ack;
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        Path expect = Path.of(args[1]);
        Path ack = Path.of(args[2]);
        Path ready = Path.of(args[3]);
        Path rustUp = Path.of(args[4]);
        Files.createDirectories(root);
        Path edits = root.resolve("edits");
        Files.createDirectories(edits);
        int jnRpc = 18689;
        int jnHttp = 18684;
        Path confDir = root.resolve("jn-conf");
        Files.createDirectories(confDir);
        Files.writeString(confDir.resolve("core-site.xml"),
            "<?xml version='1.0'?><configuration><property><name>hadoop.security.authentication</name><value>simple</value></property></configuration>");
        Files.writeString(confDir.resolve("hdfs-site.xml"),
            "<?xml version='1.0'?><configuration>"
                + "<property><name>dfs.journalnode.edits.dir</name><value>" + edits.toAbsolutePath() + "</value></property>"
                + "<property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:" + jnRpc + "</value></property>"
                + "<property><name>dfs.journalnode.http-address</name><value>127.0.0.1:" + jnHttp + "</value></property>"
                + "<property><name>dfs.ha.tail-edits.in-progress</name><value>true</value></property>"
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
        NameNode nn1 = null;
        NameNode nn2 = null;
        try {
            Path name1 = root.resolve("name1");
            Path name2 = root.resolve("name2");
            Path name3 = root.resolve("name3");
            Files.createDirectories(name1);
            HdfsConfiguration first = conf(name1, jnRpc, "nn1");
            NameNode.format(first);
            copyTree(name1, name2);
            copyTree(name1, name3);
            nn1 = new NameNode(first);
            nn2 = new NameNode(conf(name2, jnRpc, "nn2"));
            nn1.getRpcServer().transitionToActive(
                new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER));
            nn1.getNamesystem().setSafeMode(SafeModeAction.SAFEMODE_LEAVE);
            Files.writeString(ready, "ready\n");
            long deadline = System.currentTimeMillis() + 60000;
            while (!Files.exists(rustUp)) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("rust standby did not start");
                }
                Thread.sleep(100);
            }
            StandbyTail walk = new StandbyTail(nn1, nn2, expect, ack);
            for (int seed = 1; seed <= 20; seed++) {
                walk.play(seed);
            }
            for (var entry : walk.coverage.entrySet()) {
                System.out.println("standby coverage " + entry.getKey() + "=" + entry.getValue());
            }
            System.out.println("standby steps=" + walk.step);
        } finally {
            if (nn2 != null) {
                nn2.stop();
            }
            if (nn1 != null) {
                nn1.stop();
            }
            jn.destroy();
            jn.waitFor();
        }
    }

    private void play(int seed) throws Exception {
        String path = "/st/s" + seed;
        active.getNamesystem().mkdirs(path, perm(), true);
        catchUp("in-progress");
        active.getNamesystem().rollEditLog();
        catchUp("roll");
        catchUp("tail");
        active.getNamesystem().delete(path, true, false);
        active.getNamesystem().rollEditLog();
        catchUp("delete");
        catchUp("tail");
        waitCheckpoint();
        catchUp("checkpoint");
        String extra = "/st/s" + seed + "/r";
        active.getNamesystem().mkdirs(path, perm(), true);
        active.getNamesystem().mkdirs(extra, perm(), true);
        active.getNamesystem().rollEditLog();
        catchUp("mkdir");
    }

    private void catchUp(String kind) throws Exception {
        long wantFiles = active.getNamesystem().getFilesTotal();
        Thread.sleep(1500);
        long deadline = System.currentTimeMillis() + 20000;
        long last = -1;
        long lastCheckpoint = -1;
        int stable = 0;
        while (System.currentTimeMillis() < deadline) {
            long files = standby.getNamesystem().getFilesTotal();
            long txid = standby.getNamesystem().getFSImage().getLastAppliedTxId();
            long checkpoint = standby.getNamesystem().getFSImage().getStorage()
                .getMostRecentCheckpointTxId();
            if (files == wantFiles && txid == last
                    && checkpoint == txid && checkpoint == lastCheckpoint) {
                stable++;
                if (stable >= 3) {
                    publish(kind, txid, files, checkpoint);
                    return;
                }
            } else {
                stable = 0;
                last = txid;
                lastCheckpoint = checkpoint;
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException(kind + " standby files "
            + standby.getNamesystem().getFilesTotal() + " want " + wantFiles
            + " txid=" + standby.getNamesystem().getFSImage().getLastAppliedTxId()
            + " checkpoint=" + standby.getNamesystem().getFSImage().getStorage()
                .getMostRecentCheckpointTxId());
    }

    private void waitCheckpoint() throws Exception {
        long deadline = System.currentTimeMillis() + 20000;
        while (System.currentTimeMillis() < deadline) {
            long applied = standby.getNamesystem().getFSImage().getLastAppliedTxId();
            long checkpoint = standby.getNamesystem().getFSImage().getStorage()
                .getMostRecentCheckpointTxId();
            if (applied > 0 && checkpoint == applied) {
                return;
            }
            Thread.sleep(200);
        }
        throw new IllegalStateException("standby did not checkpoint applied txid "
            + standby.getNamesystem().getFSImage().getLastAppliedTxId());
    }

    private void publish(String kind, long txid, long files, long checkpoint) throws Exception {
        String body = "txid=" + txid + " files=" + files + " checkpoint=" + checkpoint
            + " kind=" + kind + "\n";
        Path tmp = expect.resolveSibling(expect.getFileName() + ".tmp");
        Files.writeString(tmp, body);
        Files.move(tmp, expect, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
            java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        long deadline = System.currentTimeMillis() + 30000;
        while (!Files.exists(ack)) {
            if (System.currentTimeMillis() > deadline) {
                throw new IllegalStateException("rust standby did not match " + body.trim());
            }
            Thread.sleep(100);
        }
        Files.delete(ack);
        Files.deleteIfExists(expect);
        step++;
        coverage.merge(kind, 1, Integer::sum);
        System.out.println("EVENT " + step + " " + kind + " txid=" + txid + " files=" + files
            + " checkpoint=" + checkpoint);
    }

    private static HdfsConfiguration conf(Path name, int jnRpc, String id) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        String dir = name.toAbsolutePath().toString();
        conf.set(DFSConfigKeys.DFS_NAMESERVICES, "stns");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".stns", "nn1,nn2");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODE_ID_KEY, id);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".stns.nn1", "127.0.0.1:18940");
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".stns.nn2", "127.0.0.1:18950");
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".stns.nn1", "127.0.0.1:19940");
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".stns.nn2", "127.0.0.1:19941");
        conf.set(DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY,
            "qjournal://127.0.0.1:" + jnRpc + "/stns");
        conf.set("dfs.namenode.edits.journal-plugin.qjournal",
            "org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager");
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY + ".stns.nn1", dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY + ".stns.nn2", dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_EDITS_DIR_KEY, dir);
        conf.set("hadoop.tmp.dir", dir);
        conf.set("hadoop.security.authentication", "simple");
        conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, false);
        conf.set("dfs.namenode.safemode.threshold-pct", "0");
        conf.setInt("dfs.namenode.safemode.extension", 0);
        conf.setInt("dfs.namenode.safemode.min.datanodes", 0);
        conf.setInt("dfs.ha.tail-edits.period", 1);
        conf.setInt("dfs.ha.log-roll.period", -1);
        conf.setFloat(DFSConfigKeys.DFS_NAMENODE_EDIT_LOG_AUTOROLL_MULTIPLIER_THRESHOLD, 1000000.0f);
        conf.setInt(DFSConfigKeys.DFS_NAMENODE_EDIT_LOG_AUTOROLL_CHECK_INTERVAL_MS, 3600000);
        conf.setBoolean("dfs.ha.tail-edits.in-progress", true);
        conf.setInt("dfs.namenode.checkpoint.period", 1);
        conf.setInt("dfs.namenode.checkpoint.txns", 1);
        conf.setInt("dfs.namenode.checkpoint.check.period", 1);
        return conf;
    }

    private static void copyTree(Path from, Path to) throws Exception {
        try (var paths = Files.walk(from)) {
            for (Path src : paths.toList()) {
                Path dest = to.resolve(from.relativize(src));
                if (Files.isDirectory(src)) {
                    Files.createDirectories(dest);
                } else if (!Files.exists(dest)) {
                    Files.copy(src, dest);
                }
            }
        }
    }

    private static org.apache.hadoop.fs.permission.PermissionStatus perm() {
        return new org.apache.hadoop.fs.permission.PermissionStatus(
            "hdfs", "supergroup", new org.apache.hadoop.fs.permission.FsPermission((short) 0755));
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
        throw new IllegalStateException("port " + port + " did not open");
    }
}
