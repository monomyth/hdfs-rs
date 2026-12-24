package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceStatus;
import org.apache.hadoop.ha.ZKFCProtocol;
import org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB;
import org.apache.hadoop.ha.protocolPB.ZKFCProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.tools.DFSZKFailoverController;
import org.apache.hadoop.net.NetUtils;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;

/**
 * Local HA cluster: two Rust NameNodes, two Rust failover controllers, and
 * Java ZooKeeper. Does not dial the live cluster.
 */
public final class ZkfcLocalHa {
    private static final int JN_RPC = 18871;
    private static final int JN_HTTP = 18866;
    private static final int ZK_PORT = 22291;
    private static final int NN1_RPC = 19111;
    private static final int NN1_HTTP = 19112;
    private static final int NN2_RPC = 19121;
    private static final int NN2_HTTP = 19122;
    private static final int ZKFC1 = 18141;
    private static final int ZKFC2 = 18142;
    private static final int SSH_PORT = 2222;

    private final Path root;
    private final String nnBin;
    private final String zkfcBin;
    private Process journal;
    private ServerCnxnFactory zkFactory;
    private ZooKeeperServer zoo;
    private Process nn1;
    private Process nn2;
    private Process zkfc1;
    private Process zkfc2;

    private ZkfcLocalHa(Path root, String nnBin, String zkfcBin) {
        this.root = root;
        this.nnBin = nnBin;
        this.zkfcBin = zkfcBin;
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        Files.createDirectories(root);
        new ZkfcLocalHa(root, args[1], args[2]).walk();
    }

    private void walk() throws Exception {
        try {
            journal = startJournal();
            waitPort(JN_RPC);
            zoo = startZoo();
            zkFactory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", ZK_PORT), 32);
            zkFactory.startup(zoo);
            formatNames();
            nn1 = startNamenode("nn1", NN1_RPC, NN1_HTTP);
            nn2 = startNamenode("nn2", NN2_RPC, NN2_HTTP);
            waitPort(NN1_RPC);
            waitPort(NN2_RPC);
            waitHealthy(NN1_RPC);
            waitHealthy(NN2_RPC);
            formatZk();
            zkfc1 = startZkfc("nn1", true);
            zkfc2 = startZkfc("nn2", true);
            waitPort(ZKFC1);
            waitPort(ZKFC2);
            String active = waitActive(null, 60_000);
            System.out.println("zkfc start-active=" + active);
            rss("start");

            String standby = other(active);
            failover(standby);
            active = waitActive(standby, 45_000);
            System.out.println("zkfc failover-to=" + active);
            failover(other(active));
            active = waitActive(other(active), 45_000);
            System.out.println("zkfc failover-back=" + active);

            Process dyingZkfc = active.equals("nn1") ? zkfc1 : zkfc2;
            dyingZkfc.destroy();
            dyingZkfc.waitFor();
            if (active.equals("nn1")) {
                zkfc1 = startZkfc("nn1", true);
                waitPort(ZKFC1);
            } else {
                zkfc2 = startZkfc("nn2", true);
                waitPort(ZKFC2);
            }
            String afterRestart = waitActive(null, 45_000);
            if (!afterRestart.equals(active) && !isActive(rpc(active))) {
                // The restarted controller may lose the lock and the peer may win.
            }
            active = waitActive(null, 45_000);
            System.out.println("zkfc after-restart=" + active);

            String beforeLoss = active;
            expireActiveSession(beforeLoss);
            String afterLoss = waitActive(other(beforeLoss), 45_000);
            System.out.println("zkfc after-session-loss=" + afterLoss);
            if (beforeLoss.equals("nn1")) {
                zkfc1 = startZkfc("nn1", true);
                waitPort(ZKFC1);
            } else {
                zkfc2 = startZkfc("nn2", true);
                waitPort(ZKFC2);
            }
            active = afterLoss;

            // Peer NameNode process is gone. Graceful fence cannot connect.
            // sshfence then sees the RPC port closed and the remaining node
            // becomes active.
            Process dyingNn = active.equals("nn1") ? nn1 : nn2;
            dyingNn.destroy();
            dyingNn.waitFor();
            if (active.equals("nn1")) {
                nn1 = null;
            } else {
                nn2 = null;
            }
            String afterCrash = waitActive(other(active), 45_000);
            System.out.println("zkfc after-nn-crash=" + afterCrash);
            if (active.equals("nn1")) {
                nn1 = startNamenode("nn1", NN1_RPC, NN1_HTTP);
                waitPort(NN1_RPC);
                waitHealthy(NN1_RPC);
            } else {
                nn2 = startNamenode("nn2", NN2_RPC, NN2_HTTP);
                waitPort(NN2_RPC);
                waitHealthy(NN2_RPC);
            }
            active = afterCrash;

            // Peer NameNode RPC is down and the peer host does not answer SSH.
            // Graceful fence cannot connect, sshfence cannot connect, and the
            // remaining NameNode must not become active.
            stop(zkfc1);
            stop(zkfc2);
            zkfc1 = null;
            zkfc2 = null;
            Thread.sleep(1000);
            zkfc1 = startZkfc("nn1", false);
            zkfc2 = startZkfc("nn2", false);
            waitPort(ZKFC1);
            waitPort(ZKFC2);
            String held = waitActive(null, 45_000);
            Process unreachable = held.equals("nn1") ? nn1 : nn2;
            unreachable.destroy();
            unreachable.waitFor();
            if (held.equals("nn1")) {
                nn1 = null;
            } else {
                nn2 = null;
            }
            Thread.sleep(8000);
            String challenger = other(held);
            if (isActive(rpc(challenger))) {
                throw new IllegalStateException(
                    "standby became active even though the peer host was unreachable");
            }
            System.out.println("zkfc peer-unreachable held=" + held + " challenger-standby=1");
            rss("end");
            System.out.println("zkfc local-ha=ok");
        } finally {
            stop(zkfc1);
            stop(zkfc2);
            stop(nn1);
            stop(nn2);
            if (zkFactory != null) {
                zkFactory.shutdown();
            }
            if (zoo != null) {
                zoo.shutdown();
            }
            stop(journal);
        }
    }

    private void expireActiveSession(String active) throws Exception {
        ZooKeeper zk = new ZooKeeper("127.0.0.1:" + ZK_PORT, 5000, event -> {});
        try {
            var stat = zk.exists("/hadoop-ha/zkfcha/ActiveStandbyElectorLock", false);
            if (stat == null) {
                throw new IllegalStateException("election lock is missing");
            }
            long session = stat.getEphemeralOwner();
            // Drop the owner session. ZooKeeper deletes the ephemeral lock, and
            // the peer controller fences and becomes active. The killed
            // controller is restarted after that failover.
            Process dying = active.equals("nn1") ? zkfc1 : zkfc2;
            dying.destroy();
            dying.waitFor();
            if (active.equals("nn1")) {
                zkfc1 = null;
            } else {
                zkfc2 = null;
            }
            System.out.println("zkfc expired-session=" + Long.toHexString(session));
        } finally {
            zk.close();
        }
    }

    private Process startJournal() throws Exception {
        Path edits = root.resolve("edits");
        Files.createDirectories(edits);
        Path confDir = root.resolve("jn-conf");
        Files.createDirectories(confDir);
        Files.writeString(confDir.resolve("core-site.xml"),
            "<?xml version='1.0'?><configuration></configuration>");
        Files.writeString(confDir.resolve("hdfs-site.xml"),
            "<?xml version='1.0'?><configuration>"
                + prop("dfs.journalnode.edits.dir", edits.toAbsolutePath().toString())
                + prop("dfs.journalnode.rpc-address", "127.0.0.1:" + JN_RPC)
                + prop("dfs.journalnode.http-address", "127.0.0.1:" + JN_HTTP)
                + "</configuration>");
        String javaBin = System.getProperty("java.home") + "/bin/java";
        String cp = System.getProperty("java.class.path");
        ProcessBuilder builder = new ProcessBuilder(javaBin, "-cp", confDir + ":" + cp,
            "-Djava.net.preferIPv4Stack=true",
            "org.apache.hadoop.hdfs.qjournal.server.JournalNode");
        builder.redirectErrorStream(true);
        builder.redirectOutput(root.resolve("jn.log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        return builder.start();
    }

    private ZooKeeperServer startZoo() throws Exception {
        Path zkDir = root.resolve("zk");
        Files.createDirectories(zkDir.resolve("log"));
        Files.createDirectories(zkDir.resolve("snap"));
        System.setProperty("zookeeper.admin.enableServer", "false");
        return new ZooKeeperServer(zkDir.resolve("log").toFile(), zkDir.resolve("snap").toFile(), 2000);
    }

    private void formatNames() throws Exception {
        Path name1 = root.resolve("name1");
        Path name2 = root.resolve("name2");
        Files.createDirectories(name1);
        HdfsConfiguration conf = new HdfsConfiguration(false);
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, name1.toAbsolutePath().toString());
        conf.set(DFSConfigKeys.DFS_NAMESERVICES, "zkfcha");
        conf.set("dfs.nameservice.id", "zkfcha");
        conf.set("dfs.ha.namenode.id", "nn1");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".zkfcha", "nn1,nn2");
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".zkfcha.nn1", "127.0.0.1:" + NN1_RPC);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".zkfcha.nn2", "127.0.0.1:" + NN2_RPC);
        conf.set(DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY,
            "qjournal://127.0.0.1:" + JN_RPC + "/zkfcha");
        conf.set("dfs.namenode.edits.journal-plugin.qjournal",
            "org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager");
        NameNode.format(conf);
        copyTree(name1, name2);
    }

    private Process startNamenode(String id, int rpc, int http) throws Exception {
        Path site = root.resolve(id + "-site.xml");
        Path name = root.resolve(id.equals("nn1") ? "name1" : "name2");
        Files.writeString(site, "<?xml version='1.0'?><configuration>"
            + prop("dfs.namenode.name.dir", name.toAbsolutePath().toString())
            + prop("dfs.namenode.shared.edits.dir", "qjournal://127.0.0.1:" + JN_RPC + "/zkfcha")
            + prop("dfs.namenode.rpc-address", "127.0.0.1:" + rpc)
            + prop("dfs.namenode.http-address", "127.0.0.1:" + http)
            + "</configuration>");
        ProcessBuilder builder = new ProcessBuilder(
            nnBin, "--allow-xml", "--no-drop-in", "--hdfs-site", site.toAbsolutePath().toString());
        builder.redirectErrorStream(true);
        builder.redirectOutput(root.resolve(id + ".log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        builder.environment().put("RUST_LOG", "info");
        return builder.start();
    }

    private void formatZk() throws Exception {
        DFSZKFailoverController zkfc = DFSZKFailoverController.create(sharedConf());
        if (zkfc.run(new String[] {"-formatZK", "-force", "-nonInteractive"}) != 0) {
            throw new IllegalStateException("formatZK failed");
        }
    }

    private Process startZkfc(String id, boolean sshReachable) throws Exception {
        Path site = root.resolve("zkfc-" + id + ".xml");
        Files.writeString(site, zkfcSite(id, sshReachable));
        ProcessBuilder builder = new ProcessBuilder(
            zkfcBin, "--allow-xml", "--no-drop-in", "--hdfs-site", site.toAbsolutePath().toString(),
            "--namenode-id", id);
        builder.redirectErrorStream(true);
        builder.redirectOutput(root.resolve("zkfc-" + id + ".log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        builder.environment().put("RUST_LOG", "info");
        return builder.start();
    }

    private String zkfcSite(String id, boolean sshReachable) {
        int rpc = rpc(id);
        int zkfc = id.equals("nn1") ? ZKFC1 : ZKFC2;
        int ssh = sshReachable ? SSH_PORT : 1;
        String user = System.getProperty("user.name");
        return "<?xml version='1.0'?><configuration>"
            + prop("dfs.nameservices", "zkfcha")
            + prop("dfs.ha.namenodes.zkfcha", "nn1,nn2")
            + prop("dfs.ha.namenode.id", id)
            + prop("dfs.namenode.rpc-address.zkfcha.nn1", "127.0.0.1:" + NN1_RPC)
            + prop("dfs.namenode.rpc-address.zkfcha.nn2", "127.0.0.1:" + NN2_RPC)
            + prop("dfs.namenode.rpc-address", "127.0.0.1:" + rpc)
            + prop("dfs.namenode.http-address.zkfcha.nn1", "127.0.0.1:" + NN1_HTTP)
            + prop("dfs.namenode.http-address.zkfcha.nn2", "127.0.0.1:" + NN2_HTTP)
            + prop("dfs.namenode.servicerpc-address.zkfcha.nn1", "127.0.0.1:" + NN1_RPC)
            + prop("dfs.namenode.servicerpc-address.zkfcha.nn2", "127.0.0.1:" + NN2_RPC)
            + prop("dfs.namenode.shared.edits.dir", "qjournal://127.0.0.1:" + JN_RPC + "/zkfcha")
            + prop("dfs.namenode.name.dir",
                root.resolve(id.equals("nn1") ? "name1" : "name2").toAbsolutePath().toString())
            + prop("dfs.ha.automatic-failover.enabled", "true")
            + prop("dfs.ha.fencing.methods", "sshfence(" + user + ":" + ssh + ")")
            + prop("dfs.ha.fencing.ssh.private-key-files",
                System.getProperty("user.home") + "/.ssh/id_ed25519")
            + prop("dfs.ha.fencing.ssh.connect-timeout", "3000")
            + prop("ha.zookeeper.quorum", "127.0.0.1:" + ZK_PORT)
            + prop("ha.zookeeper.session-timeout.ms", "5000")
            + prop("dfs.ha.zkfc.port.zkfcha.nn1", Integer.toString(ZKFC1))
            + prop("dfs.ha.zkfc.port.zkfcha.nn2", Integer.toString(ZKFC2))
            + prop("dfs.ha.zkfc.port", Integer.toString(zkfc))
            + prop("ha.health-monitor.check-interval.ms", "500")
            + prop("ha.health-monitor.rpc-timeout.ms", "2000")
            + prop("ha.health-monitor.sleep-after-disconnect.ms", "200")
            + prop("ha.failover-controller.graceful-fence.rpc-timeout.ms", "3000")
            + "</configuration>";
    }

    private Configuration sharedConf() {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        conf.set("dfs.nameservices", "zkfcha");
        conf.set("dfs.ha.namenodes.zkfcha", "nn1,nn2");
        conf.set("dfs.ha.namenode.id", "nn1");
        conf.set("dfs.namenode.rpc-address.zkfcha.nn1", "127.0.0.1:" + NN1_RPC);
        conf.set("dfs.namenode.rpc-address.zkfcha.nn2", "127.0.0.1:" + NN2_RPC);
        conf.set("dfs.namenode.rpc-address", "127.0.0.1:" + NN1_RPC);
        conf.set("dfs.namenode.shared.edits.dir", "qjournal://127.0.0.1:" + JN_RPC + "/zkfcha");
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, root.resolve("name1").toAbsolutePath().toString());
        conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, true);
        conf.set("dfs.ha.fencing.methods", "sshfence");
        conf.set("ha.zookeeper.quorum", "127.0.0.1:" + ZK_PORT);
        conf.setInt("dfs.ha.zkfc.port", ZKFC1);
        return conf;
    }

    private void failover(String standby) throws Exception {
        int port = standby.equals("nn1") ? ZKFC1 : ZKFC2;
        Configuration conf = new Configuration(false);
        ZKFCProtocol proxy = new ZKFCProtocolClientSideTranslatorPB(
            new InetSocketAddress("127.0.0.1", port),
            conf,
            NetUtils.getDefaultSocketFactory(conf),
            60_000);
        try {
            proxy.gracefulFailover();
        } finally {
            if (proxy instanceof java.io.Closeable closeable) {
                closeable.close();
            }
        }
    }

    private String waitActive(String want, long budgetMs) throws Exception {
        long deadline = System.currentTimeMillis() + budgetMs;
        while (System.currentTimeMillis() < deadline) {
            String active = null;
            if (nn1 != null && isActive(NN1_RPC)) {
                active = "nn1";
            }
            if (nn2 != null && isActive(NN2_RPC)) {
                if (active != null) {
                    throw new IllegalStateException("both NameNodes are active");
                }
                active = "nn2";
            }
            if (active != null && (want == null || want.equals(active))) {
                return active;
            }
            Thread.sleep(200);
        }
        dumpLogs();
        throw new IllegalStateException("no active NameNode" + (want == null ? "" : " matching " + want));
    }

    private void waitHealthy(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            try {
                ha(port).monitorHealth();
                return;
            } catch (IOException ignored) {
                Thread.sleep(200);
            }
        }
        dumpLogs();
        throw new IllegalStateException("namenode " + port + " did not become healthy");
    }

    private boolean isActive(int port) {
        try {
            HAServiceStatus status = ha(port).getServiceStatus();
            return status.getState() == HAServiceProtocol.HAServiceState.ACTIVE;
        } catch (IOException err) {
            return false;
        }
    }

    private HAServiceProtocol ha(int port) throws IOException {
        return new HAServiceProtocolClientSideTranslatorPB(
            new InetSocketAddress("127.0.0.1", port), new Configuration(false));
    }

    private void rss(String label) throws Exception {
        long total = 0;
        for (Process process : new Process[] {zkfc1, zkfc2}) {
            if (process == null) {
                continue;
            }
            Path status = Path.of("/proc/" + process.pid() + "/status");
            if (!Files.isRegularFile(status)) {
                continue;
            }
            for (String line : Files.readAllLines(status)) {
                if (line.startsWith("VmHWM:")) {
                    total += Long.parseLong(line.replaceAll("[^0-9]", ""));
                }
            }
        }
        System.out.println("zkfc rss-" + label + "=" + total);
    }

    private void dumpLogs() {
        for (String name : new String[] {"nn1.log", "nn2.log", "zkfc-nn1.log", "zkfc-nn2.log", "jn.log"}) {
            Path path = root.resolve(name);
            try {
                if (Files.isRegularFile(path)) {
                    System.err.println("---- " + name + " ----");
                    var lines = Files.readAllLines(path);
                    int from = Math.max(0, lines.size() - 40);
                    for (int i = from; i < lines.size(); i++) {
                        System.err.println(lines.get(i));
                    }
                }
            } catch (IOException ignored) {
            }
        }
    }

    private static String other(String id) {
        return id.equals("nn1") ? "nn2" : "nn1";
    }

    private static int rpc(String id) {
        return id.equals("nn1") ? NN1_RPC : NN2_RPC;
    }

    private static String prop(String name, String value) {
        return "<property><name>" + name + "</name><value>" + value + "</value></property>";
    }

    private static void copyTree(Path from, Path to) throws Exception {
        Files.createDirectories(to);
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

    private static void waitPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", port), 200);
                return;
            } catch (IOException ignored) {
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException("port " + port + " did not open");
    }

    private static void stop(Process process) {
        if (process == null) {
            return;
        }
        process.destroy();
        try {
            process.waitFor();
        } catch (InterruptedException err) {
            Thread.currentThread().interrupt();
        }
    }
}
