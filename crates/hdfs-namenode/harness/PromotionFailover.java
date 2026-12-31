package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.crypto.CryptoProtocolVersion;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceStatus;
import org.apache.hadoop.ha.ZKFCProtocol;
import org.apache.hadoop.ha.protocolPB.ZKFCProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.BlockListAsLongs;
import org.apache.hadoop.hdfs.protocol.ClientProtocol;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.HdfsFileStatus;
import org.apache.hadoop.hdfs.security.token.block.ExportedBlockKeys;
import org.apache.hadoop.hdfs.server.protocol.BlockReportContext;
import org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.hdfs.server.protocol.NamespaceInfo;
import org.apache.hadoop.hdfs.server.protocol.StorageBlockReport;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolPB;
import org.apache.hadoop.hdfs.protocolPB.ClientNamenodeProtocolTranslatorPB;
import org.apache.hadoop.hdfs.protocolPB.DatanodeProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.server.protocol.SlowDiskReports;
import org.apache.hadoop.hdfs.server.protocol.SlowPeerReports;
import org.apache.hadoop.hdfs.server.protocol.StorageReport;
import org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.tools.DFSZKFailoverController;
import org.apache.hadoop.io.EnumSetWritable;
import org.apache.hadoop.ipc.ProtobufRpcEngine2;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;

/**
 * Twenty failovers of two running Rust NameNodes. Java ZKFC and ZooKeeper
 * drive the election. Each round writes through the client protocol, then
 * checks the new active caught the edit up, marked the DataNode storage
 * stale, renewed the open lease, and raised the journal epoch.
 */
public final class PromotionFailover {
    private static final int ROUNDS = 20;
    private static final int JN_RPC = 18771;
    private static final int JN_HTTP = 18766;
    private static final int ZK_PORT = 22191;
    private static final int NN1_RPC = 19011;
    private static final int NN1_HTTP = 19012;
    private static final int NN2_RPC = 19021;
    private static final int NN2_HTTP = 19022;
    private static final int ZKFC1 = 18041;
    private static final int ZKFC2 = 18042;
    private static final String STORAGE = "DS-promo-1";

    private final Path root;
    private final String bin;
    private final Configuration shared;
    private int write = 0;
    private int catchup = 0;
    private int stale = 0;
    private int lease = 0;
    private int recover = 0;

    private PromotionFailover(Path root, String bin, Configuration shared) {
        this.root = root;
        this.bin = bin;
        this.shared = shared;
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 1 && args[1].equals("zkfc")) {
            HdfsConfiguration conf = new HdfsConfiguration(false);
            conf.addResource(new org.apache.hadoop.fs.Path(args[2]));
            DFSZKFailoverController.create(conf).run(new String[0]);
            return;
        }
        Path root = Path.of(args[0]);
        String bin = args[1];
        Files.createDirectories(root);
        new PromotionFailover(root, bin, sharedConf(root)).walk();
    }

    private void walk() throws Exception {
        Process journal = null;
        ServerCnxnFactory zkFactory = null;
        ZooKeeperServer zoo = null;
        Process nn1 = null;
        Process nn2 = null;
        Process zkfc1 = null;
        Process zkfc2 = null;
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
            formatZk();
            zkfc1 = startZkfc("nn1");
            zkfc2 = startZkfc("nn2");
            waitPort(ZKFC1);
            waitPort(ZKFC2);
            String active = waitActive(null, 60_000);
            for (int round = 1; round <= ROUNDS; round++) {
                String standby = active.equals("nn1") ? "nn2" : "nn1";
                int activeRpc = rpc(active);
                int standbyRpc = rpc(standby);
                heartbeat(activeRpc);
                heartbeat(standbyRpc);
                mkdir(activeRpc, "/promo/s" + round);
                write++;
                create(activeRpc, "/lease/s" + round);
                long before = epoch();
                boolean crash = round == 10;
                if (crash) {
                    Process dying = active.equals("nn1") ? nn1 : nn2;
                    dying.destroy();
                    dying.waitFor();
                    if (active.equals("nn1")) {
                        nn1 = null;
                    } else {
                        nn2 = null;
                    }
                } else {
                    failover(standby);
                }
                String next = waitActive(standby, 30_000);
                if (!next.equals(standby)) {
                    throw new IllegalStateException("failover stayed on " + next);
                }
                if (getFile(rpc(next), "/promo/s" + round) == null) {
                    throw new IllegalStateException("caught-up namespace lost /promo/s" + round);
                }
                catchup++;
                int staleCount = staleStorages(http(next));
                if (staleCount < 1) {
                    throw new IllegalStateException("promotion left no stale storage");
                }
                stale++;
                String held = createError(rpc(next), "/lease/s" + round);
                if (!held.contains("lease is held")) {
                    throw new IllegalStateException("lease was not renewed: " + held);
                }
                lease++;
                long after = epoch();
                if (after <= before) {
                    throw new IllegalStateException("journal epoch did not advance: " + before + " -> " + after);
                }
                recover++;
                if (crash) {
                    Process again = startNamenode(active, rpc(active), http(active));
                    waitPort(rpc(active));
                    waitHealthy(rpc(active));
                    Thread.sleep(2000);
                    if (active.equals("nn1")) {
                        nn1 = again;
                    } else {
                        nn2 = again;
                    }
                    System.out.println("promo unclosed=1");
                }
                heartbeat(rpc(next));
                blockReport(rpc(next));
                int cleared = staleStorages(http(next));
                if (cleared != 0) {
                    throw new IllegalStateException("stale storages remained: " + cleared);
                }
                active = next;
            }
            System.out.println("promo steps=" + ROUNDS);
            System.out.println("promo coverage write=" + write);
            System.out.println("promo coverage catchup=" + catchup);
            System.out.println("promo coverage stale=" + stale);
            System.out.println("promo coverage lease=" + lease);
            System.out.println("promo coverage recover=" + recover);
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

    private Process startJournal() throws Exception {
        Path edits = root.resolve("edits");
        Files.createDirectories(edits);
        Path confDir = root.resolve("jn-conf");
        Files.createDirectories(confDir);
        Files.writeString(confDir.resolve("core-site.xml"),
            "<?xml version='1.0'?><configuration></configuration>");
        Files.writeString(confDir.resolve("hdfs-site.xml"),
            "<?xml version='1.0'?><configuration>"
                + "<property><name>dfs.journalnode.edits.dir</name><value>" + edits.toAbsolutePath() + "</value></property>"
                + "<property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:" + JN_RPC + "</value></property>"
                + "<property><name>dfs.journalnode.http-address</name><value>127.0.0.1:" + JN_HTTP + "</value></property>"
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
        Path log = zkDir.resolve("log");
        Path snap = zkDir.resolve("snap");
        Files.createDirectories(log);
        Files.createDirectories(snap);
        System.setProperty("zookeeper.admin.enableServer", "false");
        return new ZooKeeperServer(log.toFile(), snap.toFile(), 2000);
    }

    private void formatNames() throws Exception {
        Path name1 = root.resolve("name1");
        Path name2 = root.resolve("name2");
        Files.createDirectories(name1);
        HdfsConfiguration conf = new HdfsConfiguration(false);
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, name1.toAbsolutePath().toString());
        conf.set(DFSConfigKeys.DFS_NAMESERVICES, "promo");
        conf.set("dfs.nameservice.id", "promo");
        conf.set("dfs.ha.namenode.id", "nn1");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".promo", "nn1,nn2");
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".promo.nn1",
            "127.0.0.1:" + NN1_RPC);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".promo.nn2",
            "127.0.0.1:" + NN2_RPC);
        conf.set(DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY,
            "qjournal://127.0.0.1:" + JN_RPC + "/promo");
        conf.set("dfs.namenode.edits.journal-plugin.qjournal",
            "org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager");
        NameNode.format(conf);
        copyTree(name1, name2);
    }

    private Process startNamenode(String id, int rpc, int http) throws Exception {
        Path site = root.resolve(id + "-site.xml");
        Path name = root.resolve(id.equals("nn1") ? "name1" : "name2");
        Files.writeString(site, ""
            + "<?xml version='1.0'?><configuration>"
            + prop("dfs.namenode.name.dir", name.toAbsolutePath().toString())
            + prop("dfs.namenode.shared.edits.dir", "qjournal://127.0.0.1:" + JN_RPC + "/promo")
            + prop("dfs.namenode.rpc-address", "127.0.0.1:" + rpc)
            + prop("dfs.namenode.http-address", "127.0.0.1:" + http)
            + "</configuration>");
        ProcessBuilder builder = new ProcessBuilder(
            bin, "--allow-xml", "--no-drop-in", "--hdfs-site", site.toAbsolutePath().toString());
        builder.redirectErrorStream(true);
        builder.redirectOutput(root.resolve(id + ".log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        return builder.start();
    }

    private void formatZk() throws Exception {
        DFSZKFailoverController zkfc = DFSZKFailoverController.create(shared);
        if (zkfc.run(new String[] {"-formatZK", "-force", "-nonInteractive"}) != 0) {
            throw new IllegalStateException("formatZK failed");
        }
    }

    private Process startZkfc(String id) throws Exception {
        Path site = root.resolve("zkfc-" + id + ".xml");
        Files.writeString(site, zkfcSite(id));
        String javaBin = System.getProperty("java.home") + "/bin/java";
        String cp = System.getProperty("java.class.path");
        ProcessBuilder builder = new ProcessBuilder(javaBin, "-cp", cp,
            "-Djava.net.preferIPv4Stack=true",
            "org.apache.hadoop.hdfs.server.namenode.PromotionFailover",
            root.toAbsolutePath().toString(), "zkfc", site.toAbsolutePath().toString());
        builder.redirectErrorStream(true);
        builder.redirectOutput(root.resolve("zkfc-" + id + ".log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        return builder.start();
    }

    private String zkfcSite(String id) {
        int rpc = rpc(id);
        int http = http(id);
        int zkfc = id.equals("nn1") ? ZKFC1 : ZKFC2;
        return "<?xml version='1.0'?><configuration>"
            + prop("dfs.nameservices", "promo")
            + prop("dfs.ha.namenodes.promo", "nn1,nn2")
            + prop("dfs.ha.namenode.id", id)
            + prop("dfs.namenode.rpc-address.promo.nn1", "127.0.0.1:" + NN1_RPC)
            + prop("dfs.namenode.rpc-address.promo.nn2", "127.0.0.1:" + NN2_RPC)
            + prop("dfs.namenode.rpc-address", "127.0.0.1:" + rpc)
            + prop("dfs.namenode.http-address.promo.nn1", "127.0.0.1:" + NN1_HTTP)
            + prop("dfs.namenode.http-address.promo.nn2", "127.0.0.1:" + NN2_HTTP)
            + prop("dfs.namenode.servicerpc-address.promo.nn1", "127.0.0.1:" + NN1_RPC)
            + prop("dfs.namenode.servicerpc-address.promo.nn2", "127.0.0.1:" + NN2_RPC)
            + prop("dfs.namenode.shared.edits.dir", "qjournal://127.0.0.1:" + JN_RPC + "/promo")
            + prop("dfs.namenode.name.dir", root.resolve(id.equals("nn1") ? "name1" : "name2").toAbsolutePath().toString())
            + prop("dfs.ha.automatic-failover.enabled", "true")
            + prop("dfs.ha.fencing.methods", "shell(/bin/true)")
            + prop("ha.zookeeper.quorum", "127.0.0.1:" + ZK_PORT)
            + prop("ha.zookeeper.session-timeout.ms", "5000")
            + prop("dfs.ha.zkfc.port.promo.nn1", Integer.toString(ZKFC1))
            + prop("dfs.ha.zkfc.port.promo.nn2", Integer.toString(ZKFC2))
            + prop("dfs.ha.zkfc.port", Integer.toString(zkfc))
            // Poll faster than a failover round so HealthMonitor observes the
            // steady state between back-to-back failovers and resets
            // ZKFailoverController.serviceStateMismatchCount (Hadoop 3.5.0
            // ZKFailoverController.java:887-925). At 1000 ms, three ~335 ms
            // rounds phase-lock with the sleep and two pre-RPC samples in a
            // row trigger a spurious election quit.
            + prop("ha.health-monitor.check-interval.ms", "50")
            + prop("ha.health-monitor.rpc-timeout.ms", "2000")
            + prop("ha.health-monitor.sleep-after-disconnect.ms", "500")
            + "</configuration>";
    }

    private static Configuration sharedConf(Path root) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        conf.set("dfs.nameservices", "promo");
        conf.set("dfs.ha.namenodes.promo", "nn1,nn2");
        conf.set("dfs.ha.namenode.id", "nn1");
        conf.set("dfs.namenode.rpc-address.promo.nn1", "127.0.0.1:" + NN1_RPC);
        conf.set("dfs.namenode.rpc-address.promo.nn2", "127.0.0.1:" + NN2_RPC);
        conf.set("dfs.namenode.rpc-address", "127.0.0.1:" + NN1_RPC);
        conf.set("dfs.namenode.shared.edits.dir", "qjournal://127.0.0.1:" + JN_RPC + "/promo");
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, root.resolve("name1").toAbsolutePath().toString());
        conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, true);
        conf.set("dfs.ha.fencing.methods", "shell(/bin/true)");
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
            if (isActive(NN1_RPC)) {
                active = "nn1";
            }
            if (isActive(NN2_RPC)) {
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
        throw new IllegalStateException("no active NameNode");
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

    private void mkdir(int port, String path) throws Exception {
        client(port).mkdirs(path, new FsPermission((short) 0755), true);
    }

    private HdfsFileStatus getFile(int port, String path) throws Exception {
        return client(port).getFileInfo(path);
    }

    private void create(int port, String path) throws Exception {
        client(port).create(
            path,
            new FsPermission((short) 0644),
            "promo-client",
            new EnumSetWritable<>(EnumSet.of(CreateFlag.CREATE)),
            true,
            (short) 1,
            134217728L,
            new CryptoProtocolVersion[0],
            null,
            null);
    }

    private String createError(int port, String path) {
        try {
            create(port, path);
            return "create succeeded";
        } catch (Exception err) {
            Throwable cause = err.getCause() == null ? err : err.getCause();
            String message = cause.getMessage() == null ? cause.toString() : cause.getMessage();
            return message;
        }
    }

    private void heartbeat(int port) throws Exception {
        DatanodeProtocol dn = datanode(port);
        DatanodeRegistration reg = registration(dn);
        DatanodeStorage storage = new DatanodeStorage(STORAGE);
        StorageReport report = new StorageReport(storage, false,
            1_000_000_000L, 0L, 0L, 1_000_000_000L, 0L);
        dn.sendHeartbeat(reg, new StorageReport[] {report}, 0L, 0L, 0, 0, 0, null, true,
            SlowPeerReports.EMPTY_REPORT, SlowDiskReports.EMPTY_REPORT);
    }

    private void blockReport(int port) throws Exception {
        DatanodeProtocol dn = datanode(port);
        DatanodeRegistration reg = registration(dn);
        DatanodeStorage storage = new DatanodeStorage(STORAGE);
        StorageBlockReport report = new StorageBlockReport(storage, BlockListAsLongs.builder().build());
        dn.blockReport(reg, reg.getNamespaceInfo() == null ? "" : pool(dn),
            new StorageBlockReport[] {report}, new BlockReportContext(1, 0, 1L, 0L));
    }

    private static String pool(DatanodeProtocol dn) throws IOException {
        NamespaceInfo info = dn.versionRequest();
        return info.getBlockPoolID();
    }

    private static DatanodeRegistration registration(DatanodeProtocol dn) throws IOException {
        NamespaceInfo info = dn.versionRequest();
        DatanodeID id = new DatanodeID("127.0.0.1", "dn-promo", "dn-promo", 9866, 0, 0, 0);
        DatanodeRegistration reg = new DatanodeRegistration(id, info, new ExportedBlockKeys(), "3.5.0");
        reg.setNamespaceInfo(info);
        dn.registerDatanode(reg);
        return reg;
    }

    private int staleStorages(int httpPort) throws Exception {
        java.net.http.HttpClient http = java.net.http.HttpClient.newHttpClient();
        java.net.http.HttpRequest request = java.net.http.HttpRequest.newBuilder(
            URI.create("http://127.0.0.1:" + httpPort + "/jmx")).GET().build();
        String body = http.send(request, java.net.http.HttpResponse.BodyHandlers.ofString()).body();
        int at = body.indexOf("\"NumStaleStorages\"");
        if (at < 0) {
            throw new IllegalStateException("jmx has no NumStaleStorages");
        }
        int colon = body.indexOf(':', at);
        int end = colon + 1;
        while (end < body.length() && Character.isWhitespace(body.charAt(end))) {
            end++;
        }
        int stop = end;
        while (stop < body.length() && Character.isDigit(body.charAt(stop))) {
            stop++;
        }
        return Integer.parseInt(body.substring(end, stop));
    }

    private long epoch() throws Exception {
        Path file = root.resolve("edits").resolve("promo").resolve("current").resolve("last-promised-epoch");
        if (!Files.isRegularFile(file)) {
            return 0L;
        }
        return Long.parseLong(Files.readString(file).trim());
    }

    private ClientProtocol client(int port) throws IOException {
        Configuration conf = new Configuration(false);
        RPC.setProtocolEngine(conf, ClientNamenodeProtocolPB.class, ProtobufRpcEngine2.class);
        InetSocketAddress addr = new InetSocketAddress("127.0.0.1", port);
        ClientNamenodeProtocolPB proxy = RPC.getProxy(
            ClientNamenodeProtocolPB.class,
            1L,
            addr,
            UserGroupInformation.getCurrentUser(),
            conf,
            NetUtils.getDefaultSocketFactory(conf));
        return new ClientNamenodeProtocolTranslatorPB(proxy);
    }

    private DatanodeProtocol datanode(int port) throws IOException {
        return new DatanodeProtocolClientSideTranslatorPB(
            new InetSocketAddress("127.0.0.1", port), new Configuration(false));
    }

    private HAServiceProtocol ha(int port) throws IOException {
        return new HAServiceProtocolClientSideTranslatorPB(
            new InetSocketAddress("127.0.0.1", port), new Configuration(false));
    }

    private static int rpc(String id) {
        return id.equals("nn1") ? NN1_RPC : NN2_RPC;
    }

    private static int http(String id) {
        return id.equals("nn1") ? NN1_HTTP : NN2_HTTP;
    }

    private static String prop(String name, String value) {
        return "<property><name>" + name + "</name><value>" + value + "</value></property>";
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
