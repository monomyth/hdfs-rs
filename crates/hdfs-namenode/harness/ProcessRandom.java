package org.apache.hadoop.hdfs.server.namenode;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.TreeMap;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.BlockListAsLongs;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.security.token.block.ExportedBlockKeys;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockManager;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.common.StorageInfo;
import org.apache.hadoop.hdfs.server.datanode.DataNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo;
import org.apache.hadoop.hdfs.server.protocol.StorageBlockReport;
import org.apache.hadoop.hdfs.server.protocol.StorageReceivedDeletedBlocks;
import org.apache.hadoop.hdfs.server.protocol.StorageReport;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction;
import org.apache.hadoop.io.EnumSetWritable;
import org.apache.hadoop.util.VersionInfo;

/**
 * Twenty seeded passes on one HA NameNode. The Rust process prints the same
 * lines. Each pass is a standby write refusal, a queued block report, then
 * the active write path (journal, placement, complete, roll), heartbeat,
 * full report, jmx, image transfer, safemode, and the lease monitor.
 * Does not dial the live cluster and does not run the hdfs CLI.
 */
public final class ProcessRandom {
    private final NameNode nn;
    private final int httpPort;
    private final HttpClient http = HttpClient.newHttpClient();
    private final TreeMap<String, Integer> coverage = new TreeMap<>();
    private int step;

    private ProcessRandom(NameNode nn, int httpPort) {
        this.nn = nn;
        this.httpPort = httpPort;
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        Files.createDirectories(root);
        Path edits = root.resolve("edits");
        Path name = root.resolve("name");
        Files.createDirectories(edits);
        int jnRpc = 18741;
        int jnHttp = 18736;
        int nnRpc = 18341;
        int nnHttp = 19341;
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
                ProcessRandom walk = new ProcessRandom(nn, nnHttp);
                for (int seed = 1; seed <= 20; seed++) {
                    walk.play(seed);
                }
                for (var entry : walk.coverage.entrySet()) {
                    System.out.println("proc coverage " + entry.getKey() + "=" + entry.getValue());
                }
                System.out.println("proc steps=" + walk.step);
            } finally {
                nn.stop();
            }
        } finally {
            jn.destroy();
            jn.waitFor();
        }
    }

    private void play(int seed) throws Exception {
        StateChangeRequestInfo req = new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER);
        if (nn.getNamesystem().isInStandbyState()) {
            // already standby
        } else {
            nn.getRpcServer().transitionToStandby(req);
        }
        String path = "/proc/s" + seed;
        try {
            nn.getRpcServer().mkdirs(path, new FsPermission((short) 0755), true);
            line(seed, "standby-write", "ok");
        } catch (Exception err) {
            line(seed, "standby-write", err.getClass().getSimpleName());
        }
        cover("standby-write");

        StorageInfo nnInfo = nn.getNamesystem().getFSImage().getStorage();
        DatanodeRegistration reg = registration("dn-" + seed, 20000 + seed, nnInfo);
        DatanodeRegistration reg2 = registration("dn-b-" + seed, 21000 + seed, nnInfo);
        nn.getRpcServer().registerDatanode(reg);
        nn.getRpcServer().registerDatanode(reg2);
        line(seed, "register", "ok");
        cover("register");

        heartbeat(reg, "s" + seed);
        heartbeat(reg2, "sb" + seed);
        Block future = new Block(1_073_741_824L + seed, 10, 2_000);
        ReceivedDeletedBlockInfo info = new ReceivedDeletedBlockInfo(
            future, ReceivedDeletedBlockInfo.BlockStatus.RECEIVED_BLOCK, null);
        StorageReceivedDeletedBlocks batch = new StorageReceivedDeletedBlocks(
            new DatanodeStorage("s" + seed), new ReceivedDeletedBlockInfo[] {info});
        nn.getRpcServer().blockReceivedAndDeleted(
            reg, nn.getNamesystem().getBlockPoolId(), new StorageReceivedDeletedBlocks[] {batch});
        int queued = waitPending(1);
        if (queued != 1) {
            throw new IllegalStateException("future block report was not queued");
        }
        line(seed, "report-queued", Integer.toString(queued));
        cover("report-queued");
        line(seed, "heartbeat", "ok");
        cover("heartbeat");

        nn.getRpcServer().transitionToActive(req);
        line(seed, "to-active", "active");
        cover("to-active");
        int left = nn.getNamesystem().getBlockManager().getPendingDataNodeMessageCount();
        line(seed, "report-applied", Integer.toString(left));
        cover("report-applied");

        boolean safe = nn.getNamesystem().isInSafeMode();
        line(seed, "safemode", safe ? "on" : "off");
        cover("safemode");

        nn.getRpcServer().mkdirs(path, new FsPermission((short) 0755), true);
        line(seed, "mkdir", "ok");
        cover("mkdir");

        EnumSet<CreateFlag> flags = EnumSet.of(CreateFlag.CREATE);
        nn.getRpcServer().create(
            path + "/f",
            new FsPermission((short) 0644),
            "client",
            new EnumSetWritable<>(flags),
            true,
            (short) 1,
            134217728L,
            null,
            null,
            null);
        line(seed, "create", "ok");
        cover("create");

        heartbeat(reg, "s" + seed);
        heartbeat(reg2, "sb" + seed);
        var located = nn.getRpcServer().addBlock(
            path + "/f", "client", null, new DatanodeInfo[0], 0, null, null);
        int targets = located.getLocations().length;
        line(seed, "addblock", "targets=" + targets);
        cover("addblock");
        cover("placement");
        line(seed, "placement", "targets=" + targets);

        ExtendedBlock last = located.getBlock();
        nn.getRpcServer().blockReceivedAndDeleted(
            reg,
            nn.getNamesystem().getBlockPoolId(),
            new StorageReceivedDeletedBlocks[] {new StorageReceivedDeletedBlocks(
                new DatanodeStorage("s" + seed),
                new ReceivedDeletedBlockInfo[] {new ReceivedDeletedBlockInfo(
                    last.getLocalBlock(),
                    ReceivedDeletedBlockInfo.BlockStatus.RECEIVED_BLOCK,
                    null)})});
        waitReplica(last.getBlockId());
        boolean closed = nn.getRpcServer().complete(path + "/f", "client", last, 0);
        line(seed, "complete", Boolean.toString(closed));
        cover("complete");

        CheckpointSignature sig = nn.getRpcServer().rollEditLog();
        line(seed, "roll", "txid=" + sig.getCurSegmentTxId());
        cover("roll");
        cover("journal");

        boolean monitor = leaseMonitorRunning();
        line(seed, "lease-monitor", monitor ? "running" : "stopped");
        cover("lease-monitor");

        String state = jmxState();
        line(seed, "jmx", state);
        cover("jmx");

        int status = imageStatus();
        line(seed, "image", Integer.toString(status));
        cover("image");

        Block closedBlock = new Block(last.getBlockId(), 10, last.getGenerationStamp());
        BlockListAsLongs.Builder builder = BlockListAsLongs.builder();
        builder.add(new org.apache.hadoop.hdfs.server.datanode.FinalizedReplica(
            closedBlock, null, null));
        StorageBlockReport full = new StorageBlockReport(
            new DatanodeStorage("s" + seed), builder.build());
        nn.getRpcServer().blockReport(
            reg,
            nn.getNamesystem().getBlockPoolId(),
            new StorageBlockReport[] {full},
            null);
        nn.getRpcServer().blockReceivedAndDeleted(
            reg,
            nn.getNamesystem().getBlockPoolId(),
            new StorageReceivedDeletedBlocks[] {new StorageReceivedDeletedBlocks(
                new DatanodeStorage("s" + seed),
                new ReceivedDeletedBlockInfo[] {new ReceivedDeletedBlockInfo(
                    closedBlock,
                    ReceivedDeletedBlockInfo.BlockStatus.DELETED_BLOCK,
                    null)})});
        line(seed, "report-full", "ok");
        cover("report-full");
    }

    private int waitPending(int want) throws Exception {
        int queued = 0;
        for (int i = 0; i < 100; i++) {
            queued = nn.getNamesystem().getBlockManager().getPendingDataNodeMessageCount();
            if (queued >= want) {
                return queued;
            }
            Thread.sleep(20);
        }
        return queued;
    }

    private void waitReplica(long blockId) throws Exception {
        for (int i = 0; i < 100; i++) {
            var stored = nn.getNamesystem().getBlockManager().getStoredBlock(new Block(blockId));
            if (stored != null && stored.numNodes() > 0) {
                return;
            }
            Thread.sleep(20);
        }
    }

    private void heartbeat(DatanodeRegistration reg, String storage) throws Exception {
        StorageReport report = new StorageReport(
            new DatanodeStorage(storage), false, 1_000_000_000L, 0, 1_000_000_000L, 0, 0);
        nn.getRpcServer().sendHeartbeat(
            reg, new StorageReport[] {report}, 0, 0, 0, 0, 0, null, false, null, null);
    }

    private boolean leaseMonitorRunning() {
        try {
            var field = nn.getNamesystem().getLeaseManager().getClass().getDeclaredField("lmthread");
            field.setAccessible(true);
            Object thread = field.get(nn.getNamesystem().getLeaseManager());
            return thread instanceof Thread && ((Thread) thread).isAlive();
        } catch (ReflectiveOperationException err) {
            return false;
        }
    }

    private String jmxState() throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(
            "http://127.0.0.1:" + httpPort + "/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus"))
            .GET().build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        String body = response.body();
        if (body.contains("\"State\" : \"active\"") || body.contains("\"State\":\"active\"")) {
            return "active";
        }
        if (body.contains("standby")) {
            return "standby";
        }
        return "other";
    }

    private int imageStatus() throws Exception {
        StorageInfo storage = nn.getNamesystem().getFSImage().getStorage();
        String info = storage.toColonSeparatedString();
        String query = "txid=1&storageInfo="
            + URLEncoder.encode(info, StandardCharsets.UTF_8)
            + "&File-Length=1&imageFile=IMAGE";
        HttpRequest request = HttpRequest.newBuilder(URI.create(
            "http://127.0.0.1:" + httpPort + "/imagetransfer?" + query))
            .PUT(HttpRequest.BodyPublishers.ofByteArray(new byte[] {1}))
            .header("Content-Type", "application/octet-stream")
            .header("X-MD5-Digest", "55a54008ad1ba589aa210d2629c1df41")
            .build();
        HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
        return response.statusCode();
    }

    private void line(int seed, String kind, String detail) {
        step++;
        System.out.println("PROC " + seed + " " + step + " " + kind + " " + detail);
    }

    private void cover(String name) {
        coverage.merge(name, 1, Integer::sum);
    }

    private static DatanodeRegistration registration(String uuid, int xfer, StorageInfo nnInfo) {
        DatanodeID id = new DatanodeID("127.0.0.1", uuid, uuid, xfer, 50075, 50020, 0);
        StorageInfo info = new StorageInfo(
            DataNodeLayoutVersion.getCurrentLayoutVersion(),
            nnInfo.getNamespaceID(), nnInfo.getClusterID(), nnInfo.getCTime(),
            HdfsServerConstants.NodeType.DATA_NODE);
        return new DatanodeRegistration(id, info, ExportedBlockKeys.DUMMY_KEYS, VersionInfo.getVersion());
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
        conf.set("dfs.replication", "1");
        conf.set("hadoop.tmp.dir", root.toString());
        conf.setInt("dfs.ha.log-roll.period", -1);
        return conf;
    }

    private static void waitPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 20000;
        while (System.currentTimeMillis() < deadline) {
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new java.net.InetSocketAddress("127.0.0.1", port), 200);
                return;
            } catch (Exception ignored) {
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException("port " + port + " did not open");
    }
}
