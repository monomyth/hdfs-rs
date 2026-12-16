package org.apache.hadoop.hdfs.server.blockmanagement;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.BlockListAsLongs;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.security.token.block.ExportedBlockKeys;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.common.StorageInfo;
import org.apache.hadoop.hdfs.server.datanode.DataNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.namenode.FSNamesystem;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.server.namenode.SeedBlocks;
import org.apache.hadoop.hdfs.server.protocol.BlockCommand;
import org.apache.hadoop.hdfs.server.protocol.BlockReportContext;
import org.apache.hadoop.hdfs.server.protocol.DatanodeCommand;
import org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo;
import org.apache.hadoop.hdfs.server.protocol.SlowDiskReports;
import org.apache.hadoop.hdfs.server.protocol.SlowPeerReports;
import org.apache.hadoop.hdfs.server.protocol.StorageReceivedDeletedBlocks;
import org.apache.hadoop.hdfs.server.protocol.StorageReport;
import org.apache.hadoop.util.VersionInfo;

/**
 * One local NameNode. Prints block-map state after the DataNode protocol
 * calls. The Rust block manager must print the same lines. Does not dial
 * the live cluster.
 */
public final class DnState {
    static final long A = 1073741825L;
    static final long B = 1073741826L;
    static final long STRAY = 1073741999L;

    private DnState() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: DnState <work-dir>");
        }
        Path root = Path.of(args[0]);
        if (Files.exists(root)) {
            deleteTree(root);
        }
        Files.createDirectories(root);
        Path nameDir = root.resolve("nn");
        SeedBlocks.seed(nameDir);
        int rpc = 18020;
        int http = 19870;
        HdfsConfiguration conf = conf(nameDir, rpc, http);
        NameNode nn = new NameNode(conf);
        try {
            FSNamesystem names = nn.getNamesystem();
            BlockManager blocks = names.getBlockManager();
            DatanodeManager nodes = blocks.getDatanodeManager();
            String pool = names.getBlockPoolId();
            StorageInfo info = names.getFSImage().getStorage();
            DatanodeRegistration a = registration("dn-a", 50010, info);
            DatanodeRegistration b = registration("dn-b", 50011, info);
            DatanodeRegistration c = registration("dn-c", 50012, info);
            dump(blocks, nodes, "startup");
            nodes.registerDatanode(a);
            nodes.registerDatanode(b);
            nodes.registerDatanode(c);
            refresh(nodes, a, pool);
            refresh(nodes, b, pool);
            refresh(nodes, c, pool);
            dump(blocks, nodes, "registered");
            report(blocks, a, "stor-a", new long[] {2, 0, A, 10, 1001, B, 4, 1002}, 1);
            waitUntil(blocks, false);
            schedule(blocks);
            dump(blocks, nodes, "one-replica");
            commands(nodes, a, pool, "one-replica");
            report(blocks, b, "stor-b", new long[] {2, 0, A, 10, 1001, B, 4, 1002}, 2);
            schedule(blocks);
            dump(blocks, nodes, "replicated");
            commands(nodes, a, pool, "replicated");
            commands(nodes, b, pool, "replicated");
            report(blocks, c, "stor-c", new long[] {1, 0, A, 10, 1001}, 3);
            schedule(blocks);
            dump(blocks, nodes, "over");
            commands(nodes, a, pool, "over");
            commands(nodes, b, pool, "over");
            commands(nodes, c, pool, "over");
            deleted(blocks, c, "stor-c", A, 10, 1001);
            schedule(blocks);
            dump(blocks, nodes, "deleted");
            commands(nodes, c, pool, "deleted");
            report(blocks, a, "stor-a", new long[] {3, 0, A, 10, 1001, B, 4, 1002, STRAY, 1, 1001}, 4);
            schedule(blocks);
            dump(blocks, nodes, "stray");
            commands(nodes, a, pool, "stray");
            nn.getRpcServer().errorReport(a, DatanodeProtocol.NOTIFY, "notify-a");
            nn.getRpcServer().errorReport(b, DatanodeProtocol.DISK_ERROR, "disk-b");
            nn.getRpcServer().errorReport(c, DatanodeProtocol.FATAL_DISK_ERROR, "fatal-c");
            dump(blocks, nodes, "errors");
        } finally {
            nn.stop();
        }
    }

    private static void waitUntil(BlockManager blocks, boolean safemode) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (blocks.isInSafeMode() != safemode && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
    }

    private static void schedule(BlockManager blocks) throws Exception {
        blocks.setInitializedReplQueues(true);
        blocks.processMisReplicatedBlocks();
        Field field = BlockManager.class.getDeclaredField("reconstructionQueuesInitializer");
        field.setAccessible(true);
        Thread scan = (Thread) field.get(blocks);
        if (scan != null) {
            scan.join();
        }
        blocks.computeDatanodeWork();
    }

    private static void report(
            BlockManager blocks, DatanodeRegistration reg, String storage, long[] longs, long reportId)
            throws IOException {
        List<Long> values = new ArrayList<>();
        for (long value : longs) {
            values.add(value);
        }
        blocks.processReport(
            reg,
            new DatanodeStorage(storage),
            BlockListAsLongs.decodeLongs(values),
            new BlockReportContext(1, 0, reportId, 0));
    }

    private static void deleted(
            BlockManager blocks, DatanodeRegistration reg, String storage, long id, long bytes, long stamp)
            throws IOException {
        ReceivedDeletedBlockInfo info = new ReceivedDeletedBlockInfo(
            new Block(id, bytes, stamp),
            ReceivedDeletedBlockInfo.BlockStatus.DELETED_BLOCK,
            "");
        blocks.processIncrementalBlockReport(
            reg, new StorageReceivedDeletedBlocks(new DatanodeStorage(storage), new ReceivedDeletedBlockInfo[] {info}));
    }

    private static void refresh(DatanodeManager nodes, DatanodeRegistration reg, String pool)
            throws IOException {
        heartbeat(nodes, reg, pool);
    }

    private static DatanodeCommand[] heartbeat(
            DatanodeManager nodes, DatanodeRegistration reg, String pool) throws IOException {
        String storage = "stor-" + reg.getDatanodeUuid().substring(3);
        StorageReport report = new StorageReport(new DatanodeStorage(storage), false, 1_000_000, 100, 900_000, 100, 1);
        DatanodeCommand[] cmds = nodes.handleHeartbeat(
            reg,
            new StorageReport[] {report},
            pool,
            0,
            0,
            0,
            1,
            0,
            null,
            SlowPeerReports.EMPTY_REPORT,
            SlowDiskReports.EMPTY_REPORT);
        return cmds == null ? new DatanodeCommand[0] : cmds;
    }

    private static void commands(DatanodeManager nodes, DatanodeRegistration reg, String pool, String step)
            throws IOException {
        boolean any = false;
        for (int n = 0; n < 4; n++) {
            DatanodeCommand[] cmds = heartbeat(nodes, reg, pool);
            if (cmds.length == 0) {
                break;
            }
            any = true;
            printCommands(step, reg.getDatanodeUuid(), cmds);
        }
        if (!any) {
            System.out.println("STATE " + step + " cmd " + reg.getDatanodeUuid() + " none");
        }
    }

    private static void printCommands(String step, String uuid, DatanodeCommand[] cmds) {
        for (DatanodeCommand cmd : cmds) {
            if (cmd instanceof BlockCommand block) {
                List<String> ids = new ArrayList<>();
                for (Block item : block.getBlocks()) {
                    ids.add(Long.toString(item.getBlockId()));
                }
                Collections.sort(ids);
                List<String> targets = new ArrayList<>();
                DatanodeInfo[][] listed = block.getTargets();
                if (listed != null) {
                    for (DatanodeInfo[] group : listed) {
                        if (group == null) {
                            continue;
                        }
                        List<String> one = new ArrayList<>();
                        for (DatanodeInfo info : group) {
                            one.add(info.getDatanodeUuid());
                        }
                        Collections.sort(one);
                        targets.add(String.join("+", one));
                    }
                }
                System.out.println(
                    "STATE " + step + " cmd " + uuid + " " + block.getAction()
                        + " " + String.join(",", ids) + " " + String.join(",", targets));
            } else {
                System.out.println(
                    "STATE " + step + " cmd " + uuid + " " + cmd.getAction() + " other");
            }
        }
    }

    private static void dump(BlockManager blocks, DatanodeManager nodes, String step) {
        System.out.println(
            "STATE " + step + " safemode=" + blocks.isInSafeMode()
                + " under=" + blocks.numOfUnderReplicatedBlocks()
                + " excess=" + blocks.getExcessBlocksCount());
        for (long id : new long[] {A, B}) {
            BlockInfo stored = blocks.getStoredBlock(new Block(id));
            if (stored == null) {
                System.out.println("STATE " + step + " block " + id + " missing");
                continue;
            }
            List<String> dns = new ArrayList<>();
            for (int i = 0; i < stored.numNodes(); i++) {
                DatanodeDescriptor node = stored.getDatanode(i);
                if (node != null) {
                    dns.add(node.getDatanodeUuid());
                }
            }
            Collections.sort(dns);
            NumberReplicas counted = blocks.countNodes(stored);
            System.out.println(
                "STATE " + step + " block " + id + " replicas=" + counted.liveReplicas()
                    + " dns=" + String.join(",", dns));
        }
        for (String uuid : new String[] {"dn-a", "dn-b", "dn-c"}) {
            DatanodeDescriptor node = nodes.getDatanode(uuid);
            String alive = node == null ? "absent" : Boolean.toString(node.isAlive());
            System.out.println("STATE " + step + " node " + uuid + " alive=" + alive);
        }
    }

    private static DatanodeRegistration registration(String uuid, int xfer, StorageInfo nn) {
        DatanodeID id = new DatanodeID("127.0.0.1", uuid, uuid, xfer, 50075, 50020, 0);
        StorageInfo info = new StorageInfo(
            DataNodeLayoutVersion.getCurrentLayoutVersion(),
            nn.getNamespaceID(),
            nn.getClusterID(),
            nn.getCTime(),
            HdfsServerConstants.NodeType.DATA_NODE);
        return new DatanodeRegistration(id, info, ExportedBlockKeys.DUMMY_KEYS, VersionInfo.getVersion());
    }

    private static HdfsConfiguration conf(Path nameDir, int rpc, int http) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        String uri = nameDir.toUri().toString();
        conf.set("dfs.namenode.name.dir", uri);
        conf.set("dfs.namenode.edits.dir", uri);
        conf.set("dfs.namenode.rpc-address", "127.0.0.1:" + rpc);
        conf.set("dfs.namenode.servicerpc-address", "127.0.0.1:" + (rpc + 1));
        conf.set("dfs.namenode.lifeline.rpc-address", "127.0.0.1:" + (rpc + 2));
        conf.set("dfs.namenode.http-address", "127.0.0.1:" + http);
        conf.setBoolean("dfs.image.compress", false);
        conf.setBoolean("dfs.namenode.edits.asynclogging", false);
        conf.set("hadoop.security.authentication", "simple");
        conf.setBoolean("dfs.namenode.datanode.registration.ip-hostname-check", false);
        conf.set("dfs.namenode.safemode.threshold-pct", "1.0");
        conf.setInt("dfs.namenode.safemode.extension", 0);
        conf.setInt("dfs.namenode.safemode.min.datanodes", 0);
        conf.setInt("dfs.namenode.redundancy.interval.seconds", 3600);
        conf.set("hadoop.tmp.dir", nameDir.getParent().toString());
        return conf;
    }

    private static void deleteTree(Path root) throws IOException {
        try (var walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException err) {
                    throw new RuntimeException(err);
                }
            });
        }
    }
}
