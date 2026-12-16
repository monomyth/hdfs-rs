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
        if (args.length < 1 || args.length > 2) {
            throw new IllegalArgumentException("usage: DnState <work-dir> [random]");
        }
        if (args.length == 2 && args[1].equals("random")) {
            randomWalk(Path.of(args[0]));
            return;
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
            life(root);
            gaps(root);
        } finally {
            nn.stop();
        }
    }

    /**
     * Timing and lifecycle cases the first script never reaches. Heartbeat
     * recheck and the pending-transfer timeout are short so the run does not
     * wait out the 300s and 630s defaults. dfs.replication is left at 3.
     */
    private static void life(Path root) throws Exception {
        final long c = 1073741830L;
        final long d = 1073741831L;
        final long stray = 1073741990L;
        Path nameDir = root.resolve("life");
        SeedBlocks.seedLife(nameDir);
        HdfsConfiguration conf = conf(nameDir, 18120, 19970);
        conf.setLong("dfs.namenode.safemode.extension", 200L);
        conf.setLong("dfs.namenode.safemode.recheck.interval", 200L);
        conf.set("dfs.heartbeat.interval", "0s");
        conf.setInt("dfs.namenode.heartbeat.recheck-interval", 200);
        conf.setInt("dfs.namenode.reconstruction.pending.timeout-sec", 1);
        NameNode nn = new NameNode(conf);
        try {
            FSNamesystem names = nn.getNamesystem();
            BlockManager blocks = names.getBlockManager();
            DatanodeManager nodes = blocks.getDatanodeManager();
            String pool = names.getBlockPoolId();
            StorageInfo info = names.getFSImage().getStorage();
            DatanodeRegistration a = registration("dn-a", 50110, info);
            DatanodeRegistration b = registration("dn-b", 50111, info);
            DatanodeRegistration cNode = registration("dn-c", 50112, info);
            DatanodeRegistration x = registration("dn-x", 50113, info);
            float threshold = 0.999f;
            int total = 17001;
            System.out.println(
                "STATE float-threshold total=" + total + " needed=" + (long) (total * threshold));
            commands(nodes, registration("dn-z", 50119, info), pool, "unregistered");
            nodes.registerDatanode(a);
            nodes.registerDatanode(b);
            nodes.registerDatanode(cNode);
            refresh(nodes, a, pool);
            refresh(nodes, b, pool);
            refresh(nodes, cNode, pool);
            dumpLife(blocks, nodes, "life-registered", c, d);
            report(blocks, a, "stor-a", new long[] {3, 0, c, 10, 1001, d, 8, 2000, stray, 1, 1}, 11);
            schedule(blocks);
            dumpLife(blocks, nodes, "life-extension", c, d);
            commands(nodes, a, pool, "life-extension");
            report(blocks, a, "stor-a", new long[] {1, 0, c, 10, 1001}, 12);
            dumpLife(blocks, nodes, "life-discarded", c, d);
            commands(nodes, a, pool, "life-discarded");
            Thread.sleep(800);
            schedule(blocks);
            dumpLife(blocks, nodes, "life-left", c, d);
            report(blocks, a, "stor-a", new long[] {3, 0, c, 10, 1001, d, 8, 2000, stray, 1, 1}, 13);
            schedule(blocks);
            dumpLife(blocks, nodes, "life-invalidate", c, d);
            commands(nodes, a, pool, "life-invalidate");
            schedule(blocks);
            commands(nodes, a, pool, "life-pending");
            Thread.sleep(1500);
            blocks.processPendingReconstructions();
            schedule(blocks);
            commands(nodes, a, pool, "life-retry");
            report(blocks, cNode, "stor-c", new long[] {1, 0, d, 1, 2000}, 14);
            dumpLife(blocks, nodes, "life-mismatch", c, d);
            report(blocks, b, "stor-b", new long[] {1, 0, d, 8, 2000}, 15);
            dumpLife(blocks, nodes, "life-held", c, d);
            nn.getRpcServer().errorReport(b, DatanodeProtocol.FATAL_DISK_ERROR, "fatal-b");
            schedule(blocks);
            dumpLife(blocks, nodes, "life-fatal", c, d);
            commands(nodes, a, pool, "life-fatal");
            nodes.registerDatanode(b);
            dumpLife(blocks, nodes, "life-revive", c, d);
            report(blocks, b, "stor-b", new long[] {1, 0, d, 8, 2000}, 16);
            dumpLife(blocks, nodes, "life-reregister", c, d);
            deleted(blocks, a, "stor-a", c, 10, 1001);
            schedule(blocks);
            dumpLife(blocks, nodes, "life-stays-off", c, d);
            nodes.registerDatanode(x);
            report(blocks, x, "stor-x", new long[] {1, 0, c, 10, 1001}, 17);
            java.lang.reflect.Field expireField = DatanodeManager.class.getDeclaredField("heartbeatExpireInterval");
            expireField.setAccessible(true);
            long expireMs = expireField.getLong(nodes);
            Thread.sleep(expireMs + 200L);
            refresh(nodes, a, pool);
            refresh(nodes, b, pool);
            refresh(nodes, cNode, pool);
            nodes.getHeartbeatManager().restartHeartbeatStopWatch();
            nodes.getHeartbeatManager().heartbeatCheck();
            dumpLife(blocks, nodes, "life-expire", c, d);
            DatanodeDescriptor expired = nodes.getDatanode(x);
            String alive = expired == null ? "absent" : Boolean.toString(expired.isAlive());
            System.out.println("STATE life-expire node dn-x alive=" + alive);
        } finally {
            nn.stop();
        }
    }

    /** The two reports reviewers named: re-register during safe mode, and a received copy. */
    private static void gaps(Path root) throws Exception {
        final long again = 1073741840L;
        Path againDir = root.resolve("gap-reg");
        SeedBlocks.seedSingle(againDir, again, 12, 4000, (short) 1);
        HdfsConfiguration againConf = conf(againDir, 18220, 19980);
        againConf.setLong("dfs.namenode.safemode.extension", 5000L);
        againConf.setLong("dfs.namenode.safemode.recheck.interval", 5000L);
        NameNode againNn = new NameNode(againConf);
        try {
            BlockManager blocks = againNn.getNamesystem().getBlockManager();
            DatanodeManager nodes = blocks.getDatanodeManager();
            StorageInfo info = againNn.getNamesystem().getFSImage().getStorage();
            DatanodeRegistration a = registration("dn-a", 50210, info);
            nodes.registerDatanode(a);
            refresh(nodes, a, againNn.getNamesystem().getBlockPoolId());
            report(blocks, a, "stor-a", new long[] {1, 0, again, 12, 4000}, 21);
            againNn.getRpcServer().errorReport(a, DatanodeProtocol.FATAL_DISK_ERROR, "gap-fatal");
            nodes.registerDatanode(a);
            report(blocks, a, "stor-a", new long[] {1, 0, again, 12, 4000}, 22);
            System.out.println(
                "STATE gap-reregister safemode=" + blocks.isInSafeMode()
                    + " under=" + blocks.numOfUnderReplicatedBlocks()
                    + " excess=" + blocks.getExcessBlocksCount());
            printBlock(blocks, "gap-reregister", again);
            printNode(nodes, "gap-reregister", "dn-a");
        } finally {
            againNn.stop();
        }

        final long copy = 1073741841L;
        Path copyDir = root.resolve("gap-recv");
        SeedBlocks.seedSingle(copyDir, copy, 16, 5000, (short) 3);
        HdfsConfiguration copyConf = conf(copyDir, 18320, 19990);
        copyConf.setLong("dfs.namenode.safemode.extension", 0L);
        NameNode copyNn = new NameNode(copyConf);
        try {
            FSNamesystem names = copyNn.getNamesystem();
            BlockManager blocks = names.getBlockManager();
            DatanodeManager nodes = blocks.getDatanodeManager();
            String pool = names.getBlockPoolId();
            StorageInfo info = names.getFSImage().getStorage();
            DatanodeRegistration a = registration("dn-a", 50310, info);
            DatanodeRegistration b = registration("dn-b", 50311, info);
            DatanodeRegistration cNode = registration("dn-c", 50312, info);
            nodes.registerDatanode(a);
            nodes.registerDatanode(b);
            refresh(nodes, a, pool);
            refresh(nodes, b, pool);
            report(blocks, a, "stor-a", new long[] {1, 0, copy, 16, 5000}, 31);
            waitUntil(blocks, false);
            schedule(blocks);
            commands(nodes, a, pool, "gap-armed");
            received(blocks, b, "stor-b", copy, 16, 5000);
            nodes.registerDatanode(cNode);
            refresh(nodes, cNode, pool);
            schedule(blocks);
            System.out.println(
                "STATE gap-received safemode=" + blocks.isInSafeMode()
                    + " under=" + blocks.numOfUnderReplicatedBlocks()
                    + " excess=" + blocks.getExcessBlocksCount());
            printBlock(blocks, "gap-received", copy);
            printNode(nodes, "gap-received", "dn-a");
            printNode(nodes, "gap-received", "dn-b");
            printNode(nodes, "gap-received", "dn-c");
            commands(nodes, a, pool, "gap-received");
        } finally {
            copyNn.stop();
        }
    }

    /**
     * One seeded sequence, three seeds. Same events on the Java NameNode and,
     * via the EVENT lines, on the Rust block manager. Timeouts stay short.
     */
    private static void randomWalk(Path root) throws Exception {
        int steps = 0;
        for (int seed : new int[] {1, 7, 42}) {
            steps += randomSeed(root, seed);
        }
        System.out.println("random steps=" + steps);
    }

    private static int randomSeed(Path root, int seed) throws Exception {
        Path dir = root.resolve("rand-" + seed);
        SeedBlocks.seedMany(dir);
        HdfsConfiguration conf = conf(dir, 18420 + seed, 20100 + seed);
        conf.setLong("dfs.namenode.safemode.extension", 200L);
        conf.setLong("dfs.namenode.safemode.recheck.interval", 200L);
        conf.set("dfs.heartbeat.interval", "0s");
        conf.setInt("dfs.namenode.heartbeat.recheck-interval", 200);
        conf.setInt("dfs.namenode.reconstruction.pending.timeout-sec", 1);
        NameNode nn = new NameNode(conf);
        int steps = 0;
        try {
            FSNamesystem names = nn.getNamesystem();
            BlockManager blocks = names.getBlockManager();
            DatanodeManager nodes = blocks.getDatanodeManager();
            String pool = names.getBlockPoolId();
            StorageInfo info = names.getFSImage().getStorage();
            DatanodeRegistration[] regs = new DatanodeRegistration[4];
            for (int i = 0; i < 4; i++) {
                regs[i] = registration("dn-" + i, 50410 + seed * 10 + i, info);
            }
            long rng = seed & 0xffffffffL;
            java.util.function.LongSupplier next = new java.util.function.LongSupplier() {
                long state = rng;
                @Override public long getAsLong() {
                    state = (state * 1664525L + 1013904223L) & 0xffffffffL;
                    return state;
                }
            };
            for (int i = 0; i < 4; i++) {
                event(nodes, "register dn-" + i);
                nodes.registerDatanode(regs[i]);
                refresh(nodes, regs[i], pool);
                steps += dumpRand(blocks, nodes, seed, steps);
            }
            event(nodes, "report dn-0 all");
            report(blocks, regs[0], "stor-0", manyLongs(0, 30, false), 40 + seed);
            steps += dumpRand(blocks, nodes, seed, steps);
            int subset = (int) (next.getAsLong() % 10) + 1;
            event(nodes, "report dn-0 subset " + subset);
            report(blocks, regs[0], "stor-0", manyLongs(0, subset, false), 50 + seed);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "advance 800");
            Thread.sleep(800);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "schedule");
            schedule(blocks);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "error dn-0 3");
            nn.getRpcServer().errorReport(regs[0], DatanodeProtocol.FATAL_DISK_ERROR, "rand-fatal");
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "register dn-0");
            nodes.registerDatanode(regs[0]);
            refresh(nodes, regs[0], pool);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "report dn-0 restored " + subset);
            report(blocks, regs[0], "stor-0", manyLongs(0, subset, false), 60 + seed);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "received dn-1 2");
            received(blocks, regs[1], "stor-1", 1073742002L, 102, 7002);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "schedule");
            schedule(blocks);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "deleted dn-0 0");
            deleted(blocks, regs[0], "stor-0", 1073742000L, 100, 7000);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "error dn-2 3");
            nn.getRpcServer().errorReport(regs[2], DatanodeProtocol.FATAL_DISK_ERROR, "rand-2");
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "register dn-2");
            nodes.registerDatanode(regs[2]);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "report dn-2 block1");
            report(blocks, regs[2], "stor-2", manyLongs(1, 1, false), 70 + seed);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "report dn-3 bad-block1");
            report(blocks, regs[3], "stor-3", manyLongs(1, 1, true), 80 + seed);
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "advance-expire 600");
            Thread.sleep(600);
            for (int i = 0; i < 3; i++) {
                refresh(nodes, regs[i], pool);
            }
            nodes.getHeartbeatManager().restartHeartbeatStopWatch();
            nodes.getHeartbeatManager().heartbeatCheck();
            steps += dumpRand(blocks, nodes, seed, steps);
            event(nodes, "advance-pending 1500");
            Thread.sleep(1500);
            blocks.processPendingReconstructions();
            schedule(blocks);
            steps += dumpRand(blocks, nodes, seed, steps);
            // The subset size is consumed so two seeds differ; keep it in the log.
            System.out.println("EVENT seed " + seed + " subset " + subset);
        } finally {
            nn.stop();
        }
        return steps;
    }

    private static void event(DatanodeManager ignored, String text) {
        System.out.println("EVENT " + text);
    }

    private static int dumpRand(BlockManager blocks, DatanodeManager nodes, int seed, int step) {
        String tag = "s" + seed + " n" + step;
        System.out.println("STATE " + tag + " safemode=" + blocks.isInSafeMode());
        for (int i = 0; i < 30; i++) {
            printBlock(blocks, tag, 1073742000L + i);
        }
        for (int i = 0; i < 4; i++) {
            printNode(nodes, tag, "dn-" + i);
        }
        return 1;
    }

    private static long[] manyLongs(int from, int count, boolean badLength) {
        long[] values = new long[2 + count * 3];
        values[0] = count;
        values[1] = 0;
        for (int i = 0; i < count; i++) {
            int id = from + i;
            values[2 + i * 3] = 1073742000L + id;
            values[3 + i * 3] = (badLength ? 1 : 100 + id);
            values[4 + i * 3] = 7000L + id;
        }
        return values;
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

    private static void received(
            BlockManager blocks, DatanodeRegistration reg, String storage, long id, long bytes, long stamp)
            throws IOException {
        ReceivedDeletedBlockInfo info = new ReceivedDeletedBlockInfo(
            new Block(id, bytes, stamp),
            ReceivedDeletedBlockInfo.BlockStatus.RECEIVED_BLOCK,
            "");
        blocks.processIncrementalBlockReport(
            reg, new StorageReceivedDeletedBlocks(new DatanodeStorage(storage), new ReceivedDeletedBlockInfo[] {info}));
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
            boolean registered = printCommands(step, reg.getDatanodeUuid(), cmds);
            if (registered) {
                break;
            }
        }
        if (!any) {
            System.out.println("STATE " + step + " cmd " + reg.getDatanodeUuid() + " none");
        }
    }

    private static boolean printCommands(String step, String uuid, DatanodeCommand[] cmds) {
        boolean register = false;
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
            } else if (cmd.getAction() == DatanodeProtocol.DNA_REGISTER) {
                register = true;
                System.out.println("STATE " + step + " cmd " + uuid + " 4 register");
            } else {
                System.out.println(
                    "STATE " + step + " cmd " + uuid + " " + cmd.getAction() + " other");
            }
        }
        return register;
    }

    private static void dumpLife(
            BlockManager blocks, DatanodeManager nodes, String step, long c, long d) {
        System.out.println(
            "STATE " + step + " safemode=" + blocks.isInSafeMode()
                + " under=" + blocks.numOfUnderReplicatedBlocks()
                + " excess=" + blocks.getExcessBlocksCount());
        for (long id : new long[] {c, d}) {
            printBlock(blocks, step, id);
        }
        for (String uuid : new String[] {"dn-a", "dn-b", "dn-c"}) {
            printNode(nodes, step, uuid);
        }
    }

    private static void dump(BlockManager blocks, DatanodeManager nodes, String step) {
        System.out.println(
            "STATE " + step + " safemode=" + blocks.isInSafeMode()
                + " under=" + blocks.numOfUnderReplicatedBlocks()
                + " excess=" + blocks.getExcessBlocksCount());
        for (long id : new long[] {A, B}) {
            printBlock(blocks, step, id);
        }
        for (String uuid : new String[] {"dn-a", "dn-b", "dn-c"}) {
            printNode(nodes, step, uuid);
        }
    }

    private static void printBlock(BlockManager blocks, String step, long id) {
        BlockInfo stored = blocks.getStoredBlock(new Block(id));
        if (stored == null) {
            System.out.println("STATE " + step + " block " + id + " missing");
            return;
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

    private static void printNode(DatanodeManager nodes, String step, String uuid) {
        DatanodeDescriptor node = nodes.getDatanode(uuid);
        String alive = node == null ? "absent" : Boolean.toString(node.isAlive());
        System.out.println("STATE " + step + " node " + uuid + " alive=" + alive);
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
