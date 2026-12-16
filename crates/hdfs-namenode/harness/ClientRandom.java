package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.AddBlockFlag;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.protocol.HdfsFileStatus;
import org.apache.hadoop.hdfs.security.token.block.ExportedBlockKeys;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockInfo;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.common.StorageInfo;
import org.apache.hadoop.hdfs.server.datanode.DataNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo;
import org.apache.hadoop.hdfs.server.protocol.SlowDiskReports;
import org.apache.hadoop.hdfs.server.protocol.SlowPeerReports;
import org.apache.hadoop.hdfs.server.protocol.StorageReceivedDeletedBlocks;
import org.apache.hadoop.hdfs.server.protocol.StorageReport;
import org.apache.hadoop.hdfs.util.RwLockMode;
import org.apache.hadoop.util.VersionInfo;

/**
 * Twenty seeded client sequences on one local NameNode. The Rust namesystem
 * prints the same lines. Does not dial the live cluster and does not run the
 * hdfs CLI.
 *
 * <p>Upstream cases not replayed here are cited on the Rust test
 * {@code client_random_matches_java}.
 */
public final class ClientRandom {
    private static final long SOFT_MS = 4_000L;
    private static final long HARD_MS = 30_000L;

    private final FSNamesystem names;
    private final DatanodeRegistration dn;
    private final TreeMap<String, Integer> coverage = new TreeMap<>();
    private final TreeSet<String> seen = new TreeSet<>();
    private final java.util.HashMap<String, Long> fileIds = new java.util.HashMap<>();
    private final java.util.HashMap<String, ExtendedBlock> blocks = new java.util.HashMap<>();
    private int seed;
    private int step;
    private int steps;

    private ClientRandom(NameNode nn, DatanodeRegistration dn) {
        this.names = nn.getNamesystem();
        this.dn = dn;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: ClientRandom <work-dir>");
        }
        Path root = Path.of(args[0]);
        Files.createDirectories(root);
        Path dir = root.resolve("nn");
        HdfsConfiguration conf = conf(dir);
        NameNode.format(conf);
        NameNode nn = new NameNode(conf);
        try {
            FSNamesystem names = nn.getNamesystem();
            names.getLeaseManager().setLeasePeriod(SOFT_MS, HARD_MS);
            DatanodeRegistration dn = registration(
                "dn-a", 50710, names.getFSImage().getStorage());
            names.getBlockManager().getDatanodeManager().registerDatanode(dn);
            String pool = names.getBlockPoolId();
            StorageReport report = new StorageReport(
                new DatanodeStorage("stor-a"), false,
                200_000_000_000L, 10L, 200_000_000_000L, 10L, 1L);
            names.getBlockManager().getDatanodeManager().handleHeartbeat(
                dn, new StorageReport[] {report}, pool, 0L, 0L, 0, 1, 0, null,
                SlowPeerReports.EMPTY_REPORT, SlowDiskReports.EMPTY_REPORT);
            ClientRandom walk = new ClientRandom(nn, dn);
            for (int seed = 1; seed <= 20; seed++) {
                walk.play(seed);
            }
            for (Map.Entry<String, Integer> entry : walk.coverage.entrySet()) {
                System.out.println("client coverage " + entry.getKey() + "=" + entry.getValue());
            }
            System.out.println("client steps=" + walk.steps);
        } finally {
            nn.stop();
        }
    }

    private void play(int seed) throws Exception {
        this.seed = seed;
        String base = "/s" + seed;
        String closed = base + "/closed";
        String held = base + "/held";
        String m1 = base + "/m1";
        String m2 = base + "/m2";
        String other = base + "/other";
        String ren = base + "/ren";
        String ren2 = base + "/ren2";
        String del = base + "/del";
        String rec = base + "/rec";
        String soft = base + "/soft";
        String dead = base + "/dead";
        long[] rng = new long[] {seed & 0xffffffffL};

        mkdir(base);
        open(closed, "c0", false, "create");
        finish(closed, "c0", "complete");
        open(closed, "c0", false, "create-exists");
        open(closed, "c0", true, "create-overwrite");
        finish(closed, "c0", "complete");
        open(held, "c0", false, "create");
        allocate(held, "c0", "addblock");
        drop(held, "c0", "abandon");
        allocate(held, "c0", "addblock");
        finish(held, "c0", "complete-early");
        receive(held);
        finish(held, "c0", "complete");
        open(m1, "c0", false, "multi-file");
        open(m2, "c0", false, "multi-file");
        open(other, "c1", false, "multi-client");
        renew("c0");
        open(ren, "c0", false, "create");
        move(ren, ren2);
        open(ren, "c0", false, "create");
        open(del, "c0", false, "create");
        remove(del);
        open(rec, "c0", false, "create");
        allocate(rec, "c0", "addblock");
        recover(rec, "c1");
        open(soft, "c0", false, "create");
        open(soft, "c1", false, "second-writer", "soft-before", "hard-before");
        advance(1_000L, "soft-inside");
        advance(4_000L, "soft-past", "hard-inside");
        open(soft, "c1", false, "second-writer");
        renew("c0");
        renew("c1");
        open(dead, "dead", false, "create");
        advance(20_000L, "advance");
        renew("c0");
        renew("c1");
        advance(15_000L, "hard-past");
        expire();
        for (int i = 0; i < 8; i++) {
            long roll = lcg(rng) % 3;
            if (roll == 0) {
                String path = base + "/x" + i;
                open(path, "c0", false, "rand-create");
                finish(path, "c0", "complete");
            } else if (roll == 1) {
                open(closed, "c0", true, "rand-overwrite");
                finish(closed, "c0", "complete");
            } else {
                renew("c0");
            }
        }
    }

    private void mkdir(String path) throws IOException {
        names.mkdirs(path, perm((short) 0755), true);
        seen.add(path);
        record("mkdir", path, "ok");
    }

    private void open(String path, String client, boolean overwrite, String kind, String... extra)
        throws IOException {
        String code = "ok";
        try {
            EnumSet<CreateFlag> flags = overwrite
                ? EnumSet.of(CreateFlag.CREATE, CreateFlag.OVERWRITE)
                : EnumSet.of(CreateFlag.CREATE);
            HdfsFileStatus status = names.startFile(
                path, perm((short) 0644), client, "chip", flags, false, (short) 1,
                134_217_728L, new org.apache.hadoop.crypto.CryptoProtocolVersion[0],
                null, null, false);
            fileIds.put(path, status.getFileId());
            blocks.remove(path);
        } catch (IOException err) {
            code = codeOf(err);
        }
        seen.add(path);
        record(kind, path + " " + client, code, extra);
    }

    private void allocate(String path, String client, String kind) throws IOException {
        String code = "ok";
        try {
            var added = names.getAdditionalBlock(
                path, fileIds.get(path), client, null, new DatanodeInfo[0], null,
                EnumSet.noneOf(AddBlockFlag.class));
            blocks.put(path, new ExtendedBlock(added.getBlock()));
        } catch (IOException err) {
            code = codeOf(err);
        }
        record(kind, path, code);
    }

    private void drop(String path, String client, String kind) throws IOException {
        String code = "ok";
        try {
            names.abandonBlock(blocks.get(path), fileIds.get(path), path, client);
            blocks.remove(path);
        } catch (IOException err) {
            code = codeOf(err);
        }
        record(kind, path, code);
    }

    private void finish(String path, String client, String kind) throws IOException {
        String code = "ok";
        try {
            ExtendedBlock last = null;
            if (blocks.containsKey(path)) {
                last = new ExtendedBlock(blocks.get(path));
                last.setNumBytes(5);
            }
            boolean closed = names.completeFile(path, client, last, fileIds.get(path));
            code = closed ? "ok" : "early";
            if (closed) {
                blocks.remove(path);
            }
        } catch (IOException err) {
            code = codeOf(err);
        }
        record(kind, path, code);
    }

    private void receive(String path) throws IOException {
        ExtendedBlock block = blocks.get(path);
        if (block == null) {
            record("received", path, "err:missing");
            return;
        }
        ReceivedDeletedBlockInfo received = new ReceivedDeletedBlockInfo(
            new Block(block.getBlockId(), 5, block.getGenerationStamp()),
            ReceivedDeletedBlockInfo.BlockStatus.RECEIVED_BLOCK, "");
        names.getBlockManager().processIncrementalBlockReport(
            dn, new StorageReceivedDeletedBlocks(
                new DatanodeStorage("stor-a"),
                new ReceivedDeletedBlockInfo[] {received}));
        record("received", path, "ok");
    }

    private void renew(String client) throws IOException {
        String code = "ok";
        try {
            names.renewLease(client);
        } catch (IOException err) {
            code = codeOf(err);
        }
        record("renew", client, code);
    }

    private void move(String src, String dst) throws IOException {
        String code = "ok";
        try {
            names.renameTo(src, dst, false);
            fileIds.put(dst, fileIds.remove(src));
            if (blocks.containsKey(src)) {
                blocks.put(dst, blocks.remove(src));
            }
        } catch (IOException err) {
            code = codeOf(err);
        }
        seen.add(dst);
        record("rename-open", src + " " + dst, code);
    }

    private void remove(String path) throws IOException {
        String code = "ok";
        try {
            names.delete(path, false, false);
            fileIds.remove(path);
            blocks.remove(path);
        } catch (IOException err) {
            code = codeOf(err);
        }
        record("delete-open", path, code);
    }

    private void recover(String path, String client) throws IOException {
        String code;
        try {
            boolean closed = names.recoverLease(path, client, "chip");
            code = closed ? "closed" : "open";
        } catch (IOException err) {
            code = codeOf(err);
        }
        record("recover", path + " " + client, code);
    }

    private void advance(long ms, String kind, String... extra) throws Exception {
        Field leasesField = LeaseManager.class.getDeclaredField("leases");
        leasesField.setAccessible(true);
        Map<?, ?> leases = (Map<?, ?>) leasesField.get(names.getLeaseManager());
        Field last = null;
        for (Object lease : leases.values()) {
            if (last == null) {
                last = lease.getClass().getDeclaredField("lastUpdate");
                last.setAccessible(true);
            }
            last.setLong(lease, last.getLong(lease) - ms);
        }
        record(kind, Long.toString(ms), "ok", extra);
    }

    private void expire() throws IOException {
        names.writeLock(RwLockMode.GLOBAL);
        try {
            names.getLeaseManager().runLeaseChecks();
        } finally {
            names.writeUnlock(RwLockMode.GLOBAL, "client-random");
        }
        record("client-death", "dead", "ok");
    }

    private void record(String kind, String detail, String code, String... extra) {
        step++;
        steps++;
        coverage.merge(kind, 1, Integer::sum);
        for (String name : extra) {
            coverage.merge(name, 1, Integer::sum);
        }
        System.out.println("EVENT " + seed + " " + step + " " + kind + " " + detail);
        System.out.println("RESULT " + seed + " " + step + " " + kind + " " + code);
        for (String path : seen) {
            System.out.println(line(path));
        }
    }

    private String line(String path) {
        String prefix = "STATE " + seed + " " + step + " " + path;
        try {
            HdfsFileStatus status = names.getFileInfo(path, false, false, false);
            if (status == null) {
                return prefix + " missing";
            }
            if (status.isDirectory()) {
                return prefix + " dir";
            }
            INodeFile file = names.getFSDirectory().getINode(path).asFile();
            String lease = "";
            if (file.getFileUnderConstructionFeature() != null) {
                lease = file.getFileUnderConstructionFeature().getClientName();
            }
            List<String> ids = new ArrayList<>();
            long len = 0;
            for (BlockInfo block : file.getBlocks()) {
                ids.add(block.getBlockId() + ":" + block.getNumBytes());
                len += block.getNumBytes();
            }
            return prefix
                + " uc=" + (lease.length() > 0)
                + " lease=" + lease
                + " len=" + len
                + " blocks=" + String.join(",", ids);
        } catch (IOException err) {
            return prefix + " err";
        }
    }

    private static String codeOf(IOException err) {
        String name = err.getClass().getSimpleName();
        if (name.contains("AlreadyExists")) {
            return "exists";
        }
        if (name.contains("AlreadyBeingCreated")) {
            return "held";
        }
        if (name.contains("RecoveryInProgress")) {
            return "progress";
        }
        String message = err.getMessage() == null ? "" : err.getMessage().replace('\n', ' ');
        if (message.length() > 120) {
            message = message.substring(0, 120);
        }
        return "err:" + name + ":" + message;
    }

    private static long lcg(long[] rng) {
        rng[0] = (rng[0] * 1664525L + 1013904223L) & 0xffffffffL;
        return rng[0];
    }

    private static PermissionStatus perm(short mode) {
        return new PermissionStatus("hdfs", "supergroup", new FsPermission(mode));
    }

    private static DatanodeRegistration registration(String uuid, int xfer, StorageInfo nn) {
        DatanodeID id = new DatanodeID("127.0.0.1", uuid, uuid, xfer, 50075, 50020, 0);
        StorageInfo info = new StorageInfo(
            DataNodeLayoutVersion.getCurrentLayoutVersion(),
            nn.getNamespaceID(), nn.getClusterID(), nn.getCTime(),
            HdfsServerConstants.NodeType.DATA_NODE);
        return new DatanodeRegistration(
            id, info, ExportedBlockKeys.DUMMY_KEYS, VersionInfo.getVersion());
    }

    private static HdfsConfiguration conf(Path nameDir) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        String uri = nameDir.toUri().toString();
        conf.set("dfs.namenode.name.dir", uri);
        conf.set("dfs.namenode.edits.dir", uri);
        conf.set("dfs.namenode.rpc-address", "127.0.0.1:18320");
        conf.set("dfs.namenode.servicerpc-address", "127.0.0.1:18321");
        conf.set("dfs.namenode.lifeline.rpc-address", "127.0.0.1:18322");
        conf.set("dfs.namenode.http-address", "127.0.0.1:18370");
        conf.setBoolean("dfs.image.compress", false);
        conf.setBoolean("dfs.namenode.edits.asynclogging", false);
        conf.set("hadoop.security.authentication", "simple");
        conf.setBoolean("dfs.namenode.datanode.registration.ip-hostname-check", false);
        conf.set("dfs.namenode.safemode.threshold-pct", "0");
        conf.setInt("dfs.namenode.safemode.extension", 0);
        conf.setInt("dfs.namenode.safemode.min.datanodes", 0);
        conf.setInt("dfs.namenode.redundancy.interval.seconds", 3600);
        conf.setLong("dfs.namenode.lease-recheck-interval-ms", 3_600_000L);
        conf.set("hadoop.tmp.dir", nameDir.getParent().toString());
        return conf;
    }
}
