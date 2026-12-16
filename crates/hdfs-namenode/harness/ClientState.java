package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.fs.FsServerDefaults;
import org.apache.hadoop.hdfs.AddBlockFlag;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.DatanodeID;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.DirectoryListing;
import org.apache.hadoop.hdfs.protocol.ExtendedBlock;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.protocol.HdfsFileStatus;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction;
import org.apache.hadoop.hdfs.security.token.block.ExportedBlockKeys;
import org.apache.hadoop.hdfs.server.blockmanagement.BlockManager;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeDescriptor;
import org.apache.hadoop.hdfs.server.blockmanagement.DatanodeManager;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.common.StorageInfo;
import org.apache.hadoop.hdfs.server.datanode.DataNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.DatanodeRegistration;
import org.apache.hadoop.hdfs.server.protocol.DatanodeStorage;
import org.apache.hadoop.hdfs.server.protocol.StorageReport;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.util.VersionInfo;

/**
 * One local NameNode. Prints client-protocol state. The Rust namesystem must
 * print the same lines. Does not dial the live cluster and does not run the
 * hdfs CLI.
 */
public final class ClientState {
    private ClientState() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: ClientState <work-dir>");
        }
        Path root = Path.of(args[0]);
        Files.createDirectories(root);
        Path dir = root.resolve("nn");
        HdfsConfiguration conf = conf(dir);
        NameNode.format(conf);
        NameNode nn = new NameNode(conf);
        try {
            run(nn);
        } finally {
            nn.stop();
        }
    }

    private static void run(NameNode nn) throws Exception {
        FSNamesystem names = nn.getNamesystem();
        names.getLeaseManager().setLeasePeriod(500L, 1000L);
        FsServerDefaults defaults = names.getServerDefaults();
        System.out.println(
            "STATE defaults repl=" + defaults.getReplication()
                + " block=" + defaults.getBlockSize()
                + " checksum=" + defaults.getBytesPerChecksum());
        DatanodeManager nodes = names.getBlockManager().getDatanodeManager();
        StorageInfo info = names.getFSImage().getStorage();
        DatanodeRegistration reg = registration("dn-a", 50710, info);
        nodes.registerDatanode(reg);
        String pool = names.getBlockPoolId();
        StorageReport report = new StorageReport(
            new DatanodeStorage("stor-a"), false, 1_000_000_000L, 10, 999_999_990L, 10, 1);
        nodes.handleHeartbeat(
            reg, new StorageReport[] {report}, pool, 0, 0, 0, 1, 0, null,
            org.apache.hadoop.hdfs.server.protocol.SlowPeerReports.EMPTY_REPORT,
            org.apache.hadoop.hdfs.server.protocol.SlowDiskReports.EMPTY_REPORT);
        printDns(names);
        long[] stats = names.getStats();
        System.out.println(
            "STATE stats cap=" + stats[0] + " used=" + stats[1] + " rem=" + stats[2]);
        System.out.println(
            "STATE fsstats cap=" + stats[0] + " used=" + stats[1] + " rem=" + stats[2]);
        System.out.println("STATE safemode " + names.setSafeMode(SafeModeAction.SAFEMODE_GET));
        System.out.println("STATE safemode-enter " + names.setSafeMode(SafeModeAction.SAFEMODE_ENTER));
        System.out.println("STATE safemode-leave " + names.setSafeMode(SafeModeAction.SAFEMODE_LEAVE));
        PermissionStatus dirPerm = perm((short) 0755);
        names.mkdirs("/data", dirPerm, true);
        printInfo(names, "/data");
        printList(names, "/");
        PermissionStatus filePerm = perm((short) 0644);
        HdfsFileStatus created = names.startFile(
            "/data/a", filePerm, "client", "chip",
            EnumSet.of(CreateFlag.CREATE),
            false, (short) 1, defaults.getBlockSize(),
            new org.apache.hadoop.crypto.CryptoProtocolVersion[0],
            null, null, false);
        LocatedBlock added = names.getAdditionalBlock(
            "/data/a", created.getFileId(), "client", null,
            new DatanodeInfo[0], null, EnumSet.noneOf(AddBlockFlag.class));
        System.out.println(
            "STATE add /data/a id=" + added.getBlock().getBlockId()
                + " stamp=" + added.getBlock().getGenerationStamp()
                + " targets=" + uuids(added));
        printLocs(names, "/data/a");
        names.renewLease("client");
        System.out.println("STATE renew client /data/a");
        // fsync keeps the open file. The length stays 0 until complete.
        names.fsync("/data/a", created.getFileId(), "client", 0L);
        LocatedBlock piped = nn.getRpcServer().updateBlockForPipeline(added.getBlock(), "client");
        System.out.println(
            "STATE pipeline /data/a id=" + piped.getBlock().getBlockId()
                + " stamp=" + piped.getBlock().getGenerationStamp());
        names.updatePipeline(
            "client", added.getBlock(), piped.getBlock(),
            added.getLocations(), added.getStorageIDs(), true);
        org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo received =
            new org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo(
                new Block(piped.getBlock().getBlockId(), 5, piped.getBlock().getGenerationStamp()),
                org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo.BlockStatus.RECEIVED_BLOCK,
                "");
        names.getBlockManager().processIncrementalBlockReport(
            reg,
            new org.apache.hadoop.hdfs.server.protocol.StorageReceivedDeletedBlocks(
                new DatanodeStorage("stor-a"),
                new org.apache.hadoop.hdfs.server.protocol.ReceivedDeletedBlockInfo[] {received}));
        ExtendedBlock last = new ExtendedBlock(piped.getBlock());
        last.setNumBytes(5);
        names.completeFile("/data/a", "client", last, created.getFileId());
        printInfo(names, "/data/a");
        names.setPermission("/data/a", new FsPermission((short) 0777));
        names.setOwner("/data/a", "alice", "staff");
        names.setTimes("/data/a", 10L, 11L);
        printInfo(names, "/data/a");
        HdfsFileStatus second = names.startFile(
            "/data/b", filePerm, "client", "chip",
            EnumSet.of(CreateFlag.CREATE),
            false, (short) 1, defaults.getBlockSize(),
            new org.apache.hadoop.crypto.CryptoProtocolVersion[0],
            null, null, false);
        LocatedBlock drop = names.getAdditionalBlock(
            "/data/b", second.getFileId(), "client", null,
            new DatanodeInfo[0], null, EnumSet.noneOf(AddBlockFlag.class));
        names.abandonBlock(drop.getBlock(), second.getFileId(), "/data/b", "client");
        printInfo(names, "/data/b");
        names.renameTo("/data/b", "/data/c", false);
        printInfo(names, "/data/c");
        HdfsFileStatus keep = names.startFile(
            "/data/keep", filePerm, "client", "chip",
            EnumSet.of(CreateFlag.CREATE),
            false, (short) 1, defaults.getBlockSize(),
            new org.apache.hadoop.crypto.CryptoProtocolVersion[0],
            null, null, false);
        names.completeFile("/data/keep", "client", null, keep.getFileId());
        names.renameTo("/data/c", "/data/keep", false, org.apache.hadoop.fs.Options.Rename.OVERWRITE);
        printInfo(names, "/data/keep");
        names.delete("/data/keep", false, false);
        printInfo(names, "/data/keep");
        HdfsFileStatus open = names.startFile(
            "/data/e", filePerm, "client", "chip",
            EnumSet.of(CreateFlag.CREATE),
            false, (short) 1, defaults.getBlockSize(),
            new org.apache.hadoop.crypto.CryptoProtocolVersion[0],
            null, null, false);
        names.getAdditionalBlock(
            "/data/e", open.getFileId(), "client", null,
            new DatanodeInfo[0], null, EnumSet.noneOf(AddBlockFlag.class));
        Thread.sleep(600);
        names.recoverLease("/data/e", "other", "chip");
        printInfo(names, "/data/e");
    }

    private static void printInfo(FSNamesystem names, String path) throws IOException {
        HdfsFileStatus status = names.getFileInfo(path, false, false, false);
        if (status == null) {
            System.out.println("STATE info " + path + " missing");
            return;
        }
        String kind = status.isDirectory() ? "dir" : "file";
        String lease = "";
        String blocks = "";
        if (!status.isDirectory()) {
            INodeFile file = names.getFSDirectory().getINode(path).asFile();
            if (file.getFileUnderConstructionFeature() != null) {
                lease = file.getFileUnderConstructionFeature().getClientName();
            }
            List<String> ids = new ArrayList<>();
            for (org.apache.hadoop.hdfs.server.blockmanagement.BlockInfo block : file.getBlocks()) {
                ids.add(Long.toString(block.getBlockId()));
            }
            blocks = String.join(",", ids);
        }
        System.out.println(
            "STATE info " + path
                + " kind=" + kind
                + " len=" + status.getLen()
                + " repl=" + status.getReplication()
                + " mode=" + status.getPermission().toShort()
                + " owner=" + status.getOwner()
                + " group=" + status.getGroup()
                + " uc=" + (lease.length() > 0)
                + " lease=" + lease
                + " blocks=" + blocks);
    }

    private static void printList(FSNamesystem names, String path) throws IOException {
        DirectoryListing listing = names.getListing(path, HdfsFileStatus.EMPTY_NAME, false);
        List<String> namesOut = new ArrayList<>();
        if (listing != null) {
            for (HdfsFileStatus child : listing.getPartialListing()) {
                namesOut.add(child.getLocalName());
            }
        }
        Collections.sort(namesOut);
        System.out.println("STATE list " + path + " " + String.join(",", namesOut));
    }

    private static void printLocs(FSNamesystem names, String path) throws IOException {
        LocatedBlocks located = names.getBlockLocations("chip", path, 0, Long.MAX_VALUE);
        if (located == null) {
            return;
        }
        for (LocatedBlock block : located.getLocatedBlocks()) {
            System.out.println(
                "STATE locs " + path
                    + " id=" + block.getBlock().getBlockId()
                    + " off=" + block.getStartOffset()
                    + " len=" + block.getBlockSize()
                    + " stamp=" + block.getBlock().getGenerationStamp()
                    + " dns=" + uuids(block));
        }
    }

    private static void printDns(FSNamesystem names) throws IOException {
        List<String> live = new ArrayList<>();
        for (DatanodeInfo node : names.getBlockManager().getDatanodeManager()
            .getDatanodeListForReport(HdfsConstants.DatanodeReportType.LIVE)) {
            live.add(node.getDatanodeUuid());
        }
        Collections.sort(live);
        System.out.println("STATE dns " + String.join(",", live));
    }

    private static String uuids(LocatedBlock block) {
        List<String> ids = new ArrayList<>();
        for (DatanodeInfo node : block.getLocations()) {
            ids.add(node.getDatanodeUuid());
        }
        Collections.sort(ids);
        return String.join(",", ids);
    }

    private static PermissionStatus perm(short mode) {
        return new PermissionStatus("hdfs", "supergroup", new FsPermission(mode));
    }

    private static DatanodeRegistration registration(String uuid, int xfer, StorageInfo nn) {
        DatanodeID id = new DatanodeID("127.0.0.1", uuid, uuid, xfer, 50075, 50020, 0);
        StorageInfo info = new StorageInfo(
            DataNodeLayoutVersion.getCurrentLayoutVersion(),
            nn.getNamespaceID(),
            nn.getClusterID(),
            nn.getCTime(),
            HdfsServerConstants.NodeType.DATA_NODE);
        return new DatanodeRegistration(
            id, info, ExportedBlockKeys.DUMMY_KEYS, VersionInfo.getVersion());
    }

    private static HdfsConfiguration conf(Path nameDir) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        String uri = nameDir.toUri().toString();
        conf.set("dfs.namenode.name.dir", uri);
        conf.set("dfs.namenode.edits.dir", uri);
        conf.set("dfs.namenode.rpc-address", "127.0.0.1:18120");
        conf.set("dfs.namenode.servicerpc-address", "127.0.0.1:18121");
        conf.set("dfs.namenode.lifeline.rpc-address", "127.0.0.1:18122");
        conf.set("dfs.namenode.http-address", "127.0.0.1:18170");
        conf.setBoolean("dfs.image.compress", false);
        conf.setBoolean("dfs.namenode.edits.asynclogging", false);
        conf.set("hadoop.security.authentication", "simple");
        conf.setBoolean("dfs.namenode.datanode.registration.ip-hostname-check", false);
        conf.set("dfs.namenode.safemode.threshold-pct", "0");
        conf.setInt("dfs.namenode.safemode.extension", 0);
        conf.setInt("dfs.namenode.safemode.min.datanodes", 0);
        conf.setInt("dfs.namenode.redundancy.interval.seconds", 3600);
        conf.setLong("dfs.namenode.lease-hard-limit-sec", 1L);
        conf.set("hadoop.tmp.dir", nameDir.getParent().toString());
        return conf;
    }
}
