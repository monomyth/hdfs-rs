package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Comparator;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.CacheDirectiveInfo;
import org.apache.hadoop.hdfs.protocol.CachePoolInfo;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.namenode.FSEditLogOp.OpInstanceCache;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.util.DataChecksum;

/**
 * One edit log that exercises every opcode this NameNode applies, then a
 * Java load of that log into a formatted image.
 */
public final class StateLog {
    private static final long T0 = 1_700_000_500_000L;

    private StateLog() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 2 && args[0].equals("edits")) {
            Files.write(Path.of(args[1]), edits());
            return;
        }
        if (args.length == 4 && args[0].equals("load")) {
            load(Path.of(args[1]), Path.of(args[2]), Path.of(args[3]));
            return;
        }
        throw new IllegalArgumentException("usage: StateLog edits <file> | load <edits> <name-dir> <image-out>");
    }

    static byte[] edits() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        OpInstanceCache cache = new OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 1;
        writer.writeOp(marker(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++, 16386, "/data"), -67);
        writer.writeOp(quota(cache, tx++, "/data", 100, 1000), -67);
        appendFields(buf, (byte) 11, tx++, fields("/data", 50L));
        appendFields(buf, (byte) 12, tx++, fields("/data", null));
        writer.writeOp(quotaType(cache, tx++, "/data"), -67);
        writer.writeOp(add(cache, tx++, 16387, "/data/file", 1073741825L, 0L, 2000L, (byte) 5), -67);
        writer.writeOp(genstampV2(cache, tx++, 2001L), -67);
        writer.writeOp(allocate(cache, tx++, 1073741826L), -67);
        writer.writeOp(addBlock(cache, tx++), -67);
        writer.writeOp(update(cache, tx++), -67);
        writer.writeOp(close(cache, tx++, "/data/file", blocks(8, 4)), -67);
        writer.writeOp(policy(cache, tx++, "/data/file", (byte) 7), -67);
        writer.writeOp(append(cache, tx++, "/data/file"), -67);
        writer.writeOp(reassign(cache, tx++), -67);
        writer.writeOp(close(cache, tx++, "/data/file", blocks(8, 4)), -67);
        writer.writeOp(replication(cache, tx++), -67);
        writer.writeOp(permissions(cache, tx++), -67);
        writer.writeOp(owner(cache, tx++), -67);
        writer.writeOp(times(cache, tx++), -67);
        writer.writeOp(add(cache, tx++, 16388, "/data/part", 1073741827L, 2L, 2002L, (byte) 0), -67);
        writer.writeOp(close(cache, tx++, "/data/part", new Block[] {new Block(1073741827L, 2L, 2002L)}), -67);
        writer.writeOp(concat(cache, tx++), -67);
        writer.writeOp(symlink(cache, tx++), -67);
        writer.writeOp(add(cache, tx++, 16390, "/data/old", 1073741828L, 1L, 2003L, (byte) 0), -67);
        writer.writeOp(close(cache, tx++, "/data/old", new Block[] {new Block(1073741828L, 1L, 2003L)}), -67);
        writer.writeOp(renameOld(cache, tx++), -67);
        writer.writeOp(rename(cache, tx++), -67);
        writer.writeOp(truncate(cache, tx++), -67);
        writer.writeOp(add(cache, tx++, 16391, "/data/gone", 1073741829L, 1L, 2004L, (byte) 0), -67);
        writer.writeOp(close(cache, tx++, "/data/gone", new Block[] {new Block(1073741829L, 1L, 2004L)}), -67);
        writer.writeOp(delete(cache, tx++), -67);
        writer.writeOp(addPool(cache, tx++, "keep", 1000L), -67);
        writer.writeOp(addDirective(cache, tx++, 1L, "/data", "keep", (short) 1), -67);
        writer.writeOp(addPool(cache, tx++, "temp", 10L), -67);
        writer.writeOp(addDirective(cache, tx++, 3L, "/data/final", "temp", (short) 1), -67);
        writer.writeOp(removeDirective(cache, tx++, 3L), -67);
        writer.writeOp(addPool(cache, tx++, "doomed", 10L), -67);
        writer.writeOp(addDirective(cache, tx++, 2L, "/data/file", "doomed", (short) 1), -67);
        writer.writeOp(removePool(cache, tx++, "doomed"), -67);
        writer.writeOp(modifyDirective(cache, tx++), -67);
        writer.writeOp(modifyPool(cache, tx++), -67);
        writer.writeOp(genstampV1(cache, tx++, 4000L), -67);
        writer.writeOp(upgrade(cache, true, tx++, T0 + 80), -67);
        writer.writeOp(upgrade(cache, false, tx++, T0 + 81), -67);
        writer.writeOp(marker(cache, false, tx), -67);
        return Arrays.copyOf(buf.getData(), buf.getLength());
    }

    static void load(Path edits, Path nameDir, Path imageOut) throws Exception {
        FileSystem.enableSymlinks();
        if (Files.exists(nameDir)) {
            deleteTree(nameDir);
        }
        Files.createDirectories(nameDir);
        HdfsConfiguration conf = new HdfsConfiguration();
        conf.set("dfs.namenode.name.dir", nameDir.toUri().toString());
        conf.set("dfs.namenode.edits.dir", nameDir.toUri().toString());
        conf.setBoolean("dfs.image.compress", false);
        conf.setBoolean("dfs.namenode.edits.asynclogging", false);
        conf.set("hadoop.security.authentication", "simple");
        NameNode.format(conf);
        byte[] body = Files.readAllBytes(edits);
        int end = txidEnd(body);
        Path current = nameDir.resolve("current");
        String name = String.format("edits_%020d-%020d", 1, end);
        Files.write(current.resolve(name), body);
        // loadFromDisk opens a new segment, and saveNamespace then ends it.
        // Those two marker transactions are not part of the edit log. Replay
        // the log and save while that segment is still closed.
        FSImage fsImage = new FSImage(
            conf, FSNamesystem.getNamespaceDirs(conf), FSNamesystem.getNamespaceEditsDirs(conf));
        FSNamesystem namesystem = new FSNamesystem(conf, fsImage, false);
        fsImage.recoverTransitionRead(
            HdfsServerConstants.StartupOption.REGULAR,
            namesystem,
            HdfsServerConstants.StartupOption.REGULAR.createRecoveryContext());
        fsImage.saveNamespace(namesystem);
        namesystem.close();
        Path image = newestImage(current);
        Files.copy(image, imageOut, StandardCopyOption.REPLACE_EXISTING);
    }

    private static int txidEnd(byte[] body) {
        // The last framed txid is the long at the end of the segment. Count
        // frames the same way the writer assigned them: start at 1, one per op.
        // The file is header plus ops, and the last op's txid is what Java
        // records. Recover it by scanning opcodes is unnecessary: the writer
        // ends on the finalize op whose txid is the frame count.
        int count = 0;
        int pos = 8;
        while (pos + 13 <= body.length) {
            int length = java.nio.ByteBuffer.wrap(body, pos + 1, 4).getInt();
            if (length < 12) {
                break;
            }
            int frame = 1 + length + 4;
            if (pos + frame > body.length) {
                break;
            }
            count++;
            pos += frame;
        }
        return count;
    }

    private static Path newestImage(Path current) throws IOException {
        Path best = null;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(current, "fsimage_*")) {
            for (Path path : stream) {
                String file = path.getFileName().toString();
                if (file.contains(".md5")) {
                    continue;
                }
                if (best == null || file.compareTo(best.getFileName().toString()) > 0) {
                    best = path;
                }
            }
        }
        if (best == null) {
            throw new IOException("Java saved no fsimage in " + current);
        }
        return best;
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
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

    private static void appendFields(DataOutputBuffer buf, byte opcode, long txid, byte[] fields)
            throws IOException {
        int start = buf.getLength();
        buf.writeByte(opcode);
        buf.writeInt(0);
        buf.writeLong(txid);
        buf.write(fields);
        int end = buf.getLength();
        buf.writeInt(end - start - 1, start + 1);
        var checksum = DataChecksum.newCrc32();
        checksum.update(buf.getData(), start, end - start);
        buf.writeInt((int) checksum.getValue());
    }

    private static byte[] fields(String path, Long quota) throws IOException {
        DataOutputBuffer fields = new DataOutputBuffer();
        FSImageSerialization.writeString(path, fields);
        if (quota != null) {
            FSImageSerialization.writeLong(quota, fields);
        }
        return Arrays.copyOf(fields.getData(), fields.getLength());
    }

    private static PermissionStatus perm() {
        return new PermissionStatus("alice", "staff", new FsPermission((short) 0644));
    }

    private static FSEditLogOp marker(OpInstanceCache cache, boolean start, long txid) {
        FSEditLogOp op = FSEditLogOp.LogSegmentOp.getInstance(
            cache,
            start ? FSEditLogOpCodes.OP_START_LOG_SEGMENT : FSEditLogOpCodes.OP_END_LOG_SEGMENT);
        op.setTransactionId(txid);
        return op;
    }

    private static FSEditLogOp mkdir(OpInstanceCache cache, long txid, long inode, String path) {
        FSEditLogOp.MkdirOp op = FSEditLogOp.MkdirOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setInodeId(inode);
        op.setPath(path);
        op.setTimestamp(T0);
        op.setPermissionStatus(new PermissionStatus("alice", "staff", new FsPermission((short) 0755)));
        return op;
    }

    private static FSEditLogOp quota(OpInstanceCache cache, long txid, String path, long ns, long ds) {
        FSEditLogOp.SetQuotaOp op = FSEditLogOp.SetQuotaOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource(path);
        op.setNSQuota(ns);
        op.setDSQuota(ds);
        return op;
    }

    private static FSEditLogOp quotaType(OpInstanceCache cache, long txid, String path) {
        FSEditLogOp.SetQuotaByStorageTypeOp op = FSEditLogOp.SetQuotaByStorageTypeOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource(path);
        op.setQuotaByStorageType(30L, StorageType.SSD);
        return op;
    }

    private static FSEditLogOp add(
            OpInstanceCache cache, long txid, long inode, String path,
            long blockId, long bytes, long stamp, byte policy) throws Exception {
        FSEditLogOp.AddOp op = FSEditLogOp.AddOp.getInstance(cache).setInodeId(inode);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication((short) 1);
        op.setModificationTime(T0 + 1);
        op.setAccessTime(T0 + 1);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(blockId, bytes, stamp)});
        op.setPermissionStatus(perm());
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setOverwrite(false);
        op.setStoragePolicyId(policy);
        op.setErasureCodingPolicyId((byte) 0);
        return op;
    }

    private static Block[] blocks(long first, long second) {
        return new Block[] {
            new Block(1073741825L, first, 2000L),
            new Block(1073741826L, second, 2001L)
        };
    }

    private static FSEditLogOp close(OpInstanceCache cache, long txid, String path, Block[] blocks)
            throws Exception {
        FSEditLogOp.CloseOp op = FSEditLogOp.CloseOp.getInstance(cache).setInodeId(0);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication((short) 1);
        op.setModificationTime(T0 + 2);
        op.setAccessTime(T0 + 2);
        op.setBlockSize(134217728);
        op.setBlocks(blocks);
        op.setPermissionStatus(perm());
        return op;
    }

    private static FSEditLogOp genstampV2(OpInstanceCache cache, long txid, long stamp) {
        FSEditLogOp.SetGenstampV2Op op = FSEditLogOp.SetGenstampV2Op.getInstance(cache);
        op.setTransactionId(txid);
        op.setGenerationStamp(stamp);
        return op;
    }

    private static FSEditLogOp genstampV1(OpInstanceCache cache, long txid, long stamp) {
        FSEditLogOp.SetGenstampV1Op op = FSEditLogOp.SetGenstampV1Op.getInstance(cache);
        op.setTransactionId(txid);
        op.setGenerationStamp(stamp);
        return op;
    }

    private static FSEditLogOp allocate(OpInstanceCache cache, long txid, long id) {
        FSEditLogOp.AllocateBlockIdOp op = FSEditLogOp.AllocateBlockIdOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setBlockId(id);
        return op;
    }

    private static FSEditLogOp addBlock(OpInstanceCache cache, long txid) {
        FSEditLogOp.AddBlockOp op = FSEditLogOp.AddBlockOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/file");
        op.setPenultimateBlock(new Block(1073741825L, 0L, 2000L));
        op.setLastBlock(new Block(1073741826L, 0L, 2001L));
        return op;
    }

    private static FSEditLogOp update(OpInstanceCache cache, long txid) {
        FSEditLogOp.UpdateBlocksOp op = FSEditLogOp.UpdateBlocksOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/file");
        op.setBlocks(blocks(8, 4));
        return op;
    }

    private static FSEditLogOp policy(OpInstanceCache cache, long txid, String path, byte id) {
        FSEditLogOp.SetStoragePolicyOp op = FSEditLogOp.SetStoragePolicyOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setPolicyId(id);
        return op;
    }

    private static FSEditLogOp append(OpInstanceCache cache, long txid, String path) {
        FSEditLogOp.AppendOp op = FSEditLogOp.AppendOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setNewBlock(false);
        return op;
    }

    private static FSEditLogOp reassign(OpInstanceCache cache, long txid) {
        FSEditLogOp.ReassignLeaseOp op = FSEditLogOp.ReassignLeaseOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setLeaseHolder("client");
        op.setPath("/data/file");
        op.setNewHolder("bob");
        return op;
    }

    private static FSEditLogOp replication(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetReplicationOp op = FSEditLogOp.SetReplicationOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/file");
        op.setReplication((short) 2);
        return op;
    }

    private static FSEditLogOp permissions(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetPermissionsOp op = FSEditLogOp.SetPermissionsOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/data/file");
        op.setPermissions(new FsPermission((short) 0755));
        return op;
    }

    private static FSEditLogOp owner(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetOwnerOp op = FSEditLogOp.SetOwnerOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/data/file");
        op.setUser("bob");
        op.setGroup("staff");
        return op;
    }

    private static FSEditLogOp times(OpInstanceCache cache, long txid) {
        FSEditLogOp.TimesOp op = FSEditLogOp.TimesOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/file");
        op.setModificationTime(T0 + 3);
        op.setAccessTime(T0 + 4);
        return op;
    }

    private static FSEditLogOp concat(OpInstanceCache cache, long txid) {
        FSEditLogOp.ConcatDeleteOp op = FSEditLogOp.ConcatDeleteOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setTarget("/data/file");
        op.setSources(new String[] {"/data/part"});
        op.setTimestamp(T0 + 5);
        return op;
    }

    private static FSEditLogOp symlink(OpInstanceCache cache, long txid) {
        FSEditLogOp.SymlinkOp op = FSEditLogOp.SymlinkOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setId(16389);
        op.setPath("/data/link");
        op.setValue("/data/file");
        op.setModificationTime(T0 + 6);
        op.setAccessTime(T0 + 6);
        op.setPermissionStatus(perm());
        return op;
    }

    private static FSEditLogOp renameOld(OpInstanceCache cache, long txid) {
        FSEditLogOp.RenameOldOp op = FSEditLogOp.RenameOldOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/data/old");
        op.setDestination("/data/renamed");
        op.setTimestamp(T0 + 7);
        return op;
    }

    private static FSEditLogOp rename(OpInstanceCache cache, long txid) {
        FSEditLogOp.RenameOp op = FSEditLogOp.RenameOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/data/renamed");
        op.setDestination("/data/final");
        op.setTimestamp(T0 + 8);
        op.setOptions(new Options.Rename[] {});
        return op;
    }

    private static FSEditLogOp truncate(OpInstanceCache cache, long txid) {
        FSEditLogOp.TruncateOp op = FSEditLogOp.TruncateOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/file");
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setNewLength(4);
        op.setTimestamp(T0 + 9);
        op.setTruncateBlock(new Block(1073741825L, 4L, 2000L));
        return op;
    }

    private static FSEditLogOp delete(OpInstanceCache cache, long txid) {
        FSEditLogOp.DeleteOp op = FSEditLogOp.DeleteOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/gone");
        op.setTimestamp(T0 + 10);
        return op;
    }

    private static FSEditLogOp addPool(OpInstanceCache cache, long txid, String name, long limit) {
        FSEditLogOp.AddCachePoolOp op = FSEditLogOp.AddCachePoolOp.getInstance(cache);
        op.setTransactionId(txid);
        CachePoolInfo info = new CachePoolInfo(name);
        info.setOwnerName("alice");
        info.setGroupName("staff");
        info.setMode(new FsPermission((short) 0755));
        info.setLimit(limit);
        op.setPool(info);
        return op;
    }

    private static FSEditLogOp modifyPool(OpInstanceCache cache, long txid) {
        FSEditLogOp.ModifyCachePoolOp op = FSEditLogOp.ModifyCachePoolOp.getInstance(cache);
        op.setTransactionId(txid);
        CachePoolInfo info = new CachePoolInfo("keep");
        info.setLimit(50L);
        op.setInfo(info);
        return op;
    }

    private static FSEditLogOp addDirective(
            OpInstanceCache cache, long txid, long id, String path, String pool, short repl) {
        FSEditLogOp.AddCacheDirectiveInfoOp op = FSEditLogOp.AddCacheDirectiveInfoOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setDirective(new CacheDirectiveInfo.Builder()
            .setId(id)
            .setPath(new org.apache.hadoop.fs.Path(path))
            .setReplication(repl)
            .setPool(pool)
            .setExpiration(CacheDirectiveInfo.Expiration.newAbsolute(T0 + 20))
            .build());
        return op;
    }

    private static FSEditLogOp modifyDirective(OpInstanceCache cache, long txid) {
        FSEditLogOp.ModifyCacheDirectiveInfoOp op = FSEditLogOp.ModifyCacheDirectiveInfoOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setDirective(new CacheDirectiveInfo.Builder().setId(1L).setReplication((short) 2).build());
        return op;
    }

    private static FSEditLogOp removeDirective(OpInstanceCache cache, long txid, long id) {
        FSEditLogOp.RemoveCacheDirectiveInfoOp op = FSEditLogOp.RemoveCacheDirectiveInfoOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setId(id);
        return op;
    }

    private static FSEditLogOp removePool(OpInstanceCache cache, long txid, String name) {
        FSEditLogOp.RemoveCachePoolOp op = FSEditLogOp.RemoveCachePoolOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPoolName(name);
        return op;
    }

    private static FSEditLogOp upgrade(OpInstanceCache cache, boolean start, long txid, long time) {
        FSEditLogOp op = start
            ? FSEditLogOp.RollingUpgradeStartOp.getInstance(cache)
            : FSEditLogOp.RollingUpgradeFinalizeOp.getInstance(cache);
        op.setTransactionId(txid);
        ((FSEditLogOp.RollingUpgradeOp) op).setTime(time);
        return op;
    }
}
