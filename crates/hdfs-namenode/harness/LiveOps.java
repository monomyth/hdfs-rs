package org.apache.hadoop.hdfs.server.namenode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.server.namenode.FSEditLogOp.OpInstanceCache;
import org.apache.hadoop.io.DataOutputBuffer;

/**
 * Writes the 13 edit opcodes the live journal contains, plus the three
 * segment shapes that journal still has to replay. Layout -67.
 */
public final class LiveOps {
    private LiveOps() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: LiveOps <directory>");
        }
        Path dir = Path.of(args[0]);
        Files.createDirectories(dir);
        byte[] body = ops();
        Files.write(dir.resolve("live-ops.edits"), body);
        Files.write(dir.resolve("client-ops.edits"), clientOps());
        Files.write(dir.resolve("start-only.edits"), segment(false, false));
        Files.write(dir.resolve("markers-42.edits"), segment(true, false));
        Files.write(dir.resolve("padded-1mb.edits"), segment(true, true));
        RestOps.write(dir);
    }

    private static byte[] ops() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        OpInstanceCache cache = new OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 430;
        writer.writeOp(segment(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++), -67);
        writer.writeOp(add(cache, tx++), -67);
        writer.writeOp(allocate(cache, tx++), -67);
        writer.writeOp(genstamp(cache, tx++), -67);
        writer.writeOp(addBlock(cache, tx++), -67);
        writer.writeOp(update(cache, tx++), -67);
        writer.writeOp(close(cache, tx++), -67);
        writer.writeOp(rename(cache, tx++), -67);
        writer.writeOp(replication(cache, tx++), -67);
        writer.writeOp(times(cache, tx++), -67);
        writer.writeOp(delete(cache, tx++), -67);
        writer.writeOp(segment(cache, false, tx), -67);
        return Arrays.copyOf(buf.getData(), buf.getLength());
    }

    private static FSEditLogOp segment(OpInstanceCache cache, boolean start, long txid) {
        FSEditLogOp op = FSEditLogOp.LogSegmentOp.getInstance(
                cache, start ? FSEditLogOpCodes.OP_START_LOG_SEGMENT : FSEditLogOpCodes.OP_END_LOG_SEGMENT);
        op.setTransactionId(txid);
        return op;
    }

    private static FSEditLogOp mkdir(OpInstanceCache cache, long txid) {
        FSEditLogOp.MkdirOp op = FSEditLogOp.MkdirOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setInodeId(16386);
        op.setPath("/data");
        op.setTimestamp(1_700_000_000_000L);
        op.setPermissionStatus(perm());
        return op;
    }

    private static FSEditLogOp add(OpInstanceCache cache, long txid) throws Exception {
        FSEditLogOp.AddOp op = FSEditLogOp.AddOp.getInstance(cache).setInodeId(16387);
        op.setTransactionId(txid);
        op.setPath("/data/._COPYING_");
        op.setReplication((short) 3);
        op.setModificationTime(1_700_000_000_001L);
        op.setAccessTime(1_700_000_000_001L);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(1073741825L, 0L, 1001L)});
        op.setPermissionStatus(perm());
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setOverwrite(true);
        op.setStoragePolicyId((byte) 0);
        op.setErasureCodingPolicyId((byte) 0);
        return op;
    }

    private static FSEditLogOp allocate(OpInstanceCache cache, long txid) {
        FSEditLogOp.AllocateBlockIdOp op = FSEditLogOp.AllocateBlockIdOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setBlockId(1073741826L);
        return op;
    }

    private static FSEditLogOp genstamp(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetGenstampV2Op op = FSEditLogOp.SetGenstampV2Op.getInstance(cache);
        op.setTransactionId(txid);
        op.setGenerationStamp(1002L);
        return op;
    }

    private static FSEditLogOp addBlock(OpInstanceCache cache, long txid) {
        FSEditLogOp.AddBlockOp op = FSEditLogOp.AddBlockOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/._COPYING_");
        op.setPenultimateBlock(new Block(1073741825L, 0L, 1001L));
        op.setLastBlock(new Block(1073741826L, 0L, 1002L));
        return op;
    }

    private static FSEditLogOp update(OpInstanceCache cache, long txid) {
        FSEditLogOp.UpdateBlocksOp op = FSEditLogOp.UpdateBlocksOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/._COPYING_");
        op.setBlocks(new Block[] {new Block(1073741826L, 6L, 1002L)});
        return op;
    }

    private static FSEditLogOp close(OpInstanceCache cache, long txid) throws Exception {
        FSEditLogOp.CloseOp op = FSEditLogOp.CloseOp.getInstance(cache).setInodeId(0);
        op.setTransactionId(txid);
        op.setPath("/data/._COPYING_");
        op.setReplication((short) 3);
        op.setModificationTime(1_700_000_000_002L);
        op.setAccessTime(1_700_000_000_002L);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(1073741826L, 6L, 1002L)});
        op.setPermissionStatus(perm());
        return op;
    }

    private static FSEditLogOp replication(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetReplicationOp op = FSEditLogOp.SetReplicationOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/file");
        op.setReplication((short) 2);
        return op;
    }

    private static FSEditLogOp times(OpInstanceCache cache, long txid) {
        FSEditLogOp.TimesOp op = FSEditLogOp.TimesOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/file");
        op.setModificationTime(1_700_000_000_003L);
        op.setAccessTime(1_700_000_000_004L);
        return op;
    }

    private static FSEditLogOp rename(OpInstanceCache cache, long txid) {
        FSEditLogOp.RenameOldOp op = FSEditLogOp.RenameOldOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/data/._COPYING_");
        op.setDestination("/data/file");
        op.setTimestamp(1_700_000_000_005L);
        return op;
    }

    private static FSEditLogOp delete(OpInstanceCache cache, long txid) {
        FSEditLogOp.DeleteOp op = FSEditLogOp.DeleteOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/data/file");
        op.setTimestamp(1_700_000_000_006L);
        return op;
    }

    /** File operations the Java client logs that this journal history did not contain. */
    private static byte[] clientOps() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        OpInstanceCache cache = new OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 500;
        writer.writeOp(segment(cache, true, tx++), -67);
        writer.writeOp(mkdirPath(cache, tx++, 16400, "/work"), -67);
        writer.writeOp(addPath(cache, tx++, 16401, "/work/a", 1073741900L, 10L, 2000L), -67);
        writer.writeOp(closePath(cache, tx++, "/work/a", 1073741900L, 10L, 2000L), -67);
        writer.writeOp(append(cache, tx++), -67);
        writer.writeOp(permissions(cache, tx++), -67);
        writer.writeOp(owner(cache, tx++), -67);
        writer.writeOp(symlink(cache, tx++), -67);
        writer.writeOp(addPath(cache, tx++, 16402, "/work/b", 1073741901L, 4L, 2001L), -67);
        writer.writeOp(closePath(cache, tx++, "/work/b", 1073741901L, 4L, 2001L), -67);
        writer.writeOp(concat(cache, tx++), -67);
        writer.writeOp(rename2(cache, tx++), -67);
        writer.writeOp(truncate(cache, tx++), -67);
        writer.writeOp(storagePolicy(cache, tx++), -67);
        writer.writeOp(segment(cache, false, tx), -67);
        return Arrays.copyOf(buf.getData(), buf.getLength());
    }

    private static FSEditLogOp.MkdirOp mkdirPath(OpInstanceCache cache, long txid, long inode, String path) {
        FSEditLogOp.MkdirOp op = FSEditLogOp.MkdirOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setInodeId(inode);
        op.setPath(path);
        op.setTimestamp(1_700_000_100_000L);
        op.setPermissionStatus(perm());
        return op;
    }

    private static FSEditLogOp addPath(
            OpInstanceCache cache, long txid, long inode, String path, long blockId, long bytes, long stamp)
            throws Exception {
        FSEditLogOp.AddOp op = FSEditLogOp.AddOp.getInstance(cache).setInodeId(inode);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication((short) 1);
        op.setModificationTime(1_700_000_100_001L);
        op.setAccessTime(1_700_000_100_001L);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(blockId, bytes, stamp)});
        op.setPermissionStatus(perm());
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setOverwrite(false);
        op.setStoragePolicyId((byte) 0);
        op.setErasureCodingPolicyId((byte) 0);
        return op;
    }

    private static FSEditLogOp closePath(
            OpInstanceCache cache, long txid, String path, long blockId, long bytes, long stamp)
            throws Exception {
        FSEditLogOp.CloseOp op = FSEditLogOp.CloseOp.getInstance(cache).setInodeId(0);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication((short) 1);
        op.setModificationTime(1_700_000_100_002L);
        op.setAccessTime(1_700_000_100_002L);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(blockId, bytes, stamp)});
        op.setPermissionStatus(perm());
        return op;
    }

    private static FSEditLogOp append(OpInstanceCache cache, long txid) {
        FSEditLogOp.AppendOp op = FSEditLogOp.AppendOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/work/a");
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setNewBlock(false);
        return op;
    }

    private static FSEditLogOp permissions(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetPermissionsOp op = FSEditLogOp.SetPermissionsOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/work/a");
        op.setPermissions(new FsPermission((short) 0755));
        return op;
    }

    private static FSEditLogOp owner(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetOwnerOp op = FSEditLogOp.SetOwnerOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/work/a");
        op.setUser("bob");
        op.setGroup("staff");
        return op;
    }

    private static FSEditLogOp symlink(OpInstanceCache cache, long txid) {
        FSEditLogOp.SymlinkOp op = FSEditLogOp.SymlinkOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setId(16403);
        op.setPath("/work/link");
        op.setValue("/work/a");
        op.setModificationTime(1_700_000_100_003L);
        op.setAccessTime(1_700_000_100_003L);
        op.setPermissionStatus(perm());
        return op;
    }

    private static FSEditLogOp concat(OpInstanceCache cache, long txid) {
        FSEditLogOp.ConcatDeleteOp op = FSEditLogOp.ConcatDeleteOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setTarget("/work/a");
        op.setSources(new String[] {"/work/b"});
        op.setTimestamp(1_700_000_100_004L);
        return op;
    }

    private static FSEditLogOp rename2(OpInstanceCache cache, long txid) {
        FSEditLogOp.RenameOp op = FSEditLogOp.RenameOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/work/a");
        op.setDestination("/work/c");
        op.setTimestamp(1_700_000_100_005L);
        op.setOptions(new Options.Rename[] {Options.Rename.OVERWRITE});
        return op;
    }

    private static FSEditLogOp truncate(OpInstanceCache cache, long txid) {
        FSEditLogOp.TruncateOp op = FSEditLogOp.TruncateOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/work/c");
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setNewLength(4);
        op.setTimestamp(1_700_000_100_006L);
        op.setTruncateBlock(new Block(1073741900L, 4L, 2000L));
        return op;
    }

    private static FSEditLogOp storagePolicy(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetStoragePolicyOp op = FSEditLogOp.SetStoragePolicyOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPath("/work/c");
        op.setPolicyId((byte) 5);
        return op;
    }

    private static PermissionStatus perm() {
        return new PermissionStatus("alice", "staff", new FsPermission((short) 0644));
    }

    /** Header plus start, optionally end, optionally 0xFF out to 1 MiB. */
    private static byte[] segment(boolean end, boolean pad) throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        OpInstanceCache cache = new OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        writer.writeOp(segment(cache, true, 430), -67);
        if (end) {
            writer.writeOp(segment(cache, false, 431), -67);
        }
        byte[] raw = Arrays.copyOf(buf.getData(), buf.getLength());
        if (!pad) {
            return raw;
        }
        byte[] padded = new byte[1024 * 1024];
        System.arraycopy(raw, 0, padded, 0, raw.length);
        Arrays.fill(padded, raw.length, padded.length, (byte) 0xff);
        return padded;
    }
}
