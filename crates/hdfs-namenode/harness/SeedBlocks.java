package org.apache.hadoop.hdfs.server.namenode;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.io.DataOutputBuffer;

/**
 * Formats a name directory whose image contains two closed files, each with
 * replication 2. The replication factor is the file's, not a new setting.
 */
public final class SeedBlocks {
    private static final long T0 = 1_700_000_600_000L;

    private SeedBlocks() {}

    public static void seed(Path nameDir) throws Exception {
        FileSystem.enableSymlinks();
        Files.createDirectories(nameDir);
        HdfsConfiguration conf = new HdfsConfiguration(false);
        conf.set("dfs.namenode.name.dir", nameDir.toUri().toString());
        conf.set("dfs.namenode.edits.dir", nameDir.toUri().toString());
        conf.setBoolean("dfs.image.compress", false);
        conf.setBoolean("dfs.namenode.edits.asynclogging", false);
        conf.set("hadoop.security.authentication", "simple");
        NameNode.format(conf);
        byte[] body = edits();
        int end = txidEnd(body);
        Path current = nameDir.resolve("current");
        Files.write(current.resolve(String.format("edits_%020d-%020d", 1, end)), body);
        FSImage fsImage = new FSImage(
            conf, FSNamesystem.getNamespaceDirs(conf), FSNamesystem.getNamespaceEditsDirs(conf));
        FSNamesystem namesystem = new FSNamesystem(conf, fsImage, false);
        fsImage.recoverTransitionRead(
            HdfsServerConstants.StartupOption.REGULAR,
            namesystem,
            HdfsServerConstants.StartupOption.REGULAR.createRecoveryContext());
        fsImage.saveNamespace(namesystem);
        namesystem.close();
    }

    private static byte[] edits() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        FSEditLogOp.OpInstanceCache cache = new FSEditLogOp.OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 1;
        writer.writeOp(marker(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++), -67);
        writer.writeOp(add(cache, tx++, 16387, "/data/a", 1073741825L, 1001), -67);
        writer.writeOp(close(cache, tx++, "/data/a", 1073741825L, 10, 1001), -67);
        writer.writeOp(add(cache, tx++, 16388, "/data/b", 1073741826L, 1002), -67);
        writer.writeOp(close(cache, tx++, "/data/b", 1073741826L, 4, 1002), -67);
        writer.writeOp(marker(cache, false, tx), -67);
        return Arrays.copyOf(buf.getData(), buf.getLength());
    }

    private static FSEditLogOp marker(FSEditLogOp.OpInstanceCache cache, boolean start, long txid) {
        FSEditLogOp op = FSEditLogOp.LogSegmentOp.getInstance(
            cache,
            start ? FSEditLogOpCodes.OP_START_LOG_SEGMENT : FSEditLogOpCodes.OP_END_LOG_SEGMENT);
        op.setTransactionId(txid);
        return op;
    }

    private static FSEditLogOp mkdir(FSEditLogOp.OpInstanceCache cache, long txid) {
        FSEditLogOp.MkdirOp op = FSEditLogOp.MkdirOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setInodeId(16386);
        op.setPath("/data");
        op.setTimestamp(T0);
        op.setPermissionStatus(new PermissionStatus("hdfs", "supergroup", new FsPermission((short) 0755)));
        return op;
    }

    private static FSEditLogOp add(
            FSEditLogOp.OpInstanceCache cache, long txid, long inode, String path, long block, long stamp)
            throws Exception {
        FSEditLogOp.AddOp op = FSEditLogOp.AddOp.getInstance(cache).setInodeId(inode);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication((short) 2);
        op.setModificationTime(T0 + 1);
        op.setAccessTime(T0 + 1);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(block, 0, stamp)});
        op.setPermissionStatus(new PermissionStatus("hdfs", "supergroup", new FsPermission((short) 0644)));
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setOverwrite(false);
        op.setStoragePolicyId((byte) 0);
        op.setErasureCodingPolicyId((byte) 0);
        return op;
    }

    private static FSEditLogOp close(
            FSEditLogOp.OpInstanceCache cache, long txid, String path, long block, long bytes, long stamp)
            throws Exception {
        FSEditLogOp.CloseOp op = FSEditLogOp.CloseOp.getInstance(cache).setInodeId(0);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication((short) 2);
        op.setModificationTime(T0 + 2);
        op.setAccessTime(T0 + 2);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(block, bytes, stamp)});
        op.setPermissionStatus(new PermissionStatus("hdfs", "supergroup", new FsPermission((short) 0644)));
        return op;
    }

    private static int txidEnd(byte[] body) {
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
}
