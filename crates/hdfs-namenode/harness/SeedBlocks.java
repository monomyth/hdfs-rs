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
        load(nameDir, edits());
    }

    /** One replication-1 file and one replication-2 file for the lifecycle checks. */
    public static void seedLife(Path nameDir) throws Exception {
        load(nameDir, lifeEdits());
    }

    /** One closed file. Replication is the file's factor, not dfs.replication. */
    public static void seedSingle(
            Path nameDir, long block, long bytes, long stamp, short replication) throws Exception {
        load(nameDir, singleEdits(block, bytes, stamp, replication));
    }

    /** Thirty closed files for the seeded sequence. Replication is 1, 2, or 3. */
    public static void seedMany(Path nameDir) throws Exception {
        load(nameDir, manyEdits());
    }

    /** Closed files whose replication is the value stored on each file. */
    public static void seedListed(
            Path nameDir, String[] paths, long[] blocks, long[] bytes, long[] stamps, short[] replication)
            throws Exception {
        load(nameDir, listedEdits(paths, blocks, bytes, stamps, replication));
    }

    private static void load(Path nameDir, byte[] body) throws Exception {
        FileSystem.enableSymlinks();
        Files.createDirectories(nameDir);
        HdfsConfiguration conf = new HdfsConfiguration(false);
        conf.set("dfs.namenode.name.dir", nameDir.toUri().toString());
        conf.set("dfs.namenode.edits.dir", nameDir.toUri().toString());
        conf.setBoolean("dfs.image.compress", false);
        conf.setBoolean("dfs.namenode.edits.asynclogging", false);
        conf.set("hadoop.security.authentication", "simple");
        NameNode.format(conf);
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

    private static byte[] lifeEdits() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        FSEditLogOp.OpInstanceCache cache = new FSEditLogOp.OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 1;
        writer.writeOp(marker(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++), -67);
        writer.writeOp(add(cache, tx++, 16387, "/data/c", 1073741830L, 1001L, (short) 1), -67);
        writer.writeOp(close(cache, tx++, "/data/c", 1073741830L, 10L, 1001L, (short) 1), -67);
        writer.writeOp(add(cache, tx++, 16388, "/data/d", 1073741831L, 2000L, (short) 2), -67);
        writer.writeOp(close(cache, tx++, "/data/d", 1073741831L, 8L, 2000L, (short) 2), -67);
        writer.writeOp(marker(cache, false, tx), -67);
        return Arrays.copyOf(buf.getData(), buf.getLength());
    }

    private static byte[] singleEdits(long block, long bytes, long stamp, short replication)
            throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        FSEditLogOp.OpInstanceCache cache = new FSEditLogOp.OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 1;
        writer.writeOp(marker(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++), -67);
        writer.writeOp(add(cache, tx++, 16387, "/data/only", block, stamp, replication), -67);
        writer.writeOp(close(cache, tx++, "/data/only", block, bytes, stamp, replication), -67);
        writer.writeOp(marker(cache, false, tx), -67);
        return Arrays.copyOf(buf.getData(), buf.getLength());
    }

    private static byte[] listedEdits(
            String[] paths, long[] blocks, long[] bytes, long[] stamps, short[] replication)
            throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        FSEditLogOp.OpInstanceCache cache = new FSEditLogOp.OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 1;
        writer.writeOp(marker(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++), -67);
        for (int i = 0; i < paths.length; i++) {
            writer.writeOp(
                add(cache, tx++, 16387L + i, paths[i], blocks[i], stamps[i], replication[i]), -67);
            writer.writeOp(
                close(cache, tx++, paths[i], blocks[i], bytes[i], stamps[i], replication[i]), -67);
        }
        writer.writeOp(marker(cache, false, tx), -67);
        return Arrays.copyOf(buf.getData(), buf.getLength());
    }

    private static byte[] manyEdits() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        buf.writeInt(-67);
        buf.writeInt(0);
        FSEditLogOp.OpInstanceCache cache = new FSEditLogOp.OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 1;
        writer.writeOp(marker(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++), -67);
        for (int i = 0; i < 30; i++) {
            long block = 1073742000L + i;
            long bytes = 100L + i;
            long stamp = 7000L + i;
            short replication = (short) ((i % 3) + 1);
            long inode = 16387L + i;
            String path = "/data/b" + i;
            writer.writeOp(add(cache, tx++, inode, path, block, stamp, replication), -67);
            writer.writeOp(close(cache, tx++, path, block, bytes, stamp, replication), -67);
        }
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
        return add(cache, txid, inode, path, block, stamp, (short) 2);
    }

    private static FSEditLogOp add(
            FSEditLogOp.OpInstanceCache cache, long txid, long inode, String path, long block, long stamp,
            short replication)
            throws Exception {
        FSEditLogOp.AddOp op = FSEditLogOp.AddOp.getInstance(cache).setInodeId(inode);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication(replication);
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
        return close(cache, txid, path, block, bytes, stamp, (short) 2);
    }

    private static FSEditLogOp close(
            FSEditLogOp.OpInstanceCache cache, long txid, String path, long block, long bytes, long stamp,
            short replication)
            throws Exception {
        FSEditLogOp.CloseOp op = FSEditLogOp.CloseOp.getInstance(cache).setInodeId(0);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication(replication);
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
