package org.apache.hadoop.hdfs.server.namenode;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.protocol.Block;
import org.apache.hadoop.hdfs.protocol.CacheDirectiveInfo;
import org.apache.hadoop.hdfs.protocol.CachePoolInfo;
import org.apache.hadoop.hdfs.server.namenode.FSEditLogOp.OpInstanceCache;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.util.DataChecksum;

/**
 * Java 3.5.0 bytes for the close/concat fixes and the opcodes that were not
 * in the live journal or the ordinary file-I/O set. Layout -67.
 */
public final class RestOps {
    private RestOps() {}

    public static void write(java.nio.file.Path dir) throws Exception {
        Files.write(dir.resolve("policy-concat.edits"), policyConcat());
        Files.write(dir.resolve("rest-ops.edits"), restOps());
        Files.write(dir.resolve("invalid-tail.edits"), invalidTail());
        refusedDatanode(dir, (byte) 5, "datanode-add");
        refusedDatanode(dir, (byte) 6, "datanode-remove");
        Files.write(dir.resolve("deprecated-writes.txt"), deprecatedWrites().getBytes());
    }

    /** Create with WARM, close, set HOT, append, close, concat, and stop. */
    private static byte[] policyConcat() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        header(buf);
        OpInstanceCache cache = new OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 600;
        writer.writeOp(marker(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++, 16500, "/hold", 1_700_000_200_000L), -67);
        writer.writeOp(add(cache, tx++, 16501, "/hold/warm", 1073742000L, 8L, 3000L, (byte) 5), -67);
        writer.writeOp(close(cache, tx++, "/hold/warm", 1073742000L, 8L, 3000L), -67);
        writer.writeOp(policy(cache, tx++, "/hold/warm", (byte) 7), -67);
        writer.writeOp(append(cache, tx++, "/hold/warm"), -67);
        writer.writeOp(close(cache, tx++, "/hold/warm", 1073742000L, 8L, 3000L), -67);
        writer.writeOp(add(cache, tx++, 16502, "/hold/part", 1073742001L, 3L, 3001L, (byte) 0), -67);
        writer.writeOp(close(cache, tx++, "/hold/part", 1073742001L, 3L, 3001L), -67);
        writer.writeOp(concat(cache, tx++, 1_700_000_200_999L), -67);
        writer.writeOp(marker(cache, false, tx), -67);
        byte[] raw = Arrays.copyOf(buf.getData(), buf.getLength());
        requireReadable(raw);
        return raw;
    }

    private static byte[] restOps() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        header(buf);
        OpInstanceCache cache = new OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        long tx = 700;
        writer.writeOp(marker(cache, true, tx++), -67);
        writer.writeOp(mkdir(cache, tx++, 16600, "/q", 1_700_000_300_000L), -67);
        writer.writeOp(quota(cache, tx++, 10L, 20L), -67);
        // writeFields throws. The body is what readFields still accepts.
        appendFields(buf, (byte) 11, tx++, nsQuotaFields("/q", 7L));
        appendFields(buf, (byte) 12, tx++, clearNsQuotaFields("/q"));
        writer.writeOp(quotaByType(cache, tx++), -67);
        writer.writeOp(add(cache, tx++, 16601, "/q/open", 1073742100L, 4L, 3100L, (byte) 0), -67);
        writer.writeOp(reassign(cache, tx++), -67);
        writer.writeOp(genstamp(cache, tx++), -67);
        writer.writeOp(addPool(cache, tx++), -67);
        writer.writeOp(addDirective(cache, tx++), -67);
        writer.writeOp(modifyDirective(cache, tx++), -67);
        writer.writeOp(modifyPool(cache, tx++), -67);
        writer.writeOp(removeDirective(cache, tx++), -67);
        writer.writeOp(removePool(cache, tx++), -67);
        writer.writeOp(upgrade(cache, true, tx++, 1_700_000_400_000L), -67);
        writer.writeOp(upgrade(cache, false, tx++, 1_700_000_400_001L), -67);
        writer.writeOp(marker(cache, false, tx), -67);
        byte[] raw = Arrays.copyOf(buf.getData(), buf.getLength());
        requireReadable(raw);
        return raw;
    }

    /** Start marker, then the 0xff terminator Java stops on. */
    private static byte[] invalidTail() throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        header(buf);
        OpInstanceCache cache = new OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        writer.writeOp(marker(cache, true, 800), -67);
        byte[] raw = Arrays.copyOf(buf.getData(), buf.getLength() + 8);
        Arrays.fill(raw, buf.getLength(), raw.length, (byte) 0xff);
        requireReadable(raw);
        return raw;
    }

    private static void refusedDatanode(java.nio.file.Path dir, byte opcode, String name) throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        header(buf);
        appendFields(buf, opcode, 900, new byte[0]);
        byte[] raw = Arrays.copyOf(buf.getData(), buf.getLength());
        try {
            requireReadable(raw);
            throw new IllegalStateException(name + " was readable");
        } catch (IOException err) {
            String message = err.getMessage() == null ? "" : err.getMessage();
            if (!message.contains("Read invalid opcode")) {
                throw err;
            }
            Files.write(dir.resolve(name + ".edits"), raw);
            Files.write(dir.resolve(name + ".refused"), message.getBytes());
        }
    }

    private static String deprecatedWrites() throws Exception {
        String ns = expectDeprecated((byte) 11);
        String clear = expectDeprecated((byte) 12);
        return ns + "\n" + clear + "\n";
    }

    private static String expectDeprecated(byte opcode) throws Exception {
        DataOutputBuffer buf = new DataOutputBuffer();
        header(buf);
        OpInstanceCache cache = new OpInstanceCache();
        FSEditLogOp.Writer writer = new FSEditLogOp.Writer(buf);
        FSEditLogOp op = opcode == 11
            ? FSEditLogOp.SetNSQuotaOp.getInstance(cache)
            : FSEditLogOp.ClearNSQuotaOp.getInstance(cache);
        op.setTransactionId(1);
        try {
            writer.writeOp(op, -67);
        } catch (IOException err) {
            if ("Deprecated".equals(err.getMessage())) {
                return "opcode " + opcode + " writeFields Deprecated";
            }
            throw err;
        }
        throw new IllegalStateException("opcode " + opcode + " writeFields did not throw");
    }

    private static void header(DataOutputBuffer buf) throws IOException {
        buf.writeInt(-67);
        buf.writeInt(0);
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

    private static byte[] nsQuotaFields(String path, long quota) throws IOException {
        DataOutputBuffer fields = new DataOutputBuffer();
        FSImageSerialization.writeString(path, fields);
        FSImageSerialization.writeLong(quota, fields);
        return Arrays.copyOf(fields.getData(), fields.getLength());
    }

    private static byte[] clearNsQuotaFields(String path) throws IOException {
        DataOutputBuffer fields = new DataOutputBuffer();
        FSImageSerialization.writeString(path, fields);
        return Arrays.copyOf(fields.getData(), fields.getLength());
    }

    private static void requireReadable(byte[] segment) throws Exception {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(segment));
        in.skipNBytes(8);
        FSEditLogOp.Reader reader = FSEditLogOp.Reader.create(in, new StreamLimiter() {
            @Override
            public void setLimit(long limit) {}

            @Override
            public void clearLimit() {}
        }, -67);
        int count = 0;
        while (reader.decodeOp() != null) {
            count++;
        }
        if (count == 0) {
            throw new IllegalStateException("segment decoded no ops");
        }
    }

    private static FSEditLogOp marker(OpInstanceCache cache, boolean start, long txid) {
        FSEditLogOp op = FSEditLogOp.LogSegmentOp.getInstance(
            cache, start ? FSEditLogOpCodes.OP_START_LOG_SEGMENT : FSEditLogOpCodes.OP_END_LOG_SEGMENT);
        op.setTransactionId(txid);
        return op;
    }

    private static FSEditLogOp mkdir(OpInstanceCache cache, long txid, long inode, String path, long ts) {
        FSEditLogOp.MkdirOp op = FSEditLogOp.MkdirOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setInodeId(inode);
        op.setPath(path);
        op.setTimestamp(ts);
        op.setPermissionStatus(new PermissionStatus("alice", "staff", new FsPermission((short) 0755)));
        return op;
    }

    private static FSEditLogOp add(
            OpInstanceCache cache, long txid, long inode, String path,
            long blockId, long bytes, long stamp, byte policy) throws Exception {
        FSEditLogOp.AddOp op = FSEditLogOp.AddOp.getInstance(cache).setInodeId(inode);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication((short) 1);
        op.setModificationTime(1_700_000_200_001L);
        op.setAccessTime(1_700_000_200_001L);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(blockId, bytes, stamp)});
        op.setPermissionStatus(new PermissionStatus("alice", "staff", new FsPermission((short) 0644)));
        op.setClientName("client");
        op.setClientMachine("chip");
        op.setOverwrite(false);
        op.setStoragePolicyId(policy);
        op.setErasureCodingPolicyId((byte) 0);
        return op;
    }

    private static FSEditLogOp close(
            OpInstanceCache cache, long txid, String path, long blockId, long bytes, long stamp)
            throws Exception {
        FSEditLogOp.CloseOp op = FSEditLogOp.CloseOp.getInstance(cache).setInodeId(0);
        op.setTransactionId(txid);
        op.setPath(path);
        op.setReplication((short) 1);
        op.setModificationTime(1_700_000_200_002L);
        op.setAccessTime(1_700_000_200_002L);
        op.setBlockSize(134217728);
        op.setBlocks(new Block[] {new Block(blockId, bytes, stamp)});
        op.setPermissionStatus(new PermissionStatus("alice", "staff", new FsPermission((short) 0644)));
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

    private static FSEditLogOp concat(OpInstanceCache cache, long txid, long timestamp) {
        FSEditLogOp.ConcatDeleteOp op = FSEditLogOp.ConcatDeleteOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setTarget("/hold/warm");
        op.setSources(new String[] {"/hold/part"});
        op.setTimestamp(timestamp);
        return op;
    }

    private static FSEditLogOp quota(OpInstanceCache cache, long txid, long ns, long ds) {
        FSEditLogOp.SetQuotaOp op = FSEditLogOp.SetQuotaOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/q");
        op.setNSQuota(ns);
        op.setDSQuota(ds);
        return op;
    }

    private static FSEditLogOp quotaByType(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetQuotaByStorageTypeOp op = FSEditLogOp.SetQuotaByStorageTypeOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setSource("/q");
        op.setQuotaByStorageType(30L, StorageType.SSD);
        return op;
    }

    private static FSEditLogOp reassign(OpInstanceCache cache, long txid) {
        FSEditLogOp.ReassignLeaseOp op = FSEditLogOp.ReassignLeaseOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setLeaseHolder("client");
        op.setPath("/q/open");
        op.setNewHolder("bob");
        return op;
    }

    private static FSEditLogOp genstamp(OpInstanceCache cache, long txid) {
        FSEditLogOp.SetGenstampV1Op op = FSEditLogOp.SetGenstampV1Op.getInstance(cache);
        op.setTransactionId(txid);
        op.setGenerationStamp(4000L);
        return op;
    }

    private static FSEditLogOp addPool(OpInstanceCache cache, long txid) {
        FSEditLogOp.AddCachePoolOp op = FSEditLogOp.AddCachePoolOp.getInstance(cache);
        op.setTransactionId(txid);
        CachePoolInfo info = new CachePoolInfo("pool");
        info.setOwnerName("alice");
        info.setGroupName("staff");
        info.setMode(new FsPermission((short) 0755));
        info.setLimit(1000L);
        op.setPool(info);
        return op;
    }

    private static FSEditLogOp modifyPool(OpInstanceCache cache, long txid) {
        FSEditLogOp.ModifyCachePoolOp op = FSEditLogOp.ModifyCachePoolOp.getInstance(cache);
        op.setTransactionId(txid);
        CachePoolInfo info = new CachePoolInfo("pool");
        info.setLimit(50L);
        op.setInfo(info);
        return op;
    }

    private static FSEditLogOp addDirective(OpInstanceCache cache, long txid) {
        FSEditLogOp.AddCacheDirectiveInfoOp op = FSEditLogOp.AddCacheDirectiveInfoOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setDirective(new CacheDirectiveInfo.Builder()
            .setId(1L)
            .setPath(new org.apache.hadoop.fs.Path("/q/open"))
            .setReplication((short) 1)
            .setPool("pool")
            .setExpiration(CacheDirectiveInfo.Expiration.newAbsolute(1_700_000_300_000L))
            .build());
        return op;
    }

    private static FSEditLogOp modifyDirective(OpInstanceCache cache, long txid) {
        FSEditLogOp.ModifyCacheDirectiveInfoOp op = FSEditLogOp.ModifyCacheDirectiveInfoOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setDirective(new CacheDirectiveInfo.Builder()
            .setId(1L)
            .setReplication((short) 2)
            .build());
        return op;
    }

    private static FSEditLogOp removeDirective(OpInstanceCache cache, long txid) {
        FSEditLogOp.RemoveCacheDirectiveInfoOp op = FSEditLogOp.RemoveCacheDirectiveInfoOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setId(1L);
        return op;
    }

    private static FSEditLogOp removePool(OpInstanceCache cache, long txid) {
        FSEditLogOp.RemoveCachePoolOp op = FSEditLogOp.RemoveCachePoolOp.getInstance(cache);
        op.setTransactionId(txid);
        op.setPoolName("pool");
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
