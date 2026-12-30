import java.io.*;
import java.net.Socket;
import java.nio.file.Files;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.hdfs.*;
import org.apache.hadoop.hdfs.protocol.*;
import org.apache.hadoop.hdfs.protocol.datatransfer.*;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.*;
import org.apache.hadoop.hdfs.security.token.block.BlockTokenIdentifier;
import org.apache.hadoop.hdfs.server.datanode.CachingStrategy;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.util.DataChecksum;

/**
 * Side-by-side invalidation scenarios for Java 3.5.0 vs Rust HDFS.
 * Compares which replica files survive on each DataNode's disk after:
 *   1. deleted file
 *   2. excess replica after replication drop
 *   3. corrupt replica (reportBadBlocks -> re-replicate -> invalidate corrupt)
 *   4. append restamp + replication drop
 *   5. stray replica written directly to dn1 via OP_WRITE_BLOCK
 */
public class DiffInvalidate {
  static byte[] pattern(int n, int seed) {
    byte[] b = new byte[n];
    for (int i = 0; i < n; i++) b[i] = (byte) ((i * 31 + seed) & 0xff);
    return b;
  }

  static boolean readMatches(FileSystem fs, Path p, byte[] want) throws Exception {
    try (FSDataInputStream in = fs.open(p)) {
      ByteArrayOutputStream bo = new ByteArrayOutputStream();
      byte[] buf = new byte[8192];
      int n;
      while ((n = in.read(buf)) > 0) bo.write(buf, 0, n);
      return Arrays.equals(bo.toByteArray(), want);
    }
  }

  static java.nio.file.Path findReplicaFile(File dnRoot, long blockId) throws IOException {
    String target = "blk_" + blockId;
    try (var stream = Files.walk(dnRoot.toPath())) {
      return stream
          .filter(Files::isRegularFile)
          .filter(p -> p.getFileName().toString().equals(target))
          .findFirst()
          .orElse(null);
    }
  }

  static java.nio.file.Path findMetaFile(File dnRoot, long blockId, long genStamp) throws IOException {
    String target = "blk_" + blockId + "_" + genStamp + ".meta";
    try (var stream = Files.walk(dnRoot.toPath())) {
      return stream
          .filter(Files::isRegularFile)
          .filter(p -> p.getFileName().toString().equals(target))
          .findFirst()
          .orElse(null);
    }
  }

  static int countOnDisk(File[] dnRoots, long blockId) throws IOException {
    int c = 0;
    for (File r : dnRoots) {
      if (findReplicaFile(r, blockId) != null) c++;
    }
    return c;
  }

  static int waitForCount(File[] dnRoots, long blockId, int want, int timeoutSec) throws Exception {
    long deadline = System.currentTimeMillis() + timeoutSec * 1000L;
    int got = -1;
    while (System.currentTimeMillis() < deadline) {
      got = countOnDisk(dnRoots, blockId);
      if (got == want) return got;
      Thread.sleep(250);
    }
    return got;
  }

  static boolean waitForAbsent(File dnRoot, long blockId, int timeoutSec) throws Exception {
    long deadline = System.currentTimeMillis() + timeoutSec * 1000L;
    while (System.currentTimeMillis() < deadline) {
      if (findReplicaFile(dnRoot, blockId) == null) return true;
      Thread.sleep(250);
    }
    return findReplicaFile(dnRoot, blockId) == null;
  }

  static void waitForRepl(DistributedFileSystem fs, Path p, int want, int timeoutSec) throws Exception {
    long deadline = System.currentTimeMillis() + timeoutSec * 1000L;
    while (System.currentTimeMillis() < deadline) {
      LocatedBlocks lbs = fs.getClient().getLocatedBlocks(p.toUri().getPath(), 0, Long.MAX_VALUE);
      if (!lbs.getLocatedBlocks().isEmpty()
          && lbs.getLocatedBlocks().get(0).getLocations().length == want) {
        return;
      }
      Thread.sleep(250);
    }
  }

  /**
   * Write a stray block directly to dn1 over DataTransferProtocol OP_WRITE_BLOCK
   * without allocating it on the NameNode. Returns true if the DataNode acked
   * finalization.
   */
  static boolean writeStrayBlock(int xferPort, String poolId, long blockId, long genStamp, byte[] data)
      throws Exception {
    DataChecksum checksum = DataChecksum.newDataChecksum(DataChecksum.Type.CRC32C, 512);
    ExtendedBlock eb = new ExtendedBlock(poolId, blockId, 0, genStamp);
    try (Socket s = new Socket("127.0.0.1", xferPort)) {
      s.setSoTimeout(15000);
      DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
      DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
      Sender sender = new Sender(out);
      sender.writeBlock(
          eb,
          StorageType.DISK,
          new Token<BlockTokenIdentifier>(),
          "stray-client",
          new DatanodeInfo[0],
          new StorageType[0],
          null,
          BlockConstructionStage.PIPELINE_SETUP_CREATE,
          1,
          0,
          0,
          0,
          checksum,
          CachingStrategy.newDefaultStrategy(),
          false,
          false,
          new boolean[0],
          null,
          new String[0]);
      BlockOpResponseProto resp = BlockOpResponseProto.parseDelimitedFrom(in);
      if (resp == null || resp.getStatus() != Status.SUCCESS) {
        throw new IOException("OP_WRITE_BLOCK setup failed: " + resp);
      }
      // Send one data packet with CRC32C checksums
      int bpc = 512;
      int chunks = (data.length + bpc - 1) / bpc;
      byte[] crcs = new byte[chunks * 4];
      checksum.calculateChunkedSums(data, 0, data.length, crcs, 0);
      PacketHeader hdr = new PacketHeader(
          data.length + crcs.length + 4, 0L, 0L, false, data.length, false);
      hdr.write(out);
      out.write(crcs);
      out.write(data);
      // Send empty last packet to finalize
      PacketHeader last = new PacketHeader(4, data.length, 1L, true, 0, false);
      last.write(out);
      out.flush();
      PipelineAck ack0 = new PipelineAck();
      ack0.readFields(in);
      PipelineAck ack1 = new PipelineAck();
      ack1.readFields(in);
      return ack0.isSuccess() && ack1.isSuccess();
    }
  }

  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    conf.addResource(new File(args[0], "core-site.xml").toURI().toURL());
    conf.addResource(new File(args[0], "hdfs-site.xml").toURI().toURL());
    File[] dnRoots = new File[] { new File(args[1]), new File(args[2]), new File(args[3]) };
    int baseXferPort = Integer.parseInt(args[4]);
    long strayId = Long.parseLong(args[5]);
    long strayGs = Long.parseLong(args[6]);

    try (DistributedFileSystem fs = (DistributedFileSystem) FileSystem.get(conf)) {
      fs.mkdirs(new Path("/inv"));

      // 1. Deleted file
      Path pDel = new Path("/inv/del");
      byte[] dDel = pattern(4096, 1);
      try (FSDataOutputStream o = fs.create(pDel, true, 4096, (short) 3, 65536)) {
        o.write(dDel);
      }
      LocatedBlock lbDel = fs.getClient().getLocatedBlocks("/inv/del", 0, 4096).get(0);
      String poolId = lbDel.getBlock().getBlockPoolId();
      long bDel = lbDel.getBlock().getBlockId();
      int delBefore = waitForCount(dnRoots, bDel, 3, 10);
      fs.delete(pDel, false);
      int delAfter = waitForCount(dnRoots, bDel, 0, 20);
      System.out.println("deleted_file before=" + delBefore + " after=" + delAfter);

      // 2. Excess replica after replication drop
      Path pExc = new Path("/inv/excess");
      byte[] dExc = pattern(4096, 2);
      try (FSDataOutputStream o = fs.create(pExc, true, 4096, (short) 3, 65536)) {
        o.write(dExc);
      }
      LocatedBlock lbExc = fs.getClient().getLocatedBlocks("/inv/excess", 0, 4096).get(0);
      long bExc = lbExc.getBlock().getBlockId();
      int excBefore = waitForCount(dnRoots, bExc, 3, 10);
      fs.setReplication(pExc, (short) 1);
      int excAfter = waitForCount(dnRoots, bExc, 1, 20);
      boolean excRead = readMatches(fs, pExc, dExc);
      System.out.println("excess_replica before=" + excBefore + " after=" + excAfter + " read_ok=" + excRead);

      // 3. Corrupt replica: repl=2 on 3 DNs, report one DN's replica corrupt -> re-replicate to 3rd DN -> invalidate corrupt
      Path pCor = new Path("/inv/corrupt");
      byte[] dCor = pattern(4096, 3);
      try (FSDataOutputStream o = fs.create(pCor, true, 4096, (short) 2, 65536)) {
        o.write(dCor);
      }
      waitForRepl(fs, pCor, 2, 10);
      LocatedBlock lbCor = fs.getClient().getLocatedBlocks("/inv/corrupt", 0, 4096).get(0);
      long bCor = lbCor.getBlock().getBlockId();
      int corBefore = waitForCount(dnRoots, bCor, 2, 10);
      DatanodeInfo badDn = lbCor.getLocations()[0];
      int badIdx = (badDn.getXferPort() - baseXferPort) / 10;
      LocatedBlock badReport = new LocatedBlock(
          lbCor.getBlock(), new DatanodeInfo[] { badDn });
      fs.getClient().getNamenode().reportBadBlocks(new LocatedBlock[] { badReport });
      boolean badDeleted = waitForAbsent(dnRoots[badIdx], bCor, 25);
      int corAfter = waitForCount(dnRoots, bCor, 2, 20);
      boolean corRead = readMatches(fs, pCor, dCor);
      System.out.println("corrupt_replica before=" + corBefore
          + " bad_deleted=" + badDeleted + " after=" + corAfter + " read_ok=" + corRead);

      // 4. Append restamp + replication drop
      Path pApp = new Path("/inv/append");
      byte[] dApp1 = pattern(4096, 4);
      byte[] dApp2 = pattern(1024, 5);
      try (FSDataOutputStream o = fs.create(pApp, true, 4096, (short) 3, 65536)) {
        o.write(dApp1);
      }
      waitForRepl(fs, pApp, 3, 10);
      LocatedBlock lbApp1 = fs.getClient().getLocatedBlocks("/inv/append", 0, 4096).get(0);
      long bApp = lbApp1.getBlock().getBlockId();
      long gs1 = lbApp1.getBlock().getGenerationStamp();
      try (FSDataOutputStream o = fs.append(pApp)) {
        o.write(dApp2);
      }
      LocatedBlock lbApp2 = fs.getClient().getLocatedBlocks("/inv/append", 0, 5120).get(0);
      long gs2 = lbApp2.getBlock().getGenerationStamp();
      int oldMetaCount = 0;
      int newMetaCount = 0;
      for (File r : dnRoots) {
        if (findMetaFile(r, bApp, gs1) != null) oldMetaCount++;
        if (findMetaFile(r, bApp, gs2) != null) newMetaCount++;
      }
      fs.setReplication(pApp, (short) 1);
      int appAfter = waitForCount(dnRoots, bApp, 1, 20);
      byte[] wantApp = new byte[dApp1.length + dApp2.length];
      System.arraycopy(dApp1, 0, wantApp, 0, dApp1.length);
      System.arraycopy(dApp2, 0, wantApp, dApp1.length, dApp2.length);
      boolean appRead = readMatches(fs, pApp, wantApp);
      System.out.println("append_restamp gs_increased=" + (gs2 > gs1)
          + " old_meta=" + oldMetaCount + " new_meta=" + newMetaCount
          + " after_drop=" + appAfter + " read_ok=" + appRead);

      // 5. Stray replica written directly to dn1 via OP_WRITE_BLOCK
      boolean strayWritten = writeStrayBlock(baseXferPort, poolId, strayId, strayGs, pattern(4096, 6));
      boolean strayDeleted = waitForAbsent(dnRoots[0], strayId, 25);
      System.out.println("stray_replica written=" + strayWritten + " after_deleted=" + strayDeleted);
    }
  }
}
