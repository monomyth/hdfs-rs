import java.io.IOException;
import java.net.URI;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;

public class Truncate3RepE2E {
  private static byte[] payload(int len, int seed) {
    byte[] buf = new byte[len];
    for (int i = 0; i < len; i++) {
      buf[i] = (byte) (((i * 37) + seed) & 0xff);
    }
    return buf;
  }

  private static void waitClosed(DistributedFileSystem dfs, Path p) throws Exception {
    long deadline = System.currentTimeMillis() + 30_000L;
    while (!dfs.isFileClosed(p)) {
      if (System.currentTimeMillis() > deadline) {
        throw new IOException("Timed out waiting for truncate recovery on " + p);
      }
      Thread.sleep(100);
    }
  }

  private static void verifyFile(DistributedFileSystem dfs, Path p, byte[] expected, int minReplicas)
      throws Exception {
    FileStatus st = dfs.getFileStatus(p);
    if (st.getLen() != expected.length) {
      throw new AssertionError(p + " len=" + st.getLen() + " expected=" + expected.length);
    }
    if (!dfs.isFileClosed(p)) {
      throw new AssertionError(p + " is not closed");
    }
    BlockLocation[] locs = dfs.getFileBlockLocations(st, 0, st.getLen());
    if (locs.length == 0) {
      throw new AssertionError(p + " has 0 block locations");
    }
    for (BlockLocation loc : locs) {
      if (loc.getHosts().length < minReplicas) {
        throw new AssertionError(
            p + " block at " + loc.getOffset() + " has only " + loc.getHosts().length
                + " replicas, expected >= " + minReplicas);
      }
    }
    byte[] got = new byte[expected.length];
    try (FSDataInputStream in = dfs.open(p)) {
      in.readFully(got);
    }
    if (!Arrays.equals(got, expected)) {
      throw new AssertionError(p + " content mismatch!");
    }
    FileChecksum cs = dfs.getFileChecksum(p);
    if (cs == null || cs.getLength() == 0) {
      throw new AssertionError(p + " checksum missing");
    }
    System.out.println("VERIFIED " + p + " len=" + st.getLen() + " replicas=" + locs[0].getHosts().length + " checksum=" + cs);
  }

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    Configuration conf = new Configuration();
    try (DistributedFileSystem dfs = (DistributedFileSystem) DistributedFileSystem.get(
        new URI(conf.get("fs.defaultFS")), conf)) {
      if ("wait-dn".equals(mode)) {
        int want = Integer.parseInt(args[1]);
        long deadline = System.currentTimeMillis() + 30_000L;
        while (dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length < want) {
          if (System.currentTimeMillis() > deadline) {
            throw new IOException("Timed out waiting for " + want + " live DNs");
          }
          Thread.sleep(100);
        }
        System.out.println("live_dns=" + dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length);
        return;
      }

      int blockSize = 1024 * 1024; // 1 MiB
      byte[] fullA = payload(blockSize + 5000, 11);
      byte[] fullB = payload(blockSize + 4096, 29);

      if ("run".equals(mode)) {
        // 1. 3-replica multi-block in-place mid-block truncate (no snapshot)
        Path fA = new Path("/e2e/inplace3rep.bin");
        try (FSDataOutputStream os = dfs.create(fA, true, 4096, (short) 3, blockSize)) {
          os.write(fullA);
        }
        verifyFile(dfs, fA, fullA, 3);
        int cut1 = blockSize + 777;
        boolean ready1 = dfs.truncate(fA, cut1);
        if (ready1) throw new AssertionError("Expected mid-block truncate ready=false");
        waitClosed(dfs, fA);
        verifyFile(dfs, fA, Arrays.copyOf(fullA, cut1), 3);

        // Second mid-block truncate cutting across the block boundary into block 0
        int cut2 = 12345;
        boolean ready2 = dfs.truncate(fA, cut2);
        if (ready2) throw new AssertionError("Expected second mid-block truncate ready=false");
        waitClosed(dfs, fA);
        verifyFile(dfs, fA, Arrays.copyOf(fullA, cut2), 3);

        // 2. 3-replica copy-on-truncate with snapshot
        Path snapRoot = new Path("/e2e/snap3rep");
        dfs.mkdirs(snapRoot);
        dfs.allowSnapshot(snapRoot);
        Path fB = new Path(snapRoot, "data.bin");
        try (FSDataOutputStream os = dfs.create(fB, true, 4096, (short) 3, blockSize)) {
          os.write(fullB);
        }
        verifyFile(dfs, fB, fullB, 3);
        dfs.createSnapshot(snapRoot, "s1");

        int cutSnap = blockSize + 1337;
        boolean readySnap = dfs.truncate(fB, cutSnap);
        if (readySnap) throw new AssertionError("Expected copy-on-truncate ready=false");
        waitClosed(dfs, fB);
        verifyFile(dfs, fB, Arrays.copyOf(fullB, cutSnap), 3);
        verifyFile(dfs, new Path("/e2e/snap3rep/.snapshot/s1/data.bin"), fullB, 3);
        System.out.println("RUN_PHASE_OK");
      } else if ("verify-restart".equals(mode)) {
        // Wait for all 3 DNs to re-register and report blocks after NN restart
        long deadline = System.currentTimeMillis() + 30_000L;
        while (dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length < 3) {
          if (System.currentTimeMillis() > deadline) {
            throw new IOException("Timed out waiting for 3 live DNs after restart");
          }
          Thread.sleep(100);
        }
        Thread.sleep(1000);
        verifyFile(dfs, new Path("/e2e/inplace3rep.bin"), Arrays.copyOf(fullA, 12345), 3);
        verifyFile(dfs, new Path("/e2e/snap3rep/data.bin"), Arrays.copyOf(fullB, blockSize + 1337), 3);
        verifyFile(dfs, new Path("/e2e/snap3rep/.snapshot/s1/data.bin"), fullB, 3);
        System.out.println("RESTART_PHASE_OK");
      }
    }
  }
}
