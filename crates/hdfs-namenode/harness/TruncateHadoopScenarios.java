import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.util.Arrays;
import org.apache.hadoop.HadoopIllegalArgumentException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.ContentSummary;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.QuotaUsage;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.AlreadyBeingCreatedException;
import org.apache.hadoop.hdfs.protocol.DSQuotaExceededException;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;

/**
 * Port of Hadoop 3.5.0 TestFileTruncate and truncate scenarios from
 * TestBlockRecovery / TestBlockRecovery2, executed with the Java 3.5.0 client
 * against a 3-replica Rust cluster.
 */
public class TruncateHadoopScenarios {
  private static final int BLOCK_SIZE = 1024 * 1024; // 1 MiB

  private static byte[] payload(int len, int seed) {
    byte[] buf = new byte[len];
    for (int i = 0; i < len; i++) {
      buf[i] = (byte) (((i * 41) + seed) & 0xff);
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

  private static void waitLiveDns(DistributedFileSystem dfs, int want) throws Exception {
    long deadline = System.currentTimeMillis() + 30_000L;
    while (dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length < want) {
      if (System.currentTimeMillis() > deadline) {
        throw new IOException("Timed out waiting for " + want + " live DNs");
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
    if (expected.length > 0) {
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
    }
    byte[] got = new byte[expected.length];
    try (FSDataInputStream in = dfs.open(p)) {
      in.readFully(got);
    }
    if (!Arrays.equals(got, expected)) {
      throw new AssertionError(p + " content mismatch!");
    }
    if (expected.length > 0) {
      FileChecksum cs = dfs.getFileChecksum(p);
      if (cs == null || cs.getLength() == 0) {
        throw new AssertionError(p + " checksum missing");
      }
    }
  }

  private static void assertRemote(Exception e, String classSubstr, String msgSubstr) {
    String cls = (e instanceof RemoteException)
        ? ((RemoteException) e).getClassName()
        : e.getClass().getName();
    if (!cls.contains(classSubstr)) {
      throw new AssertionError("Expected exception class containing " + classSubstr + ", got " + cls + ": " + e.getMessage(), e);
    }
    if (msgSubstr != null && (e.getMessage() == null || !e.getMessage().contains(msgSubstr))) {
      throw new AssertionError("Expected message containing '" + msgSubstr + "', got: " + e.getMessage(), e);
    }
  }

  private static void writeFile(DistributedFileSystem dfs, Path p, byte[] data, short repl)
      throws Exception {
    try (FSDataOutputStream os = dfs.create(p, true, 4096, repl, BLOCK_SIZE)) {
      os.write(data);
    }
  }

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    Configuration conf = new Configuration();
    String uri = args.length > 1 && args[1].startsWith("hdfs://")
        ? args[1]
        : conf.get("fs.defaultFS");
    try (DistributedFileSystem dfs = (DistributedFileSystem) DistributedFileSystem.get(
        new URI(uri), conf)) {
      switch (mode) {
        case "wait-dn": {
          int want = Integer.parseInt(args[1]);
          waitLiveDns(dfs, want);
          System.out.println("LIVE_DNS=" + want);
          break;
        }
        case "core-scenarios": {
          // 1. TestFileTruncate.testBasicTruncate
          Path basic = new Path("/sc/basic.bin");
          byte[] basicData = payload(2 * BLOCK_SIZE + 5000, 3);
          writeFile(dfs, basic, basicData, (short) 3);
          // Same length -> ready=true
          if (!dfs.truncate(basic, basicData.length)) {
            throw new AssertionError("same-length truncate should return true");
          }
          // Mid-block truncate
          int cutMid = 2 * BLOCK_SIZE + 1337;
          if (dfs.truncate(basic, cutMid)) {
            throw new AssertionError("mid-block truncate should return false");
          }
          waitClosed(dfs, basic);
          verifyFile(dfs, basic, Arrays.copyOf(basicData, cutMid), 3);
          // Block boundary truncate -> ready=true
          if (!dfs.truncate(basic, BLOCK_SIZE)) {
            throw new AssertionError("block-boundary truncate should return true");
          }
          verifyFile(dfs, basic, Arrays.copyOf(basicData, BLOCK_SIZE), 3);
          // Truncate to 0 -> ready=true
          if (!dfs.truncate(basic, 0)) {
            throw new AssertionError("zero truncate should return true");
          }
          verifyFile(dfs, basic, new byte[0], 0);
          System.out.println("SCENARIO_OK: testBasicTruncate");

          // 2. TestFileTruncate.testMultipleTruncate
          Path multi = new Path("/sc/multi.bin");
          byte[] multiData = payload(2 * BLOCK_SIZE + 8192, 7);
          writeFile(dfs, multi, multiData, (short) 3);
          int[] cuts = {
              2 * BLOCK_SIZE + 3333,
              2 * BLOCK_SIZE + 512,
              BLOCK_SIZE + 7777,
              BLOCK_SIZE,
              4099,
              777,
              1
          };
          for (int c : cuts) {
            boolean ready = dfs.truncate(multi, c);
            if (!ready) {
              waitClosed(dfs, multi);
            }
            verifyFile(dfs, multi, Arrays.copyOf(multiData, c), 3);
          }
          System.out.println("SCENARIO_OK: testMultipleTruncate");

          // 3. TestFileTruncate.testTruncateWithOtherOperations + testSnapshotWithAppendTruncate
          Path app = new Path("/sc/trunc-append.bin");
          byte[] appOrig = payload(BLOCK_SIZE + 4000, 13);
          writeFile(dfs, app, appOrig, (short) 3);
          if (dfs.truncate(app, BLOCK_SIZE + 999)) {
            throw new AssertionError("expected mid-block truncate before append");
          }
          waitClosed(dfs, app);
          byte[] extra = payload(2500, 99);
          try (FSDataOutputStream os = dfs.append(app)) {
            os.write(extra);
          }
          byte[] combined = new byte[BLOCK_SIZE + 999 + extra.length];
          System.arraycopy(appOrig, 0, combined, 0, BLOCK_SIZE + 999);
          System.arraycopy(extra, 0, combined, BLOCK_SIZE + 999, extra.length);
          verifyFile(dfs, app, combined, 3);

          // Snapshot + copy-on-truncate + append + second snapshot + second truncate + delete snapshot
          Path snapDir = new Path("/sc/snap");
          dfs.mkdirs(snapDir);
          dfs.allowSnapshot(snapDir);
          Path sf = new Path(snapDir, "f.bin");
          byte[] sfOrig = payload(BLOCK_SIZE + 6000, 21);
          writeFile(dfs, sf, sfOrig, (short) 3);
          dfs.createSnapshot(snapDir, "s1");
          if (dfs.truncate(sf, BLOCK_SIZE + 1234)) {
            throw new AssertionError("expected copy-on-truncate ready=false");
          }
          waitClosed(dfs, sf);
          byte[] extra2 = payload(1700, 55);
          try (FSDataOutputStream os = dfs.append(sf)) {
            os.write(extra2);
          }
          byte[] sfAfterAppend = new byte[BLOCK_SIZE + 1234 + extra2.length];
          System.arraycopy(sfOrig, 0, sfAfterAppend, 0, BLOCK_SIZE + 1234);
          System.arraycopy(extra2, 0, sfAfterAppend, BLOCK_SIZE + 1234, extra2.length);
          dfs.createSnapshot(snapDir, "s2");
          if (dfs.truncate(sf, 2345)) {
            throw new AssertionError("expected second copy-on-truncate ready=false");
          }
          waitClosed(dfs, sf);
          verifyFile(dfs, new Path("/sc/snap/.snapshot/s1/f.bin"), sfOrig, 3);
          verifyFile(dfs, new Path("/sc/snap/.snapshot/s2/f.bin"), sfAfterAppend, 3);
          verifyFile(dfs, sf, Arrays.copyOf(sfOrig, 2345), 3);
          dfs.deleteSnapshot(snapDir, "s1");
          verifyFile(dfs, new Path("/sc/snap/.snapshot/s2/f.bin"), sfAfterAppend, 3);
          verifyFile(dfs, sf, Arrays.copyOf(sfOrig, 2345), 3);
          dfs.deleteSnapshot(snapDir, "s2");
          verifyFile(dfs, sf, Arrays.copyOf(sfOrig, 2345), 3);
          System.out.println("SCENARIO_OK: testTruncateFollowedByAppendAndSnapshots");

          // 4. TestFileTruncate.testQuotaOnTruncateWithSnapshot
          Path qDir = new Path("/sc/quota");
          dfs.mkdirs(qDir);
          dfs.allowSnapshot(qDir);
          Path qf = new Path(qDir, "qf.bin");
          byte[] qData = payload(5000, 31);
          writeFile(dfs, qf, qData, (short) 3);
          dfs.createSnapshot(qDir, "qs1");
          // Set tight space quota so copy-on-truncate (reserving BLOCK_SIZE * 3) fails
          dfs.setQuota(qDir, HdfsConstants.QUOTA_DONT_SET, 100_000L);
          try {
            dfs.truncate(qf, 1500);
            throw new AssertionError("Expected DSQuotaExceededException on copy-on-truncate");
          } catch (DSQuotaExceededException expected) {
            // ok
          } catch (RemoteException expected) {
            if (!expected.getClassName().contains("DSQuotaExceededException")) {
              throw expected;
            }
          }
          dfs.setQuota(qDir, HdfsConstants.QUOTA_DONT_SET, 10L * BLOCK_SIZE);
          if (dfs.truncate(qf, 1500)) {
            throw new AssertionError("expected copy-on-truncate ready=false");
          }
          waitClosed(dfs, qf);
          ContentSummary cs = dfs.getContentSummary(qDir);
          QuotaUsage qu = dfs.getQuotaUsage(qDir);
          if (cs.getSpaceConsumed() != qu.getSpaceConsumed()) {
            throw new AssertionError("quota/content summary mismatch");
          }
          dfs.deleteSnapshot(qDir, "qs1");
          verifyFile(dfs, qf, Arrays.copyOf(qData, 1500), 3);
          System.out.println("SCENARIO_OK: testQuotaOnTruncateWithSnapshot");

          // 5. TestFileTruncate.testTruncateFailure
          Path failFile = new Path("/sc/fail.bin");
          byte[] failData = payload(4096, 41);
          try (FSDataOutputStream os = dfs.create(failFile, true, 4096, (short) 3, BLOCK_SIZE)) {
            os.write(failData);
            try {
              dfs.truncate(failFile, 0);
              throw new AssertionError("Expected AlreadyBeingCreatedException on open file");
            } catch (IOException expected) {
              assertRemote(expected, "AlreadyBeingCreatedException", "Failed to TRUNCATE_FILE");
            }
          }
          try (FSDataOutputStream os = dfs.append(failFile)) {
            try {
              dfs.truncate(failFile, 0);
              throw new AssertionError("Expected AlreadyBeingCreatedException on appending file");
            } catch (IOException expected) {
              assertRemote(expected, "AlreadyBeingCreatedException", "Failed to TRUNCATE_FILE");
            }
          }
          try {
            dfs.truncate(failFile, -1);
            throw new AssertionError("Expected HadoopIllegalArgumentException on negative len");
          } catch (Exception expected) {
            assertRemote(expected, "HadoopIllegalArgumentException", "Cannot truncate to a negative file size");
          }
          try {
            dfs.truncate(failFile, failData.length + 1);
            throw new AssertionError("Expected HadoopIllegalArgumentException on larger len");
          } catch (Exception expected) {
            assertRemote(expected, "HadoopIllegalArgumentException", "Cannot truncate to a larger file size");
          }
          try {
            dfs.truncate(new Path("/sc"), 0);
            throw new AssertionError("Expected error truncating directory");
          } catch (IOException expected) {
            // ok
          }
          try {
            dfs.truncate(new Path("/sc/does-not-exist"), 0);
            throw new AssertionError("Expected FileNotFoundException");
          } catch (IOException expected) {
            assertRemote(expected, "FileNotFoundException", null);
          }
          System.out.println("SCENARIO_OK: testTruncateFailure");
          break;
        }
        case "setup-dn-death": {
          Path p = new Path("/sc/dn-death.bin");
          byte[] data = payload(BLOCK_SIZE + 5000, 61);
          writeFile(dfs, p, data, (short) 3);
          verifyFile(dfs, p, data, 3);
          System.out.println("SETUP_DN_DEATH_OK");
          break;
        }
        case "run-dn-death": {
          Path p = new Path("/sc/dn-death.bin");
          byte[] data = payload(BLOCK_SIZE + 5000, 61);
          int cut = BLOCK_SIZE + 1444;
          if (dfs.truncate(p, cut)) {
            throw new AssertionError("expected mid-block truncate ready=false with 1 DN dead");
          }
          waitClosed(dfs, p);
          verifyFile(dfs, p, Arrays.copyOf(data, cut), 2);
          System.out.println("SCENARIO_OK: testDataNodeDiesMidRecovery");
          break;
        }
        case "setup-pending": {
          // Prepare two files (in-place + snapshot copy-on-truncate) for restart & failover mid-recovery
          Path pIn = new Path("/sc/pending-inplace.bin");
          writeFile(dfs, pIn, payload(BLOCK_SIZE + 4000, 71), (short) 3);
          Path snapDir = new Path("/sc/pending-snap");
          dfs.mkdirs(snapDir);
          dfs.allowSnapshot(snapDir);
          Path pCot = new Path(snapDir, "cot.bin");
          writeFile(dfs, pCot, payload(BLOCK_SIZE + 4500, 81), (short) 3);
          dfs.createSnapshot(snapDir, "ps1");
          System.out.println("SETUP_PENDING_OK");
          break;
        }
        case "start-pending": {
          // Called while all DNs are stopped: start truncate & verify idempotent retry + conflict
          Path pIn = new Path("/sc/pending-inplace.bin");
          Path pCot = new Path("/sc/pending-snap/cot.bin");
          int cutIn = BLOCK_SIZE + 888;
          int cutCot = BLOCK_SIZE + 999;
          if (dfs.truncate(pIn, cutIn)) {
            throw new AssertionError("expected ready=false while DNs down (in-place)");
          }
          // Idempotent retry with same length -> false, no error
          if (dfs.truncate(pIn, cutIn)) {
            throw new AssertionError("expected idempotent retry ready=false");
          }
          // Conflicting retry with different length -> AlreadyBeingCreatedException
          try {
            dfs.truncate(pIn, cutIn - 10);
            throw new AssertionError("expected AlreadyBeingCreatedException on conflicting retry");
          } catch (IOException expected) {
            assertRemote(expected, "AlreadyBeingCreatedException", "is being truncated");
          }
          if (dfs.truncate(pCot, cutCot)) {
            throw new AssertionError("expected ready=false while DNs down (copy-on-truncate)");
          }
          System.out.println("SCENARIO_OK: testTruncateTwiceTogether_and_PendingStarted");
          break;
        }
        case "finish-pending": {
          waitLiveDns(dfs, 3);
          Thread.sleep(1000);
          Path pIn = new Path("/sc/pending-inplace.bin");
          Path pCot = new Path("/sc/pending-snap/cot.bin");
          dfs.recoverLease(pIn);
          dfs.recoverLease(pCot);
          waitClosed(dfs, pIn);
          waitClosed(dfs, pCot);
          verifyFile(dfs, pIn, Arrays.copyOf(payload(BLOCK_SIZE + 4000, 71), BLOCK_SIZE + 888), 3);
          verifyFile(dfs, pCot, Arrays.copyOf(payload(BLOCK_SIZE + 4500, 81), BLOCK_SIZE + 999), 3);
          verifyFile(dfs, new Path("/sc/pending-snap/.snapshot/ps1/cot.bin"),
              payload(BLOCK_SIZE + 4500, 81), 3);
          System.out.println("SCENARIO_OK: finishPendingRecovery");
          break;
        }
        case "setup-failover": {
          Path pIn = new Path("/sc/fo-inplace.bin");
          writeFile(dfs, pIn, payload(BLOCK_SIZE + 3500, 91), (short) 3);
          Path snapDir = new Path("/sc/fo-snap");
          dfs.mkdirs(snapDir);
          dfs.allowSnapshot(snapDir);
          Path pCot = new Path(snapDir, "cot.bin");
          writeFile(dfs, pCot, payload(BLOCK_SIZE + 3800, 97), (short) 3);
          dfs.createSnapshot(snapDir, "fs1");
          System.out.println("SETUP_FAILOVER_OK");
          break;
        }
        case "start-failover": {
          Path pIn = new Path("/sc/fo-inplace.bin");
          Path pCot = new Path("/sc/fo-snap/cot.bin");
          if (dfs.truncate(pIn, BLOCK_SIZE + 654)) {
            throw new AssertionError("expected ready=false for failover in-place");
          }
          if (dfs.truncate(pCot, BLOCK_SIZE + 765)) {
            throw new AssertionError("expected ready=false for failover copy-on-truncate");
          }
          System.out.println("START_FAILOVER_OK");
          break;
        }
        case "finish-failover": {
          waitLiveDns(dfs, 3);
          Thread.sleep(1000);
          Path pIn = new Path("/sc/fo-inplace.bin");
          Path pCot = new Path("/sc/fo-snap/cot.bin");
          dfs.recoverLease(pIn);
          dfs.recoverLease(pCot);
          waitClosed(dfs, pIn);
          waitClosed(dfs, pCot);
          verifyFile(dfs, pIn, Arrays.copyOf(payload(BLOCK_SIZE + 3500, 91), BLOCK_SIZE + 654), 3);
          verifyFile(dfs, pCot, Arrays.copyOf(payload(BLOCK_SIZE + 3800, 97), BLOCK_SIZE + 765), 3);
          verifyFile(dfs, new Path("/sc/fo-snap/.snapshot/fs1/cot.bin"),
              payload(BLOCK_SIZE + 3800, 97), 3);
          System.out.println("SCENARIO_OK: testFailoverDuringRecovery");
          break;
        }
        default:
          throw new IllegalArgumentException("Unknown mode: " + mode);
      }
    }
  }
}
