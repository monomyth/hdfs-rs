import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.net.URI;
import java.security.MessageDigest;
import java.util.Properties;
import java.util.Random;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;

public class JavaRollbackCheck {
  private static byte[] pattern(int len, long seed) {
    byte[] out = new byte[len];
    new Random(seed).nextBytes(out);
    return out;
  }

  private static String sha256(byte[] data) throws Exception {
    MessageDigest md = MessageDigest.getInstance("SHA-256");
    byte[] digest = md.digest(data);
    StringBuilder sb = new StringBuilder();
    for (byte b : digest) {
      sb.append(String.format("%02x", b));
    }
    return sb.toString();
  }

  private static byte[] readAll(DistributedFileSystem dfs, Path p) throws Exception {
    try (InputStream in = dfs.open(p);
         ByteArrayOutputStream out = new ByteArrayOutputStream()) {
      byte[] buf = new byte[65536];
      int n;
      while ((n = in.read(buf)) >= 0) {
        out.write(buf, 0, n);
      }
      return out.toByteArray();
    }
  }

  private static Properties readVersion(File file) throws Exception {
    Properties props = new Properties();
    try (FileInputStream in = new FileInputStream(file)) {
      props.load(in);
    }
    return props;
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 3) {
      System.err.println("Usage: JavaRollbackCheck <write|verify> <confDir> <dnDataDir>");
      System.exit(2);
    }
    String mode = args[0];
    String confDir = args[1];
    File dnDataDir = new File(args[2]);

    Configuration conf = new Configuration(false);
    conf.addResource(new Path(confDir, "core-site.xml"));
    conf.addResource(new Path(confDir, "hdfs-site.xml"));
    conf.setLong("dfs.blocksize", 1048576L); // 1 MiB blocks
    conf.setBoolean("dfs.support.append", true);

    byte[] smallBytes = pattern(200 * 1024 + 137, 1001L);
    byte[] multiBytes = pattern(2 * 1024 * 1024 + 333 * 1024 + 19, 2002L);
    byte[] appendPart1 = pattern(120 * 1024 + 53, 3003L);
    byte[] appendPart2 = pattern(80 * 1024 + 71, 3004L);
    byte[] appendedBytes = new byte[appendPart1.length + appendPart2.length];
    System.arraycopy(appendPart1, 0, appendedBytes, 0, appendPart1.length);
    System.arraycopy(appendPart2, 0, appendedBytes, appendPart1.length, appendPart2.length);

    byte[] hflushPart1 = pattern(70 * 1024 + 31, 4001L);
    byte[] hsyncPart2 = pattern(50 * 1024 + 17, 4002L);
    byte[] inProgressBytes = new byte[hflushPart1.length + hsyncPart2.length];
    System.arraycopy(hflushPart1, 0, inProgressBytes, 0, hflushPart1.length);
    System.arraycopy(hsyncPart2, 0, inProgressBytes, hflushPart1.length, hsyncPart2.length);

    DistributedFileSystem dfs = (DistributedFileSystem) DistributedFileSystem.get(
        new URI(conf.get("fs.defaultFS")), conf);

    if ("write".equals(mode)) {
      DatanodeInfo[] live = dfs.getDataNodeStats(DatanodeReportType.LIVE);
      if (live.length != 1) {
        throw new AssertionError("expected 1 live Rust DN, got " + live.length);
      }
      String rustUuid = live[0].getDatanodeUuid();

      try (FSDataOutputStream out = dfs.create(new Path("/finalized-small.bin"), true)) {
        out.write(smallBytes);
      }
      try (FSDataOutputStream out = dfs.create(new Path("/finalized-multi.bin"), true)) {
        out.write(multiBytes);
      }
      try (FSDataOutputStream out = dfs.create(new Path("/appended.bin"), true)) {
        out.write(appendPart1);
      }
      try (FSDataOutputStream out = dfs.append(new Path("/appended.bin"))) {
        out.write(appendPart2);
      }

      // Open an in-progress file, hflush part 1, verify concurrent read, hsync part 2,
      // and leave the stream unclosed so the block stays in rbw/ when Rust DN stops.
      FSDataOutputStream inProg = dfs.create(new Path("/inprogress-hflush.bin"), true);
      inProg.write(hflushPart1);
      inProg.hflush();
      byte[] seenAfterHflush = readAll(dfs, new Path("/inprogress-hflush.bin"));
      if (!sha256(seenAfterHflush).equals(sha256(hflushPart1))) {
        throw new AssertionError("hflush concurrent read mismatch on Rust DN: got "
            + seenAfterHflush.length + " bytes, expected " + hflushPart1.length);
      }
      inProg.write(hsyncPart2);
      inProg.hsync();

      Properties ver = readVersion(new File(dnDataDir, "current/VERSION"));
      if (!rustUuid.equals(ver.getProperty("datanodeUuid"))) {
        throw new AssertionError("VERSION datanodeUuid mismatch: " + ver.getProperty("datanodeUuid")
            + " vs NN " + rustUuid);
      }
      System.out.println("RUST_UUID=" + rustUuid);
      System.out.println("RUST_STORAGE_ID=" + ver.getProperty("storageID"));
      System.out.println("RUST_CLUSTER_ID=" + ver.getProperty("clusterID"));
      System.out.println("WRITE_PHASE_OK");
      // Exit directly without closing inProg so the block remains RBW on disk.
      Runtime.getRuntime().halt(0);
    } else if ("verify".equals(mode)) {
      String wantUuid = System.getenv("WANT_UUID");
      String wantStorageId = System.getenv("WANT_STORAGE_ID");

      DatanodeInfo[] live = dfs.getDataNodeStats(DatanodeReportType.LIVE);
      DatanodeInfo[] dead = dfs.getDataNodeStats(DatanodeReportType.DEAD);
      if (live.length != 1) {
        throw new AssertionError("expected 1 live Java DN, got " + live.length);
      }
      if (dead.length != 0) {
        throw new AssertionError("expected 0 dead DNs, got " + dead.length);
      }
      if (!wantUuid.equals(live[0].getDatanodeUuid())) {
        throw new AssertionError("Java DN UUID mismatch: got " + live[0].getDatanodeUuid()
            + " want " + wantUuid);
      }

      Properties ver = readVersion(new File(dnDataDir, "current/VERSION"));
      if (!wantUuid.equals(ver.getProperty("datanodeUuid"))) {
        throw new AssertionError("VERSION datanodeUuid changed after Java startup: "
            + ver.getProperty("datanodeUuid") + " vs " + wantUuid);
      }
      if (!wantStorageId.equals(ver.getProperty("storageID"))) {
        throw new AssertionError("VERSION storageID changed after Java startup: "
            + ver.getProperty("storageID") + " vs " + wantStorageId);
      }

      // Verify all finalized + appended files exist on the Java DN and read back identically
      String[] paths = {"/finalized-small.bin", "/finalized-multi.bin", "/appended.bin"};
      byte[][] expected = {smallBytes, multiBytes, appendedBytes};
      int totalBlocks = 0;
      for (int i = 0; i < paths.length; i++) {
        Path p = new Path(paths[i]);
        LocatedBlocks lbs = dfs.getClient().getLocatedBlocks(paths[i], 0, Long.MAX_VALUE);
        for (LocatedBlock lb : lbs.getLocatedBlocks()) {
          if (lb.getLocations().length != 1
              || !wantUuid.equals(lb.getLocations()[0].getDatanodeUuid())) {
            throw new AssertionError("Block of " + paths[i] + " not reported by Java DN");
          }
          totalBlocks++;
        }
        byte[] got = readAll(dfs, p);
        if (!sha256(got).equals(sha256(expected[i]))) {
          throw new AssertionError("SHA-256 mismatch on " + paths[i]
              + ": got " + got.length + " bytes, expected " + expected[i].length);
        }
      }

      // Recover lease on the RBW in-progress file and verify Java DN recovered + serves its bytes
      Path inProgPath = new Path("/inprogress-hflush.bin");
      boolean recovered = false;
      for (int attempt = 0; attempt < 30; attempt++) {
        if (dfs.recoverLease(inProgPath)) {
          recovered = true;
          break;
        }
        Thread.sleep(500);
      }
      if (!recovered) {
        throw new AssertionError("recoverLease did not complete for /inprogress-hflush.bin");
      }
      byte[] gotInProg = readAll(dfs, inProgPath);
      if (!sha256(gotInProg).equals(sha256(inProgressBytes))) {
        throw new AssertionError("SHA-256 mismatch on recovered /inprogress-hflush.bin: got "
            + gotInProg.length + " bytes, expected " + inProgressBytes.length);
      }
      totalBlocks++;

      System.out.println("JAVA_UUID=" + live[0].getDatanodeUuid());
      System.out.println("JAVA_STORAGE_ID=" + ver.getProperty("storageID"));
      System.out.println("VERIFIED_BLOCKS=" + totalBlocks);
      System.out.println("JAVA_ROLLBACK_PASS");
      dfs.close();
    } else {
      throw new IllegalArgumentException("Unknown mode: " + mode);
    }
  }
}
