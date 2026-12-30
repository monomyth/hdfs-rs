import java.io.*;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.*;

public class DiffWriteBugs {
  static byte[] data(int n) {
    byte[] b = new byte[n];
    for (int i = 0; i < n; i++) b[i] = (byte) ('a' + (i * 7 + i / 251) % 26);
    return b;
  }
  static String err(Throwable t) {
    StringWriter sw = new StringWriter();
    t.printStackTrace(new PrintWriter(sw));
    String s = sw.toString();
    return s.length() > 1500 ? s.substring(0, 1500) : s;
  }
  static String readAll(FileSystem fs, Path p) {
    try (FSDataInputStream in = fs.open(p)) {
      ByteArrayOutputStream bo = new ByteArrayOutputStream();
      byte[] buf = new byte[65536];
      int n;
      while ((n = in.read(buf)) > 0) bo.write(buf, 0, n);
      byte[] got = bo.toByteArray();
      return got.length + "B";
    } catch (Throwable t) { return "read error " + t; }
  }
  static boolean matches(FileSystem fs, Path p, byte[] want) throws Exception {
    try (FSDataInputStream in = fs.open(p)) {
      ByteArrayOutputStream bo = new ByteArrayOutputStream();
      byte[] buf = new byte[65536];
      int n;
      while ((n = in.read(buf)) > 0) bo.write(buf, 0, n);
      return Arrays.equals(bo.toByteArray(), want);
    }
  }
  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration();
    conf.addResource(new File(args[0], "core-site.xml").toURI().toURL());
    conf.addResource(new File(args[0], "hdfs-site.xml").toURI().toURL());
    short repl = Short.parseShort(args.length > 1 ? args[1] : "1");
    DistributedFileSystem fs = (DistributedFileSystem) FileSystem.get(conf);
    String tag = args.length > 2 ? args[2] : "";
    // 1. repeated hsync with no new data
    try {
      Path p = new Path("/wb" + tag + "/hsync");
      fs.mkdirs(p.getParent());
      FSDataOutputStream o = fs.create(p, true, 4096, repl, 262144);
      o.write(data(1000));
      o.hsync();
      System.out.println("hsync1 ok");
      o.hsync();
      System.out.println("hsync2 ok");
      o.hsync();
      System.out.println("hsync3 ok");
      o.write(data(500));
      o.hsync();
      System.out.println("hsync4 after write ok");
      o.close();
      byte[] want = new byte[1500];
      System.arraycopy(data(1000), 0, want, 0, 1000);
      System.arraycopy(data(500), 0, want, 1000, 500);
      System.out.println("hsync content ok=" + matches(fs, p, want));
    } catch (Throwable t) { System.out.println("HSYNC FAIL " + err(t)); }
    // 1b. repeated hsync on append
    try {
      Path p = new Path("/wb" + tag + "/hsync_append");
      fs.mkdirs(p.getParent());
      try (FSDataOutputStream o = fs.create(p, true, 4096, repl, 262144)) { o.write(data(700)); }
      FSDataOutputStream o = fs.append(p);
      o.hsync();
      System.out.println("append hsync1 ok");
      o.write(data(300));
      o.hsync();
      System.out.println("append hsync2 ok");
      o.hsync();
      System.out.println("append hsync3 ok");
      o.close();
      System.out.println("append hsync len " + fs.getFileStatus(p).getLen());
    } catch (Throwable t) { System.out.println("APPEND HSYNC FAIL " + err(t)); }
    // 2. 130000 bytes no flush, block 262144
    for (long bs : new long[]{262144, 131072, 196608, 1048576, 134217728}) {
      try {
        Path p = new Path("/wb" + tag + "/w130k_" + bs);
        fs.mkdirs(p.getParent());
        FSDataOutputStream o = fs.create(p, true, 4096, repl, bs);
        o.write(data(130000));
        o.close();
        System.out.println("w130k bs=" + bs + " ok len=" + fs.getFileStatus(p).getLen() + " content=" + matches(fs, p, data(130000)));
      } catch (Throwable t) { System.out.println("W130K bs=" + bs + " FAIL " + err(t)); }
    }
    // 2b. exact open-file harness partial scenario
    try {
      Path p = new Path("/wb" + tag + "/partial");
      fs.mkdirs(p.getParent());
      FSDataOutputStream o = fs.create(p, false, Integer.parseInt(System.getProperty("buf", "65536")), repl, 262144L);
      o.write(data(130000));
      Thread.sleep(800);
      System.out.println("partial read while open: " + readAll(fs, p));
      o.hflush();
      System.out.println("partial hflush ok len=" + fs.getFileStatus(p).getLen());
      o.close();
      System.out.println("partial closed ok content=" + matches(fs, p, data(130000)));
    } catch (Throwable t) { System.out.println("PARTIAL FAIL " + err(t)); }
    // 2c. small writes of 4096 totalling 130000
    try {
      Path p = new Path("/wb" + tag + "/partial_small");
      FSDataOutputStream o = fs.create(p, false, Integer.parseInt(System.getProperty("buf", "65536")), repl, 262144L);
      byte[] d = data(130000);
      for (int off = 0; off < d.length; off += 4096) o.write(d, off, Math.min(4096, d.length - off));
      o.hflush();
      o.close();
      System.out.println("partial small writes ok content=" + matches(fs, p, d));
    } catch (Throwable t) { System.out.println("PARTIAL SMALL FAIL " + err(t)); }
    // 3. append to snapshotted file
    try {
      Path d = new Path("/wb" + tag + "/snapdir");
      fs.mkdirs(d);
      fs.allowSnapshot(d);
      Path p = new Path(d, "f");
      try (FSDataOutputStream o = fs.create(p, true, 4096, repl, 262144)) { o.write(data(100000)); }
      fs.createSnapshot(d, "s1");
      try (FSDataOutputStream o = fs.append(p)) { o.write(data(5000)); }
      LocatedBlocks lb = fs.getClient().getLocatedBlocks(p.toString(), 0, Long.MAX_VALUE);
      StringBuilder sb = new StringBuilder();
      for (LocatedBlock b : lb.getLocatedBlocks()) sb.append(b.getBlockSize()).append(",");
      byte[] want = new byte[105000];
      System.arraycopy(data(100000), 0, want, 0, 100000);
      System.arraycopy(data(5000), 0, want, 100000, 5000);
      System.out.println("snap append blocks=[" + sb + "] content=" + matches(fs, p, want));
      Path sp = new Path(new Path(d, ".snapshot/s1"), "f");
      System.out.println("snapshot content=" + matches(fs, sp, data(100000)));
      // append with NEW_BLOCK
      Path pn = new Path(d, "n");
      try (FSDataOutputStream o = fs.create(pn, true, 4096, repl, 262144)) { o.write(data(100000)); }
      fs.createSnapshot(d, "s2");
      try (FSDataOutputStream o = ((DistributedFileSystem) fs).append(pn, EnumSet.of(CreateFlag.APPEND, CreateFlag.NEW_BLOCK), 4096, null)) { o.write(data(5000)); }
      LocatedBlocks lb2 = fs.getClient().getLocatedBlocks(pn.toString(), 0, Long.MAX_VALUE);
      StringBuilder sb2 = new StringBuilder();
      for (LocatedBlock b : lb2.getLocatedBlocks()) sb2.append(b.getBlockSize()).append(",");
      System.out.println("snap append NEW_BLOCK blocks=[" + sb2 + "] len=" + fs.getFileStatus(pn).getLen());
      // delete snapshot then append again? skip
      // repeated hsync on chunk boundary
      Path pc = new Path("/wb" + tag + "/hsync_aligned");
      FSDataOutputStream o = fs.create(pc, true, 4096, repl, 262144);
      o.write(data(1024));
      o.hsync();
      o.hsync();
      o.hsync();
      o.close();
      System.out.println("hsync aligned ok content=" + matches(fs, pc, data(1024)));
      // hsync after hflush with partial chunk
      Path pf = new Path("/wb" + tag + "/hflush_hsync");
      o = fs.create(pf, true, 4096, repl, 262144);
      o.write(data(700));
      o.hflush();
      o.hsync();
      o.hflush();
      o.hsync();
      o.close();
      System.out.println("hflush hsync ok content=" + matches(fs, pf, data(700)));
    } catch (Throwable t) { System.out.println("SNAP APPEND FAIL " + err(t)); }
    fs.close();
    System.exit(0);
  }
}
