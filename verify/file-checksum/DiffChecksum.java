import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.HdfsFileStatus;
import java.net.URI;
import java.util.*;

public class DiffChecksum {
  static String hex(byte[] b) {
    StringBuilder s = new StringBuilder();
    for (byte x : b) s.append(String.format("%02x", x & 255));
    return s.toString();
  }

  static Configuration conf(String uri, String mode, String type) {
    Configuration c = new Configuration();
    c.set("fs.defaultFS", uri);
    c.set("dfs.checksum.combine.mode", mode);
    c.set("dfs.checksum.type", type);
    c.setInt("dfs.bytes-per-checksum", 512);
    return c;
  }

  static int blocks(DistributedFileSystem fs, Path p) throws Exception {
    FileStatus st = fs.getFileStatus(p);
    if (st.getLen() == 0) return 0;
    return fs.getClient().getLocatedBlocks(p.toUri().getPath(), 0, st.getLen()).getLocatedBlocks().size();
  }

  static void write(String uri, String name, long size, long blockSize, String type) throws Exception {
    Configuration c = conf(uri, "MD5MD5CRC", type);
    try (FileSystem fs = FileSystem.newInstance(new URI(uri), c)) {
      Path p = new Path(name);
      try (FSDataOutputStream out = fs.create(p, true, 65536, (short) 1, blockSize)) {
        byte[] buf = new byte[65536];
        long seed = 0x1234567L + size;
        long left = size;
        while (left > 0) {
          int n = (int) Math.min(left, buf.length);
          for (int i = 0; i < n; i++) {
            seed = (seed * 6364136223846793005L + 1442695040888963407L);
            buf[i] = (byte) (seed >>> 33);
          }
          out.write(buf, 0, n);
          left -= n;
        }
      }
      System.out.println("CREATED " + name + " " + size + " B blocksize=" + blockSize
          + " B blocks=" + blocks((DistributedFileSystem) fs, p));
    }
  }

  public static void main(String[] args) throws Exception {
    String uri = args[1];
    if (args[0].equals("create")) {
      long mib = 1024L * 1024L;
      long bs = 128L * mib;
      long[] sizes = {0, 1, 512, 513, 135000};
      for (long n : sizes) write(uri, "/cs/f-" + n, n, bs, "CRC32C");
      write(uri, "/cs/one-full-block", bs, bs, "CRC32C");
      write(uri, "/cs/two-blocks-partial", bs + 12345, bs, "CRC32C");
      write(uri, "/cs/crc32", 70001, bs, "CRC32");
      long[] more = {0, 65536, 131072, 196609, 262144, 327680 + 7};
      for (int i = 1; i < more.length; i++)
        write(uri, "/cs/small-" + more[i], more[i], 65536, "CRC32C");
      write(uri, "/ez/checksum-empty", 0, bs, "CRC32C");
      write(uri, "/ez/checksum", 3 * 65536 + 789, 65536, "CRC32C");

      Configuration c = conf(uri, "MD5MD5CRC", "CRC32C");
      try (FileSystem fs = FileSystem.newInstance(new URI(uri), c)) {
        DistributedFileSystem dfs = (DistributedFileSystem) fs;
        dfs.allowSnapshot(new Path("/cs"));
        dfs.createSnapshot(new Path("/cs"), "s1");
        try (FSDataOutputStream out = fs.append(new Path("/cs/f-513"))) {
          out.write(new byte[] {1, 2, 3, 4, 5});
        }
        Path truncated = new Path("/cs/small-262144");
        if (!dfs.truncate(truncated, 70000)) {
          for (int i = 0; i < 100 && !dfs.recoverLease(truncated); i++) Thread.sleep(100);
        }
        write(uri, "/concat-a", 65536, 65536, "CRC32C");
        write(uri, "/concat-b", 1234, 65536, "CRC32C");
        dfs.concat(new Path("/concat-a"), new Path[] {new Path("/concat-b")});
        dfs.rename(new Path("/concat-a"), new Path("/cs/concatenated"));
        write(uri, "/cs/three-blocks", 2L * 128L * 1024L * 1024L + 512L, 128L * 1024L * 1024L, "CRC32C");
      }
      return;
    }
    if (args[0].equals("create-striped")) {
      Configuration c = conf(uri, "MD5MD5CRC", "CRC32C");
      try (FileSystem fs = FileSystem.newInstance(new URI(uri), c)) {
        DistributedFileSystem dfs = (DistributedFileSystem) fs;
        dfs.mkdirs(new Path("/striped"));
        new org.apache.hadoop.hdfs.client.HdfsAdmin(new URI(uri), c)
            .setErasureCodingPolicy(new Path("/striped"), "RS-3-2-1024k");
        write(uri, "/striped/empty", 0, 128L * 1024 * 1024, "CRC32C");
        write(uri, "/striped/one-cell", 1024, 6L * 1024 * 1024, "CRC32C");
        write(uri, "/striped/partial-cells", 2L * 1024 * 1024 + 777, 6L * 1024 * 1024, "CRC32C");
        write(uri, "/striped/multi-group", 6L * 1024 * 1024 + 4097, 6L * 1024 * 1024, "CRC32C");
      }
      return;
    }
    if (args[0].equals("list")) {
      Configuration c = conf(uri, "MD5MD5CRC", "CRC32C");
      try (FileSystem fs = FileSystem.newInstance(new URI(uri), c)) {
        for (int i = 2; i < args.length; i++) {
          Path dir = new Path(args[i]);
          if (!fs.exists(dir)) continue;
          for (FileStatus st : fs.listStatus(dir)) {
            if (st.isFile()) System.out.println("FILE " + st.getPath().toUri().getPath());
          }
        }
      }
      return;
    }
    if (args[0].equals("checksum")) {
      String mode = args[2];
      Configuration c = conf(uri, mode, "CRC32C");
      try (FileSystem fs = FileSystem.newInstance(new URI(uri), c)) {
        for (int i = 3; i < args.length; i++) {
          try {
            FileChecksum s = fs.getFileChecksum(new Path(args[i]));
            if (s == null) System.out.println("SUM " + args[i] + " null null");
            else System.out.println("SUM " + args[i] + " " + s.getAlgorithmName() + " " + hex(s.getBytes()));
          } catch (Exception e) {
            System.out.println("SUM " + args[i] + " ERROR " + e.getClass().getSimpleName() + ":" +
                String.valueOf(e.getMessage()).replace('\n', ' '));
          }
        }
      }
      return;
    }
    throw new IllegalArgumentException(args[0]);
  }
}
