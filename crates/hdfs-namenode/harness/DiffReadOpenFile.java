import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.hdfs.*;
import org.apache.hadoop.hdfs.protocol.*;
import org.apache.hadoop.ipc.RPC;

public class DiffReadOpenFile {
  static final Gson GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();
  static final int BLOCK = 65536;
  static final Map<String, Object> out = new LinkedHashMap<>();
  static Configuration conf;
  static String web;
  static String confDir;
  static DFSClient reader;
  static final ExecutorService EXEC = Executors.newCachedThreadPool(r -> {
    Thread t = new Thread(r); t.setDaemon(true); return t;
  });

  interface Op { Object run() throws Exception; }

  static Object checked(Op op) {
    Future<Object> f = EXEC.submit(op::run);
    try {
      return f.get(8, TimeUnit.SECONDS);
    } catch (TimeoutException e) {
      f.cancel(true);
      return Collections.singletonMap("error", "timeout");
    } catch (ExecutionException e) {
      Throwable t = e.getCause();
      System.err.println(t);
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("error", t.getClass().getSimpleName());
      return m;
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  static void record(String key, Op op) {
    Object value = checked(op);
    out.put(key, value);
    System.err.println(key + " = " + new Gson().toJson(value));
  }

  static byte[] data(int n) {
    byte[] b = new byte[n];
    for (int i = 0; i < n; i++) b[i] = (byte) ('a' + (i * 7 + i / 251) % 26);
    return b;
  }

  static Object summary(byte[] b) throws Exception {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("bytes", b.length);
    StringBuilder s = new StringBuilder();
    for (byte x : MessageDigest.getInstance("SHA-256").digest(b)) s.append(String.format("%02x", x & 255));
    m.put("sha256_prefix", s.substring(0, 16));
    return m;
  }

  static Map<String, Object> block(LocatedBlock b) {
    if (b == null) return null;
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("offset", b.getStartOffset());
    m.put("length", b.getBlockSize());
    m.put("datanodes", b.getLocations().length);
    m.put("storage_entries", b.getStorageIDs() == null ? 0 : b.getStorageIDs().length);
    m.put("has_token", b.getBlockToken() != null && b.getBlockToken().getIdentifier() != null
        && b.getBlockToken().getIdentifier().length > 0);
    m.put("corrupt", b.isCorrupt());
    return m;
  }

  static byte[] http(String path, int offset, int length) throws Exception {
    String q = web + "/webhdfs/v1" + path + "?op=OPEN&user.name=hdfs&offset=" + offset;
    if (length >= 0) q += "&length=" + length;
    URL url = new URL(q);
    for (int i = 0; i < 5; i++) {
      HttpURLConnection c = (HttpURLConnection) url.openConnection();
      c.setInstanceFollowRedirects(false);
      c.setConnectTimeout(5000);
      c.setReadTimeout(5000);
      int code = c.getResponseCode();
      if (code >= 300 && code < 400) {
        url = new URL(url, c.getHeaderField("Location"));
        c.disconnect();
        continue;
      }
      try {
        if (code != 200) throw new IOException("HTTP " + code);
        try (InputStream in = c.getInputStream()) { return in.readAllBytes(); }
      } finally { c.disconnect(); }
    }
    throw new IOException("too many redirects");
  }

  static byte[] command(List<String> args) throws Exception {
    ProcessBuilder pb = new ProcessBuilder(args);
    pb.environment().put("HADOOP_CONF_DIR", confDir);
    pb.environment().put("HADOOP_USER_NAME", "hdfs");
    pb.redirectError(ProcessBuilder.Redirect.INHERIT);
    Process p = pb.start();
    try {
      ByteArrayOutputStream buf = new ByteArrayOutputStream();
      byte[] chunk = new byte[8192];
      int n;
      while ((n = p.getInputStream().read(chunk)) >= 0) buf.write(chunk, 0, n);
      int rc = p.waitFor();
      if (rc != 0) throw new IllegalStateException("command exit " + rc);
      return buf.toByteArray();
    } finally {
      if (p.isAlive()) p.destroyForcibly();
    }
  }

  static short replication() {
    String value = System.getenv("REPL");
    return value == null ? (short) 1 : Short.parseShort(value);
  }

  static FSDataOutputStream create(DistributedFileSystem fs, String name) throws Exception {
    return fs.create(new Path(name), false, 65536, replication(), BLOCK);
  }

  static void snapshot(String path, String label) {
    String k = path.substring(1) + "." + label + ".";
    record(k + "locations", () -> {
      LocatedBlocks l = reader.getNamenode().getBlockLocations(path, 0, Long.MAX_VALUE);
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("file_length", l.getFileLength());
      m.put("under_construction", l.isUnderConstruction());
      m.put("last_block_complete", l.isLastBlockComplete());
      List<Object> blocks = new ArrayList<>();
      for (LocatedBlock b : l.getLocatedBlocks()) blocks.add(block(b));
      m.put("blocks", blocks);
      m.put("last_block", block(l.getLastLocatedBlock()));
      return m;
    });
    record(k + "visible_lengths", () -> {
      LocatedBlocks l = reader.getNamenode().getBlockLocations(path, 0, Long.MAX_VALUE);
      LocatedBlock b = l.getLastLocatedBlock();
      List<Object> lens = new ArrayList<>();
      if (b != null) {
        for (DatanodeInfo d : b.getLocations()) {
          ClientDatanodeProtocol p = DFSUtilClient.createClientDatanodeProtocolProxy(d, conf, 5000, false, b);
          try {
            lens.add(p.getReplicaVisibleLength(b.getBlock()));
          } catch (org.apache.hadoop.ipc.RemoteException e) {
            if ("org.apache.hadoop.hdfs.server.datanode.ReplicaNotFoundException".equals(e.getClassName())) {
              lens.add("replica not found");
            } else {
              throw e;
            }
          } finally { RPC.stopProxy(p); }
        }
      }
      return lens;
    });
    record(k + "cat", () -> {
      try (DFSInputStream in = reader.open(path)) { return summary(in.readAllBytes()); }
    });
    record(k + "positional_and_seek", () -> {
      try (DFSInputStream in = reader.open(path)) {
        Map<String, Object> m = new LinkedHashMap<>();
        long len = in.getFileLength();
        m.put("visible_file_length", len);
        for (long pos : new long[] {0, 100, BLOCK - 10, BLOCK, len}) {
          byte[] b = new byte[20];
          int n = in.read(pos, b, 0, b.length);
          m.put("read_at_" + pos, n < 0 ? -1 : summary(Arrays.copyOf(b, n)));
        }
        long seek = Math.max(0, len - 13);
        in.seek(seek);
        m.put("seek_tail", summary(in.readAllBytes()));
        return m;
      }
    });
    record(k + "webhdfs", () -> summary(http(path, 0, -1)));
    if (!path.equals("/empty") && !(path.equals("/unflushed") && label.equals("small_write"))) {
      record(k + "webhdfs_range", () -> summary(http(path, 10, 37)));
    }
    if (!path.equals("/empty")) {
      record(k + "webhdfs_locations", () -> {
        URL url = new URL(web + "/webhdfs/v1" + path
            + "?op=GET_BLOCK_LOCATIONS&user.name=hdfs&offset=0&length=" + Long.MAX_VALUE);
        try (InputStream in = url.openStream()) {
          com.google.gson.JsonObject root = com.google.gson.JsonParser.parseString(
              new String(in.readAllBytes(), StandardCharsets.UTF_8)).getAsJsonObject()
              .getAsJsonObject("LocatedBlocks");
          Map<String, Object> m = new LinkedHashMap<>();
          m.put("fileLength", root.get("fileLength").getAsLong());
          m.put("isLastBlockComplete", root.get("isLastBlockComplete").getAsBoolean());
          m.put("isUnderConstruction", root.get("isUnderConstruction").getAsBoolean());
          return m;
        }
      });
    }
    if (runRustCli()) {
        record(k + "rust_cli_cat", () -> summary(command(Arrays.asList(
            System.getenv("HDFS_CLI_BIN"), "dfs", "-cat", conf.get("fs.defaultFS") + path))));
    }
  }

  static boolean runRustCli() {
    return !"0".equals(System.getenv("RUN_RUST_CLI"));
  }

  static void write(FSDataOutputStream o, int from, int to) throws IOException {
    byte[] b = data(to);
    o.write(b, from, to - from);
  }

  // Packet timing can differ between runs, so require a non-empty prefix
  // of the written data rather than one exact length.
  static Object prefix(byte[] actual, byte[] expected) {
    return actual.length > 0 && actual.length <= expected.length
        && Arrays.equals(actual, Arrays.copyOf(expected, actual.length));
  }

  static void awaitVisible(String path, long expected) throws Exception {
    long deadline = System.currentTimeMillis() + 5000;
    while (System.currentTimeMillis() < deadline) {
      LocatedBlocks l = reader.getNamenode().getBlockLocations(path, 0, Long.MAX_VALUE);
      long total = l.getFileLength();
      if (!l.isLastBlockComplete()) total = l.getLastLocatedBlock() == null ? total : l.getLastLocatedBlock().getStartOffset();
      LocatedBlock b = l.getLastLocatedBlock();
      if (!l.isLastBlockComplete() && b != null) {
        DatanodeInfo[] dns = b.getLocations();
        for (DatanodeInfo d : dns) {
          ClientDatanodeProtocol p = DFSUtilClient.createClientDatanodeProtocolProxy(d, conf, 5000, false, b);
          try { total += p.getReplicaVisibleLength(b.getBlock()); break; }
          catch (IOException ignored) { }
          finally { RPC.stopProxy(p); }
        }
      }
      if (total >= expected) return;
      Thread.sleep(100);
    }
    System.err.println("timed out waiting for visible data in " + path + ": " + expected);
  }

  static void awaitAllVisible(String path, long expected) throws Exception {
    long deadline = System.currentTimeMillis() + 5000;
    while (System.currentTimeMillis() < deadline) {
      LocatedBlocks l = reader.getNamenode().getBlockLocations(path, 0, Long.MAX_VALUE);
      LocatedBlock b = l.getLastLocatedBlock();
      boolean all = b != null && b.getLocations().length == replication();
      if (all) {
        for (DatanodeInfo d : b.getLocations()) {
          ClientDatanodeProtocol p = DFSUtilClient.createClientDatanodeProtocolProxy(d, conf, 5000, false, b);
          try { all &= p.getReplicaVisibleLength(b.getBlock()) >= expected; }
          catch (IOException e) { all = false; }
          finally { RPC.stopProxy(p); }
        }
      }
      if (all) return;
      Thread.sleep(100);
    }
    System.err.println("timed out waiting for all replicas of " + path + ": " + expected);
  }

  static void run(String output) throws Exception {
    try (DistributedFileSystem writer = (DistributedFileSystem) FileSystem.newInstance(conf)) {
      reader = new DFSClient(URI.create(conf.get("fs.defaultFS")), conf);
      {
        String path = "/empty";
        FSDataOutputStream o = create(writer, path);
        snapshot(path, "open");
        o.close();
        snapshot(path, "closed");
      }
      {
        String path = "/flushed";
        FSDataOutputStream o = create(writer, path);
        write(o, 0, 700);
        o.hflush();
        snapshot(path, "hflush");
        write(o, 700, 1731);
        o.hsync();
        snapshot(path, "hsync");
        if (runRustCli()) {
            record("flushed.hsync.rust_cli_tail", () -> summary(command(Arrays.asList(
                System.getenv("HDFS_CLI_BIN"), "dfs", "-tail", conf.get("fs.defaultFS") + path))));
        }
        o.close();
        snapshot(path, "closed");
        o = writer.append(new Path(path));
        snapshot(path, "append_open");
        write(o, 1731, 2500);
        o.hflush();
        snapshot(path, "append_hflush");
        o.close();
        snapshot(path, "append_closed");
      }
      {
        String path = "/multi";
        FSDataOutputStream o = create(writer, path);
        write(o, 0, BLOCK * 2 + 1234);
        o.hflush();
        snapshot(path, "hflush");
        o.close();
        snapshot(path, "closed");
      }
      {
        String path = "/boundary";
        FSDataOutputStream o = create(writer, path);
        write(o, 0, BLOCK);
        o.hflush();
        snapshot(path, "hflush");
        write(o, BLOCK, BLOCK + 33);
        o.hflush();
        snapshot(path, "next_block");
        o.close();
        snapshot(path, "closed");
      }
      {
        String path = "/unflushed";
        FSDataOutputStream o = create(writer, path);
        write(o, 0, 300);
        snapshot(path, "small_write");
        o.hflush();
        o.close();
      }
      {
        // A larger block lets the writer send complete packets without a
        // flush and without finishing the block.
        String path = "/partial";
        FSDataOutputStream o = create(writer, path);
        write(o, 0, 65030);
        awaitVisible(path, 1);
        Thread.sleep(500);
        String k = "partial.packet_sent.";
        record(k + "locations", () -> {
          LocatedBlocks l = reader.getNamenode().getBlockLocations(path, 0, Long.MAX_VALUE);
          LocatedBlock last = l.getLastLocatedBlock();
          Map<String, Object> m = new LinkedHashMap<>();
          m.put("file_length", l.getFileLength());
          m.put("under_construction", l.isUnderConstruction());
          m.put("last_block_complete", l.isLastBlockComplete());
          m.put("datanodes", last == null ? 0 : last.getLocations().length);
          return m;
        });
        byte[] expected = data(65030);
        record(k + "cat", () -> {
          try (DFSInputStream in = reader.open(path)) { return prefix(in.readAllBytes(), expected); }
        });
        record(k + "positional_and_seek", () -> {
          try (DFSInputStream in = reader.open(path)) {
            Map<String, Object> m = new LinkedHashMap<>();
            byte[] b = new byte[20];
            int n = in.read(100, b, 0, b.length);
            m.put("positional", summary(Arrays.copyOf(b, Math.max(n, 0))));
            in.seek(200);
            byte[] c = new byte[20];
            new DataInputStream(in).readFully(c);
            m.put("seek", summary(c));
            m.put("position", in.getPos());
            return m;
          }
        });
        record(k + "webhdfs", () -> prefix(http(path, 0, -1), expected));
        record(k + "webhdfs_range", () -> summary(http(path, 10, 37)));
        if (runRustCli()) {
            record(k + "rust_cli_cat", () -> prefix(command(Arrays.asList(
                System.getenv("HDFS_CLI_BIN"), "dfs", "-cat", conf.get("fs.defaultFS") + path)), expected));
        }
        o.hflush();
        snapshot(path, "hflush");
        o.close();
        snapshot(path, "closed");
      }
      // Full packets are sent without a client flush. hflush at the same
      // boundary does not send another packet, so every replica must already
      // expose the acknowledged bytes. Additional files rotate the first
      // DataNode returned by the NameNode.
      for (int c = 0; c < replication(); c++) {
        String path = c == 0 ? "/full_packets" : "/full_packets_rotation" + c;
        FSDataOutputStream o = writer.create(new Path(path), false, 65536, replication(), 1048576L);
        write(o, 0, 129024);
        awaitAllVisible(path, 129024);
        if (c == 0) {
          snapshot(path, "before_flush");
          o.hflush();
          snapshot(path, "hflush");
          byte[] more = data(260000);
          o.write(more, 129024, 260000 - 129024);
          awaitAllVisible(path, 258048);
          snapshot(path, "more");
          o.hsync();
          snapshot(path, "hsync");
          o.close();
          snapshot(path, "closed");
        } else {
          record("full_packets.rotation" + c + ".before_flush", () -> {
            try (DFSInputStream in = reader.open(path)) { return summary(in.readAllBytes()); }
          });
          o.hflush();
          record("full_packets.rotation" + c + ".hflush", () -> {
            try (DFSInputStream in = reader.open(path)) { return summary(in.readAllBytes()); }
          });
          o.close();
        }
      }
      reader.close();
    }
    try (FileWriter w = new FileWriter(output)) { w.write(GSON.toJson(out)); w.write("\n"); }
  }

  public static void main(String[] args) {
    try {
      conf = new Configuration();
      conf.setInt("dfs.client.max.block.acquire.failures", 1);
      confDir = args.length > 3 ? args[3] : ".";
      web = args[2];
      run(args[1]);
      System.exit(0);
    } catch (Throwable t) {
      t.printStackTrace();
      System.exit(1);
    }
  }
}
