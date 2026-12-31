
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import java.io.ByteArrayOutputStream;
import java.io.FileOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FsServerDefaults;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.Trash;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.FsShell;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.DFSClient;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.ToolRunner;

/** Differential scenarios for HDFS trash against Hadoop 3.5.0. */
public class DiffTrash {
  private static final Gson GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

  public static void main(String[] args) throws Exception {
    String mode = args[0];
    Configuration conf = new Configuration();
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);
    if ("run-java-nn".equals(mode)) {
      org.apache.hadoop.hdfs.server.namenode.NameNode.main(new String[0]);
      return;
    }
    if ("activate".equals(mode)) {
      String[] hp = args[1].split(":");
      InetSocketAddress addr = new InetSocketAddress(hp[0], Integer.parseInt(hp[1]));
      HAServiceProtocolClientSideTranslatorPB ha =
          new HAServiceProtocolClientSideTranslatorPB(addr, conf, NetUtils.getDefaultSocketFactory(conf), 10000);
      try {
        ha.transitionToActive(new HAServiceProtocol.StateChangeRequestInfo(
            HAServiceProtocol.RequestSource.REQUEST_BY_USER));
      } finally {
        ha.close();
      }
      return;
    }
    if ("wait-dn".equals(mode)) {
      int want = Integer.parseInt(args[1]);
      long deadline = System.currentTimeMillis() + 60_000L;
      while (System.currentTimeMillis() < deadline) {
        try (DistributedFileSystem dfs = openDfs(conf)) {
          DatanodeInfo[] dns = dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE);
          if (dns != null && dns.length >= want) {
            return;
          }
        } catch (Exception ignored) {
        }
        Thread.sleep(250);
      }
      throw new IllegalStateException("timed out waiting for datanodes");
    }
    if ("save-namespace".equals(mode)) {
      String[] hp = args[1].split(":");
      InetSocketAddress addr = new InetSocketAddress(hp[0], Integer.parseInt(hp[1]));
      asUser("hdfs", () -> {
        try (DFSClient client = new DFSClient(addr, conf)) {
          org.apache.hadoop.hdfs.protocol.ClientProtocol nn = client.getNamenode();
          nn.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER, false);
          try {
            if (!nn.saveNamespace(0, 0)) {
              throw new IllegalStateException("saveNamespace returned false");
            }
          } finally {
            nn.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE, false);
          }
        }
        return null;
      });
      return;
    }
    if ("main".equals(mode)) {
      Map<String, Object> out = runMain(conf);
      writeJson(args[1], out);
      return;
    }
    if ("verify".equals(mode)) {
      Map<String, Object> out = new LinkedHashMap<>();
      out.put("tree", asUser("hdfs", () -> {
        try (DistributedFileSystem dfs = openDfs(conf)) {
          return tree(dfs, "/");
        }
      }));
      writeJson(args[1], out);
      return;
    }
    throw new IllegalArgumentException("unknown mode " + mode);
  }

  private static DistributedFileSystem openDfs(Configuration conf) throws Exception {
    FileSystem fs = FileSystem.get(URI.create(conf.get("fs.defaultFS")), conf);
    return (DistributedFileSystem) fs;
  }

  private static <T> T asUser(String user, PrivilegedExceptionAction<T> action) throws Exception {
    return UserGroupInformation.createRemoteUser(user).doAs(action);
  }

  private static void writeJson(String path, Map<String, Object> out) throws Exception {
    try (OutputStream os = new FileOutputStream(path)) {
      os.write(GSON.toJson(out).getBytes(StandardCharsets.UTF_8));
      os.write('\n');
    }
  }

  private static void writeFile(DistributedFileSystem dfs, String path, String content) throws Exception {
    try (FSDataOutputStream os = dfs.create(new Path(path), true)) {
      os.write(content.getBytes(StandardCharsets.UTF_8));
    }
  }

  /** Run the Java shell as the given user, capturing exit code and output. */
  private static String shell(String user, String... argv) throws Exception {
    return asUser(user, () -> {
      Configuration conf = new Configuration();
      conf.setBoolean("fs.hdfs.impl.disable.cache", true);
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      ByteArrayOutputStream err = new ByteArrayOutputStream();
      PrintStream oldOut = System.out;
      PrintStream oldErr = System.err;
      int rc;
      try {
        System.setOut(new PrintStream(out, true, "UTF-8"));
        System.setErr(new PrintStream(err, true, "UTF-8"));
        rc = ToolRunner.run(conf, new FsShell(conf), argv);
      } finally {
        System.setOut(oldOut);
        System.setErr(oldErr);
      }
      return "rc=" + rc + " out=" + norm(out.toString("UTF-8").trim()) + " err=" + norm(err.toString("UTF-8").trim());
    });
  }

  /** Normalize timestamps: checkpoint names, millis suffixes. */
  static String norm(String s) {
    s = s.replaceAll("(?<![0-9])[0-9]{12}(-[0-9]+)?(?![0-9])", "<CKPT>");
    s = s.replaceAll("(?<![0-9])[0-9]{13}(?![0-9])", "<MS>");
    return s;
  }

  private static List<String> tree(DistributedFileSystem dfs, String root) throws Exception {
    List<String> lines = new ArrayList<>();
    walk(dfs, new Path(root), lines);
    java.util.Collections.sort(lines);
    return lines;
  }

  private static void walk(DistributedFileSystem dfs, Path p, List<String> lines) throws Exception {
    FileStatus st;
    try {
      st = dfs.getFileStatus(p);
    } catch (Exception e) {
      return;
    }
    String path = p.toUri().getPath();
    lines.add(norm(path) + " " + (st.isDirectory() ? "dir" : "file") + " " + st.getOwner() + ":" + st.getGroup()
        + " " + st.getPermission() + (st.isDirectory() ? "" : " len=" + st.getLen()));
    if (st.isDirectory()) {
      for (FileStatus c : dfs.listStatus(p)) {
        walk(dfs, c.getPath(), lines);
      }
    }
  }

  private static String trashRoots(String user, boolean all) throws Exception {
    return asUser(user, () -> {
      try (DistributedFileSystem dfs = openDfs(new Configuration())) {
        List<String> out = new ArrayList<>();
        for (FileStatus s : dfs.getTrashRoots(all)) {
          out.add(s.getPath().toUri().getPath());
        }
        java.util.Collections.sort(out);
        return out.toString();
      }
    });
  }

  private static Map<String, Object> runMain(Configuration conf) throws Exception {
    Map<String, Object> res = new LinkedHashMap<>();
    // Server defaults.
    res.put("defaults", asUser("hdfs", () -> {
      try (DistributedFileSystem dfs = openDfs(conf)) {
        FsServerDefaults d = dfs.getServerDefaults();
        return "trashInterval=" + d.getTrashInterval() + " snapshotTrashRoot=" + d.getSnapshotTrashRootEnabled();
      }
    }));
    res.put("trashRoot_alice", asUser("alice", () -> {
      try (DistributedFileSystem dfs = openDfs(conf)) {
        return dfs.getTrashRoot(new Path("/data/x")).toUri().getPath();
      }
    }));

    // Start just after an emptier boundary (checkpoint interval 60 s) so the
    // early scenarios run before the next emptier cycle on both servers.
    {
      long interval = 60_000L;
      while (System.currentTimeMillis() % interval < 2_000L || System.currentTimeMillis() % interval > 2_500L) Thread.sleep(50);
    }
    // Set up users' homes and data.
    asUser("hdfs", () -> {
      try (DistributedFileSystem dfs = openDfs(conf)) {
        dfs.mkdirs(new Path("/user/alice"));
        dfs.setOwner(new Path("/user/alice"), "alice", "alice");
        dfs.mkdirs(new Path("/user/bob"));
        dfs.setOwner(new Path("/user/bob"), "bob", "bob");
        dfs.mkdirs(new Path("/data"));
        dfs.setPermission(new Path("/data"), new FsPermission((short) 0777));
        writeFile(dfs, "/data/a.txt", "aaa");
        writeFile(dfs, "/data/b.txt", "bbb");
        dfs.mkdirs(new Path("/data/dir/sub"));
        writeFile(dfs, "/data/dir/sub/c.txt", "ccc");
        dfs.setOwner(new Path("/data/a.txt"), "alice", "alice");
        dfs.setOwner(new Path("/data/b.txt"), "alice", "alice");
      }
      return null;
    });

    // Scenario 1: Java shell rm moves to trash.
    res.put("s1_rm", shell("alice", "-rm", "/data/a.txt"));
    res.put("s1_tree", asUser("hdfs", () -> tree(openDfs(conf), "/user")));
    res.put("s1_roots_alice", trashRoots("alice", false));
    res.put("s1_roots_all", trashRoots("hdfs", true));

    // Scenario 2: same name again gets a millis suffix.
    asUser("alice", () -> { writeFile(openDfs(conf), "/data/a.txt", "aaa2"); return null; });
    res.put("s2_rm_again", shell("alice", "-rm", "/data/a.txt"));
    res.put("s2_tree", asUser("hdfs", () -> tree(openDfs(conf), "/user/alice")));

    // Scenario 3: directory without -r fails; with -r moves.
    res.put("s3_rm_dir_norecurse", shell("alice", "-rm", "/data/dir"));
    res.put("s3_rm_dir", shell("alice", "-rm", "-r", "/data/dir"));
    res.put("s3_skip_trash", shell("alice", "-rm", "-skipTrash", "/data/b.txt"));
    res.put("s3_tree", asUser("hdfs", () -> tree(openDfs(conf), "/user/alice")));

    // Scenario 4: removing something already in trash deletes it.
    res.put("s4_rm_in_trash", shell("alice", "-rm", "-r", "/user/alice/.Trash/Current/data/dir"));
    res.put("s4_tree", asUser("hdfs", () -> tree(openDfs(conf), "/user/alice")));

    // Scenario 5: cannot trash a directory that contains the trash.
    res.put("s5_rm_user_dir", shell("alice", "-rm", "-r", "/user/alice"));
    res.put("s5_rm_missing", shell("alice", "-rm", "/data/missing"));

    // Scenario 6: bob deletes his own file; permission denied for alice on bob's file.
    asUser("bob", () -> { writeFile(openDfs(conf), "/data/bob.txt", "bob"); return null; });
    asUser("hdfs", () -> {
      try (DistributedFileSystem dfs = openDfs(conf)) {
        dfs.setOwner(new Path("/data/bob.txt"), "bob", "bob");
        dfs.setPermission(new Path("/data"), new FsPermission((short) 0775));
      }
      return null;
    });
    res.put("s6_alice_rm_bob", shell("alice", "-rm", "/data/bob.txt"));
    res.put("s6_bob_rm", shell("bob", "-rm", "/data/bob.txt"));
    res.put("s6_tree", asUser("hdfs", () -> tree(openDfs(conf), "/user")));

    // Scenario 7: expunge checkpoints Current and deletes nothing recent.
    res.put("s7_expunge", shell("alice", "-expunge"));
    res.put("s7_tree", asUser("hdfs", () -> tree(openDfs(conf), "/user/alice")));

    // Scenario 8: old checkpoint (named with an old timestamp) is removed by the emptier.
    asUser("alice", () -> {
      try (DistributedFileSystem dfs = openDfs(conf)) {
        dfs.mkdirs(new Path("/user/alice/.Trash/20010101000000/data"));
        dfs.mkdirs(new Path("/user/alice/.Trash/0101010000"));
        writeFile(dfs, "/user/alice/.Trash/notacheckpoint", "x");
      }
      return null;
    });
    asUser("hdfs", () -> { openDfs(conf).setPermission(new Path("/data"), new FsPermission((short) 0777)); return null; });
    asUser("bob", () -> {
      try (DistributedFileSystem dfs = openDfs(conf)) {
        dfs.mkdirs(new Path("/user/bob/.Trash/20010101000000"));
        writeFile(dfs, "/data/bob2.txt", "b2");
      }
      return null;
    });
    res.put("s8_bob_rm", shell("bob", "-rm", "/data/bob2.txt"));

    // Wait for emptier cycles: checkpoint interval is 3 s.
    Thread.sleep(125_000L);
    res.put("s8_tree_after_emptier", asUser("hdfs", () -> tree(openDfs(conf), "/user")));

    // Scenario 9: expunge -immediate removes everything.
    asUser("alice", () -> { writeFile(openDfs(conf), "/data/z.txt", "z"); return null; });
    res.put("s9_rm", shell("alice", "-rm", "/data/z.txt"));
    res.put("s9_expunge_immediate", shell("alice", "-expunge", "-immediate"));
    res.put("s9_tree", asUser("hdfs", () -> tree(openDfs(conf), "/user/alice")));

    res.put("final_tree", asUser("hdfs", () -> tree(openDfs(conf), "/")));
    return res;
  }
}
