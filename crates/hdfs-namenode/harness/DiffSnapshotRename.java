import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import java.io.ByteArrayOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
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
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.DFSClient;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.protocol.SnapshotDiffReport;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;

public class DiffSnapshotRename {
  private static final Gson GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

  public static void main(String[] args) throws Exception {
    if (args.length < 2) {
      System.err.println("Usage: DiffSnapshotRename <mode> <arg>");
      System.exit(2);
    }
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
      throw new IllegalStateException("timed out waiting for " + want + " live datanodes");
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
      Map<String, Object> out = asUser("hdfs", () -> {
        try (DistributedFileSystem dfs = openDfs(conf)) {
          return runMain(dfs);
        }
      });
      writeJson(args[1], out);
      return;
    }

    if ("verify".equals(mode)) {
      Map<String, Object> out = asUser("hdfs", () -> {
        try (DistributedFileSystem dfs = openDfs(conf)) {
          return runVerify(dfs);
        }
      });
      writeJson(args[1], out);
      return;
    }

    throw new IllegalArgumentException("unknown mode: " + mode);
  }

  private static DistributedFileSystem openDfs(Configuration conf) throws IOException {
    FileSystem fs = FileSystem.get(URI.create(conf.get("fs.defaultFS")), conf);
    return (DistributedFileSystem) fs;
  }

  private static <T> T asUser(String user, PrivilegedExceptionAction<T> action) throws Exception {
    return UserGroupInformation.createRemoteUser(user).doAs(action);
  }

  private static void writeJson(String path, Map<String, Object> out) throws IOException {
    try (OutputStream os = new FileOutputStream(path)) {
      os.write(GSON.toJson(out).getBytes(StandardCharsets.UTF_8));
      os.write('\n');
    }
  }

  private static void writeFile(DistributedFileSystem dfs, String path, String content) throws IOException {
    try (FSDataOutputStream os = dfs.create(new Path(path), true)) {
      os.write(content.getBytes(StandardCharsets.UTF_8));
    }
  }

  private static String readFile(DistributedFileSystem dfs, String path) throws IOException {
    try (FSDataInputStream is = dfs.open(new Path(path));
         ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
      byte[] buf = new byte[4096];
      int n;
      while ((n = is.read(buf)) >= 0) {
        baos.write(buf, 0, n);
      }
      return baos.toString(StandardCharsets.UTF_8);
    }
  }

  private static List<String> diffLines(DistributedFileSystem dfs, String root, String from, String to) throws IOException {
    SnapshotDiffReport report = dfs.getSnapshotDiffReport(new Path(root), from, to);
    List<String> lines = new ArrayList<>();
    for (SnapshotDiffReport.DiffReportEntry e : report.getDiffList()) {
      String src = new String(e.getSourcePath(), StandardCharsets.UTF_8);
      String dst = e.getTargetPath() == null ? null : new String(e.getTargetPath(), StandardCharsets.UTF_8);
      if (dst != null) {
        lines.add(e.getType().getLabel() + " " + src + " -> " + dst);
      } else {
        lines.add(e.getType().getLabel() + " " + src);
      }
    }
    return lines;
  }

  private static String catchErr(RunnableIO r) {
    try {
      r.run();
      return "OK";
    } catch (RemoteException e) {
      return e.getClassName();
    } catch (Exception e) {
      return e.getClass().getName();
    }
  }

  interface RunnableIO {
    void run() throws Exception;
  }

  private static Map<String, Object> runMain(DistributedFileSystem dfs) throws Exception {
    Map<String, Object> res = new LinkedHashMap<>();

    // Scenario 1: Rename within snapshotted dir
    dfs.mkdirs(new Path("/snap1/sub"));
    writeFile(dfs, "/snap1/a.txt", "hello-a-v1");
    writeFile(dfs, "/snap1/sub/b.txt", "hello-b-v1");
    dfs.allowSnapshot(new Path("/snap1"));
    dfs.createSnapshot(new Path("/snap1"), "s1");

    boolean r1 = dfs.rename(new Path("/snap1/a.txt"), new Path("/snap1/a_renamed.txt"));
    dfs.rename(new Path("/snap1/sub/b.txt"), new Path("/snap1/b_moved.txt"), Options.Rename.NONE);
    res.put("s1_rename_ok", r1);
    res.put("s1_diff_s1_cur", diffLines(dfs, "/snap1", "s1", ""));
    res.put("s1_diff_cur_s1", diffLines(dfs, "/snap1", "", "s1"));

    // Scenario 2: Rename OUT of snapshotted dir, modify, then delete
    dfs.createSnapshot(new Path("/snap1"), "s2");
    dfs.mkdirs(new Path("/other"));
    boolean r2 = dfs.rename(new Path("/snap1/a_renamed.txt"), new Path("/other/a_out.txt"));
    res.put("s2_rename_out_ok", r2);
    res.put("s2_diff_s2_cur", diffLines(dfs, "/snap1", "s2", ""));
    res.put("s2_diff_s1_cur", diffLines(dfs, "/snap1", "s1", ""));
    dfs.setPermission(new Path("/other/a_out.txt"), new FsPermission((short) 0600));
    res.put("s2_live_perm", dfs.getFileStatus(new Path("/other/a_out.txt")).getPermission().toShort());
    res.put("s2_snap_s1_perm", dfs.getFileStatus(new Path("/snap1/.snapshot/s1/a.txt")).getPermission().toShort());
    boolean delOut = dfs.delete(new Path("/other/a_out.txt"), false);
    res.put("s2_del_out_ok", delOut);
    res.put("s2_snap_s1_read_after_del", readFile(dfs, "/snap1/.snapshot/s1/a.txt"));
    res.put("s2_snap_s2_read_after_del", readFile(dfs, "/snap1/.snapshot/s2/a_renamed.txt"));

    // Scenario 3: Rename INTO snapshotted dir, then snapshot, then rename again
    writeFile(dfs, "/other/in.txt", "from-outside");
    boolean r3 = dfs.rename(new Path("/other/in.txt"), new Path("/snap1/in_moved.txt"));
    res.put("s3_rename_in_ok", r3);
    res.put("s3_diff_s2_cur", diffLines(dfs, "/snap1", "s2", ""));
    dfs.createSnapshot(new Path("/snap1"), "s3");
    dfs.rename(new Path("/snap1/in_moved.txt"), new Path("/snap1/in_moved2.txt"));
    res.put("s3_diff_s3_cur", diffLines(dfs, "/snap1", "s3", ""));
    res.put("s3_diff_s2_s3", diffLines(dfs, "/snap1", "s2", "s3"));

    // Scenario 4: Rename dir holding snapshotted children, modify inside, then rename out & delete
    dfs.mkdirs(new Path("/snap2/dir1/nested"));
    writeFile(dfs, "/snap2/dir1/c.txt", "content-c");
    writeFile(dfs, "/snap2/dir1/nested/d.txt", "content-d");
    dfs.allowSnapshot(new Path("/snap2"));
    dfs.createSnapshot(new Path("/snap2"), "s1");
    dfs.rename(new Path("/snap2/dir1"), new Path("/snap2/dir2"));
    writeFile(dfs, "/snap2/dir2/e.txt", "content-e");
    dfs.delete(new Path("/snap2/dir2/c.txt"), false);
    res.put("s4_diff_s1_cur", diffLines(dfs, "/snap2", "s1", ""));
    dfs.createSnapshot(new Path("/snap2"), "s2");
    dfs.rename(new Path("/snap2/dir2"), new Path("/other/dir_out"));
    dfs.delete(new Path("/other/dir_out"), true);
    res.put("s4_diff_s1_s2", diffLines(dfs, "/snap2", "s1", "s2"));
    res.put("s4_diff_s2_cur", diffLines(dfs, "/snap2", "s2", ""));
    res.put("s4_snap_s1_c", readFile(dfs, "/snap2/.snapshot/s1/dir1/c.txt"));
    res.put("s4_snap_s1_d", readFile(dfs, "/snap2/.snapshot/s1/dir1/nested/d.txt"));
    res.put("s4_snap_s2_e", readFile(dfs, "/snap2/.snapshot/s2/dir2/e.txt"));

    // Scenario 5: Rename across two snapshottable roots
    dfs.mkdirs(new Path("/snapA"));
    dfs.mkdirs(new Path("/snapB"));
    writeFile(dfs, "/snapA/x.txt", "cross-root-x");
    dfs.allowSnapshot(new Path("/snapA"));
    dfs.allowSnapshot(new Path("/snapB"));
    dfs.createSnapshot(new Path("/snapA"), "sa1");
    dfs.createSnapshot(new Path("/snapB"), "sb1");
    dfs.rename(new Path("/snapA/x.txt"), new Path("/snapB/x_in_b.txt"));
    res.put("s5_diff_A_sa1_cur", diffLines(dfs, "/snapA", "sa1", ""));
    res.put("s5_diff_B_sb1_cur", diffLines(dfs, "/snapB", "sb1", ""));
    dfs.createSnapshot(new Path("/snapB"), "sb2");
    dfs.rename(new Path("/snapB/x_in_b.txt"), new Path("/snapB/x_in_b2.txt"));
    res.put("s5_diff_B_sb2_cur", diffLines(dfs, "/snapB", "sb2", ""));

    // Scenario 6: Validation & overwrite cases
    res.put("err_rename_snap_root_with_snaps", catchErr(() ->
        dfs.rename(new Path("/snap1"), new Path("/snap1_moved"))));
    dfs.mkdirs(new Path("/snapEmpty"));
    dfs.allowSnapshot(new Path("/snapEmpty"));
    res.put("rename_snap_root_no_snaps_under_root", catchErr(() ->
        dfs.rename(new Path("/snapEmpty"), new Path("/snapEmptyMoved"))));
    dfs.mkdirs(new Path("/plain/snapEmpty2"));
    dfs.allowSnapshot(new Path("/plain/snapEmpty2"));
    res.put("ok_rename_snap_root_no_snaps_subdir", dfs.rename(new Path("/plain/snapEmpty2"), new Path("/plain/snapEmpty2Moved")));
    res.put("err_rename_nest_snap", catchErr(() ->
        dfs.rename(new Path("/plain/snapEmpty2Moved"), new Path("/snap1/nested_snap"))));
    res.put("err_rename_from_dotsnap", catchErr(() ->
        dfs.rename(new Path("/snap1/.snapshot/s1/a.txt"), new Path("/other/illegal.txt"))));
    res.put("err_rename_to_dotsnap", catchErr(() ->
        dfs.rename(new Path("/snap1/b_moved.txt"), new Path("/snap1/.snapshot/s1/illegal.txt"))));
    writeFile(dfs, "/other/new_b.txt", "overwritten-b");
    dfs.rename(new Path("/other/new_b.txt"), new Path("/snap1/b_moved.txt"), Options.Rename.OVERWRITE);
    res.put("s6_live_b_after_overwrite", readFile(dfs, "/snap1/b_moved.txt"));
    res.put("s6_snap_s2_b_after_overwrite", readFile(dfs, "/snap1/.snapshot/s2/b_moved.txt"));

    // Scenario 7: Rename out of snapshottable root, modify live, then take later snapshot s2
    dfs.mkdirs(new Path("/snapC/dir_out_src"));
    dfs.mkdirs(new Path("/outsideC"));
    writeFile(dfs, "/snapC/moved_live.txt", "orig-moved-live");
    writeFile(dfs, "/snapC/dir_out_src/inner.txt", "orig-inner");
    dfs.allowSnapshot(new Path("/snapC"));
    dfs.createSnapshot(new Path("/snapC"), "sc1");
    dfs.rename(new Path("/snapC/moved_live.txt"), new Path("/outsideC/moved_live.txt"));
    dfs.setPermission(new Path("/outsideC/moved_live.txt"), new FsPermission((short) 0600));
    dfs.rename(new Path("/snapC/dir_out_src"), new Path("/outsideC/dir_moved_live"));
    writeFile(dfs, "/outsideC/dir_moved_live/added.txt", "post-rename-added");
    dfs.createSnapshot(new Path("/snapC"), "sc2");

    res.put("verify", runVerify(dfs));
    return res;
  }

  private static Map<String, Object> runVerify(DistributedFileSystem dfs) throws Exception {
    Map<String, Object> v = new TreeMap<>();
    String[] files = {
      "/snap1/.snapshot/s1/a.txt",
      "/snap1/.snapshot/s1/sub/b.txt",
      "/snap1/.snapshot/s2/a_renamed.txt",
      "/snap1/.snapshot/s2/b_moved.txt",
      "/snap1/.snapshot/s3/in_moved.txt",
      "/snap1/in_moved2.txt",
      "/snap1/b_moved.txt",
      "/snap2/.snapshot/s1/dir1/c.txt",
      "/snap2/.snapshot/s1/dir1/nested/d.txt",
      "/snap2/.snapshot/s2/dir2/nested/d.txt",
      "/snap2/.snapshot/s2/dir2/e.txt",
      "/snapA/.snapshot/sa1/x.txt",
      "/snapB/.snapshot/sb2/x_in_b.txt",
      "/snapB/x_in_b2.txt"
    };
    long fbrDeadline = System.currentTimeMillis() + 30_000L;
    while (System.currentTimeMillis() < fbrDeadline) {
      try {
        org.apache.hadoop.fs.BlockLocation[] locs = dfs.getFileBlockLocations(new Path("/snap1/.snapshot/s1/a.txt"), 0, 1);
        if (locs != null && locs.length > 0 && locs[0].getHosts().length > 0) {
          break;
        }
      } catch (Exception ignored) {
      }
      Thread.sleep(250);
    }
    Map<String, String> contents = new TreeMap<>();
    for (String f : files) {
      contents.put(f, readFile(dfs, f));
    }
    v.put("contents", contents);

    String[] absent = {
      "/snap1/a.txt",
      "/snap1/a_renamed.txt",
      "/other/a_out.txt",
      "/snap2/dir1",
      "/snap2/dir2",
      "/other/dir_out",
      "/snapA/x.txt",
      "/snapB/x_in_b.txt"
    };
    Map<String, Boolean> exists = new TreeMap<>();
    for (String p : absent) {
      exists.put(p, dfs.exists(new Path(p)));
    }
    v.put("absent_exists", exists);

    Map<String, List<String>> diffs = new TreeMap<>();
    diffs.put("snap1:s1->cur", diffLines(dfs, "/snap1", "s1", ""));
    diffs.put("snap1:s1->s2", diffLines(dfs, "/snap1", "s1", "s2"));
    diffs.put("snap1:s2->s3", diffLines(dfs, "/snap1", "s2", "s3"));
    diffs.put("snap1:s3->cur", diffLines(dfs, "/snap1", "s3", ""));
    diffs.put("snap2:s1->s2", diffLines(dfs, "/snap2", "s1", "s2"));
    diffs.put("snap2:s2->cur", diffLines(dfs, "/snap2", "s2", ""));
    diffs.put("snapA:sa1->cur", diffLines(dfs, "/snapA", "sa1", ""));
    diffs.put("snapB:sb1->sb2", diffLines(dfs, "/snapB", "sb1", "sb2"));
    diffs.put("snapB:sb2->cur", diffLines(dfs, "/snapB", "sb2", ""));
    diffs.put("snapC:sc1->sc2", diffLines(dfs, "/snapC", "sc1", "sc2"));
    diffs.put("snapC:sc2->cur", diffLines(dfs, "/snapC", "sc2", ""));
    v.put("diffs", diffs);
    v.put("s7_live_perm", dfs.getFileStatus(new Path("/outsideC/moved_live.txt")).getPermission().toShort());
    v.put("s7_snap_sc1_perm", dfs.getFileStatus(new Path("/snapC/.snapshot/sc1/moved_live.txt")).getPermission().toShort());
    v.put("s7_snap_sc1_inner_exists", dfs.exists(new Path("/snapC/.snapshot/sc1/dir_out_src/inner.txt")));
    v.put("s7_snap_sc1_added_exists", dfs.exists(new Path("/snapC/.snapshot/sc1/dir_out_src/added.txt")));
    v.put("s7_live_added_exists", dfs.exists(new Path("/outsideC/dir_moved_live/added.txt")));
    return v;
  }
}
