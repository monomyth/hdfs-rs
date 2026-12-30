import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import java.io.ByteArrayOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.BlockStoragePolicySpi;
import org.apache.hadoop.fs.ContentSummary;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileChecksum;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.hadoop.fs.StorageType;
import org.apache.hadoop.fs.permission.AclEntry;
import org.apache.hadoop.fs.permission.AclStatus;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.DFSClient;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.BlockStoragePolicy;
import org.apache.hadoop.hdfs.protocol.DatanodeInfo;
import org.apache.hadoop.hdfs.protocol.DirectoryListing;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import org.apache.hadoop.hdfs.protocol.HdfsFileStatus;
import org.apache.hadoop.hdfs.protocol.HdfsLocatedFileStatus;
import org.apache.hadoop.hdfs.protocol.LocatedBlock;
import org.apache.hadoop.hdfs.protocol.LocatedBlocks;
import org.apache.hadoop.hdfs.protocol.SnapshottableDirectoryStatus;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.net.NetUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;

public class DiffBenchFindings {
  private static final Gson GSON = new GsonBuilder().setPrettyPrinting().serializeNulls().create();

  public static void main(String[] args) throws Exception {
    if (args.length < 2) {
      System.err.println("Usage: DiffBenchFindings <mode> <arg> [webhdfsBaseUrl]");
      System.exit(2);
    }
    String mode = args[0];
    FileSystem.enableSymlinks();
    Configuration conf = new Configuration();
    conf.setBoolean("fs.hdfs.impl.disable.cache", true);

    if ("run-java-nn".equals(mode)) {
      FileSystem.enableSymlinks();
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
      System.out.println("activated " + args[1]);
      return;
    }

    if ("save-standby".equals(mode)) {
      String[] hp = args[1].split(":");
      InetSocketAddress addr = new InetSocketAddress(hp[0], Integer.parseInt(hp[1]));
      asUser("hdfs", () -> {
        try (DFSClient client = new DFSClient(addr, conf)) {
          org.apache.hadoop.hdfs.protocol.ClientProtocol nn = client.getNamenode();
          nn.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE, false);
          try {
            nn.saveNamespace(0, 0);
            throw new IllegalStateException("standby saved its namespace outside safe mode");
          } catch (RemoteException e) {
            if (!"java.io.IOException".equals(e.getClassName())
                || !e.getMessage().contains("Safe mode should be turned ON")) {
              throw e;
            }
          }
          nn.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_ENTER, false);
          try {
            if (!nn.saveNamespace(0, 0)) {
              throw new IllegalStateException("standby saveNamespace returned false");
            }
          } finally {
            nn.setSafeMode(HdfsConstants.SafeModeAction.SAFEMODE_LEAVE, false);
          }
        }
        return null;
      });
      System.out.println("standby saveNamespace ok " + args[1]);
      return;
    }

    if ("wait-dn".equals(mode)) {
      int minDn = Integer.parseInt(args[1]);
      long deadline = System.currentTimeMillis() + 60_000L;
      while (System.currentTimeMillis() < deadline) {
        try (DistributedFileSystem dfs = openDfs(conf, "hdfs")) {
          DatanodeInfo[] dns = dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE);
          if (dns != null && dns.length >= minDn) {
            System.out.println("live_dns=" + dns.length);
            return;
          }
        } catch (Exception e) {
          // retry
        }
        Thread.sleep(300);
      }
      System.err.println("Timed out waiting for " + minDn + " live DataNode(s)");
      System.exit(1);
    }

    String outPath = args[1];
    String webhdfsBase = args.length >= 3 ? args[2] : "";

    Map<String, Object> result;
    if ("main".equals(mode)) {
      result = runMain(conf, webhdfsBase);
    } else if ("post-restart".equals(mode)) {
      result = runPostRestart(conf);
    } else {
      throw new IllegalArgumentException("Unknown mode: " + mode);
    }

    String json = GSON.toJson(result) + "\n";
    try (FileOutputStream fos = new FileOutputStream(outPath)) {
      fos.write(json.getBytes(StandardCharsets.UTF_8));
    }
  }

  private static DistributedFileSystem openDfs(Configuration conf, String user) throws Exception {
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser(user);
    return ugi.doAs((PrivilegedExceptionAction<DistributedFileSystem>) () -> {
      FileSystem fs = FileSystem.newInstance(conf);
      return (DistributedFileSystem) fs;
    });
  }

  private static <T> T asUser(String user, PrivilegedExceptionAction<T> action) throws Exception {
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser(user);
    return ugi.doAs(action);
  }

  private static String normalizeSymlink(String s) {
    return s == null ? null : s.replaceFirst("^hdfs://127\\.0\\.0\\.1:[0-9]+", "hdfs://<host>:<port>");
  }

  private static String exClass(Throwable t) {
    if (t instanceof RemoteException) {
      String cn = ((RemoteException) t).getClassName();
      int dot = cn.lastIndexOf('.');
      return dot >= 0 ? cn.substring(dot + 1) : cn;
    }
    return t.getClass().getSimpleName();
  }

  private static Map<String, Object> errMap(Throwable t) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("error", exClass(t));
    return m;
  }

  private static Map<String, Object> runMain(Configuration conf, String webhdfsBase) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    try (DistributedFileSystem dfs = openDfs(conf, "hdfs")) {
      dfs.mkdirs(new Path("/diff"));
      dfs.setPermission(new Path("/diff"), new FsPermission((short) 0755));

      System.err.println("[stage] listings"); out.put("listings", testListings(dfs));
      System.err.println("[stage] location_budget"); out.put("location_budget", testLocationBudget(dfs));
      System.err.println("[stage] snapshots"); out.put("snapshots", testSnapshots(dfs));
      System.err.println("[stage] start_after"); out.put("start_after", testStartAfter(dfs));
      System.err.println("[stage] snapshottable_dir_listing"); out.put("snapshottable_dir_listing", testSnapshottableDirListing(conf, dfs));
      System.err.println("[stage] symlinks"); out.put("symlinks", testSymlinks(conf, dfs));
      System.err.println("[stage] misc_rpcs"); out.put("misc_rpcs", testMiscRpcs(dfs, webhdfsBase));
      System.err.println("[stage] mkdir_times"); out.put("mkdir_times", testMkdirTimes(dfs));
      System.err.println("[stage] access_denial_and_tokens"); out.put("access_denial_and_tokens", testAccessDenialAndTokens(conf, dfs));
      System.err.println("[stage] save_namespace"); out.put("save_namespace", testSaveNamespace(conf, dfs));
      System.err.println("[stage] midblock_truncate"); out.put("midblock_truncate", testMidBlockTruncate(dfs));
      System.err.println("[stage] done");
    }
    return out;
  }

  private static String latestImage(java.io.File current) throws IOException {
    long latest = -1;
    String name = null;
    String[] files = current.list();
    if (files == null) {
      throw new IOException("cannot list " + current);
    }
    for (String f : files) {
      if (f.matches("fsimage_[0-9]{19}")) {
        long tx = Long.parseLong(f.substring("fsimage_".length()));
        if (tx > latest) {
          latest = tx;
          name = f;
        }
      }
    }
    return name;
  }

  private static Object saveResult(DistributedFileSystem dfs, long window, long gap) {
    try {
      return dfs.saveNamespace(window, gap);
    } catch (RemoteException e) {
      Map<String, Object> m = errMap(e);
      m.put("safemode_required", e.getMessage().contains("Safe mode should be turned ON"));
      return m;
    } catch (IOException e) {
      return errMap(e);
    }
  }

  private static Map<String, Object> testSaveNamespace(Configuration conf, DistributedFileSystem dfs)
      throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    java.io.File current = new java.io.File(
        new Path(conf.get("dfs.namenode.name.dir")).toUri().getPath(), "current");
    HdfsConstants.SafeModeAction enter = HdfsConstants.SafeModeAction.SAFEMODE_ENTER;
    HdfsConstants.SafeModeAction leave = HdfsConstants.SafeModeAction.SAFEMODE_LEAVE;
    dfs.setSafeMode(leave, false);
    out.put("outside_safemode", saveResult(dfs, 0, 0));
    dfs.mkdirs(new Path("/diff/saved-namespace"));

    long[][] steps = {{0, 0}, {3600, 1000}, {0, 1000}, {3600, 0}};
    String[] labels = {"save", "conditional_recent", "conditional_zero_window",
        "conditional_zero_gap"};
    try {
      for (int i = 0; i < steps.length; i++) {
        dfs.mkdirs(new Path("/diff/save-step-" + i));
        dfs.setSafeMode(enter, false);
        Map<String, Object> step = new LinkedHashMap<>();
        if (i == 0) {
          try (DistributedFileSystem other = openDfs(conf, "ordinary-save-user")) {
            out.put("ordinary_user", saveResult(other, 0, 0));
          }
        }
        String before = latestImage(current);
        step.put("result", saveResult(dfs, steps[i][0], steps[i][1]));
        String after = latestImage(current);
        step.put("wrote_new_image", !java.util.Objects.equals(before, after));
        boolean checksum = false;
        if (after != null) {
          byte[] digest = java.security.MessageDigest.getInstance("MD5").digest(
              java.nio.file.Files.readAllBytes(new java.io.File(current, after).toPath()));
          StringBuilder hex = new StringBuilder();
          for (byte b : digest) {
            hex.append(String.format("%02x", b & 0xff));
          }
          String recorded = new String(java.nio.file.Files.readAllBytes(
              new java.io.File(current, after + ".md5").toPath()), StandardCharsets.UTF_8);
          checksum = recorded.startsWith(hex.toString());
        }
        step.put("checksum_matches", checksum);
        out.put(labels[i], step);
        dfs.setSafeMode(leave, false);
      }
    } finally {
      dfs.setSafeMode(leave, false);
    }
    dfs.mkdirs(new Path("/diff/after-all-saves"));
    return out;
  }

  private static Map<String, Object> runPostRestart(Configuration conf) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    try (DistributedFileSystem dfs = openDfs(conf, "hdfs")) {
      Map<String, Object> mkdirReplay = new LinkedHashMap<>();
      for (String p : new String[] {
        "/diff/times/m1",
        "/diff/times/m2",
        "/diff/times/m2/sub",
        "/diff/times/symparent/a"
      }) {
        FileStatus st = dfs.getFileStatus(new Path(p));
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("mtimeNonZero", st.getModificationTime() > 0);
        info.put("atimeIsZero", st.getAccessTime() == 0);
        info.put("permission", String.format("%04o", st.getPermission().toShort()));
        info.put("owner", st.getOwner());
        mkdirReplay.put(p, info);
      }
      out.put("mkdir_replay", mkdirReplay);

      Map<String, Object> symReplay = new LinkedHashMap<>();
      for (String p : new String[] {
        "/diff/sym/p0700/a",
        "/diff/sym/p0700/a/b",
        "/diff/sym/p0700/a/b/link",
        "/diff/sym/p0770/a",
        "/diff/sym/p0770/a/b",
        "/diff/sym/p0770/a/b/link",
        "/diff/sym/acl_parent/a",
        "/diff/sym/acl_parent/a/b",
        "/diff/sym/acl_parent/a/b/link"
      }) {
        FileStatus st = dfs.getFileLinkStatus(new Path(p));
        Map<String, Object> info = new LinkedHashMap<>();
        info.put("isSymlink", st.isSymlink());
        info.put("isDir", st.isDirectory());
        info.put("permission", String.format("%04o", st.getPermission().toShort()));
        info.put("owner", st.getOwner());
        if (st.isSymlink()) {
          info.put("target", normalizeSymlink(st.getSymlink().toString()));
        }
        symReplay.put(p, info);
      }
      out.put("symlink_replay", symReplay);

      Map<String, Object> truncReplay = new LinkedHashMap<>();
      byte[] full = makePayload(2500);
      truncReplay.put("inplace", inspectTruncatedFile(dfs, new Path("/diff/trunc/inplace.bin"), Arrays.copyOf(full, 777)));
      truncReplay.put("cot_live", inspectTruncatedFile(dfs, new Path("/diff/trunc/snaproot/file.bin"), Arrays.copyOf(full, 600)));
      truncReplay.put("cot_snap", inspectTruncatedFile(dfs, new Path("/diff/trunc/snaproot/.snapshot/s1/file.bin"), full));
      out.put("truncate_replay", truncReplay);
    }
    return out;
  }

  private static Map<String, Object> walkListPaths(DFSClient client, String path, boolean needLocation) throws IOException {
    List<Integer> pageSizes = new ArrayList<>();
    List<Integer> remaining = new ArrayList<>();
    List<String> names = new ArrayList<>();
    byte[] startAfter = HdfsFileStatus.EMPTY_NAME;
    int pages = 0;
    while (true) {
      DirectoryListing dl = client.listPaths(path, startAfter, needLocation);
      if (dl == null) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("nullListing", true);
        return m;
      }
      HdfsFileStatus[] part = dl.getPartialListing();
      pageSizes.add(part.length);
      remaining.add(dl.getRemainingEntries());
      for (HdfsFileStatus st : part) {
        names.add(st.getLocalName());
      }
      pages++;
      if (!dl.hasMore() || part.length == 0 || pages > 100) {
        break;
      }
      startAfter = dl.getLastName();
    }
    List<String> sorted = new ArrayList<>(names);
    Collections.sort(sorted);
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("total", names.size());
    m.put("isSorted", names.equals(sorted));
    m.put("pageSizes", pageSizes);
    m.put("remainingPerPage", remaining);
    m.put("first3", names.subList(0, Math.min(3, names.size())));
    m.put("last3", names.subList(Math.max(0, names.size() - 3), names.size()));
    return m;
  }

  private static Map<String, Object> testListings(DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    DFSClient client = dfs.getClient();
    int[] sizes = new int[] {0, 1, 1000, 1001, 1127, 1128, 1200, 3000};
    for (int n : sizes) {
      String dirStr = "/diff/ls/d_" + n;
      Path dir = new Path(dirStr);
      dfs.mkdirs(dir);
      for (int i = 0; i < n; i++) {
        String name = String.format("e_%04d", i);
        Path p = new Path(dir, name);
        try (FSDataOutputStream os = dfs.create(p, true)) {
          // 0-byte file so listFiles(recursive) also exercises all N entries
        }
      }

      FileStatus[] ls = dfs.listStatus(dir);
      List<String> lsNames = new ArrayList<>(ls.length);
      for (FileStatus st : ls) lsNames.add(st.getPath().getName());

      List<String> iterNames = new ArrayList<>();
      RemoteIterator<FileStatus> it = dfs.listStatusIterator(dir);
      while (it.hasNext()) iterNames.add(it.next().getPath().getName());

      List<String> locNames = new ArrayList<>();
      RemoteIterator<LocatedFileStatus> locIt = dfs.listLocatedStatus(dir);
      while (locIt.hasNext()) locNames.add(locIt.next().getPath().getName());

      List<String> lfNames = new ArrayList<>();
      RemoteIterator<LocatedFileStatus> lfIt = dfs.listFiles(dir, true);
      while (lfIt.hasNext()) lfNames.add(lfIt.next().getPath().getName());

      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("listStatusCount", lsNames.size());
      entry.put("iteratorMatches", iterNames.equals(lsNames));
      entry.put("locatedMatches", locNames.equals(lsNames));
      entry.put("listFilesRecursiveMatches", lfNames.equals(lsNames));
      entry.put("rawNoLoc", walkListPaths(client, dirStr, false));
      entry.put("rawWithLoc", walkListPaths(client, dirStr, true));
      out.put("n_" + n, entry);
    }

    // Nested directory tree for listFiles(recursive=true)
    Path nested = new Path("/diff/ls/nested");
    dfs.mkdirs(new Path(nested, "a/b"));
    dfs.mkdirs(new Path(nested, "c"));
    for (String rel : new String[] {"root.txt", "a/f1.txt", "a/b/f2.txt", "c/f3.txt"}) {
      try (FSDataOutputStream os = dfs.create(new Path(nested, rel), true)) {
        os.write("hi".getBytes(StandardCharsets.UTF_8));
      }
    }
    List<String> nestedFiles = new ArrayList<>();
    RemoteIterator<LocatedFileStatus> nIt = dfs.listFiles(nested, true);
    while (nIt.hasNext()) {
      nestedFiles.add(nIt.next().getPath().toUri().getPath());
    }
    out.put("nested_listFiles_recursive", nestedFiles);
    return out;
  }

  private static Map<String, Object> testLocationBudget(DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    String dirStr = "/diff/locbudget";
    Path dir = new Path(dirStr);
    dfs.mkdirs(dir);
    // 60 files * 20 blocks each = 1200 blocks (> dfs.ls.limit = 1000) with replication 1
    int numFiles = 60;
    int blocksPerFile = 20;
    long blockSize = 65536L; // 64 KiB
    byte[] buf = new byte[(int) blockSize];
    Arrays.fill(buf, (byte) 'B');
    for (int i = 0; i < numFiles; i++) {
      Path p = new Path(dir, String.format("mb_%03d", i));
      try (FSDataOutputStream os = dfs.create(p, true, 4096, (short) 1, blockSize)) {
        for (int b = 0; b < blocksPerFile; b++) {
          os.write(buf);
        }
      }
    }

    DFSClient client = dfs.getClient();
    out.put("rawNoLoc", walkListPaths(client, dirStr, false));
    out.put("rawWithLoc", walkListPaths(client, dirStr, true));

    int totalFiles = 0;
    int totalBlocks = 0;
    RemoteIterator<LocatedFileStatus> it = dfs.listFiles(dir, true);
    while (it.hasNext()) {
      LocatedFileStatus st = it.next();
      totalFiles++;
      totalBlocks += st.getBlockLocations().length;
    }
    out.put("listFilesTotalFiles", totalFiles);
    out.put("listFilesTotalBlocks", totalBlocks);
    return out;
  }

  private static Map<String, Object> testSnapshots(DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    Path snapDir = new Path("/diff/snapdir");
    dfs.mkdirs(new Path(snapDir, "sub"));
    try (FSDataOutputStream os = dfs.create(new Path(snapDir, "a.txt"), true)) {
      os.write("snap-a".getBytes(StandardCharsets.UTF_8));
    }
    try (FSDataOutputStream os = dfs.create(new Path(snapDir, "sub/b.txt"), true)) {
      os.write("snap-b".getBytes(StandardCharsets.UTF_8));
    }
    dfs.allowSnapshot(snapDir);

    // Create 1150 snapshots in reverse name order to verify sorting + >1000 batching + remaining>=128
    int totalSnaps = 1150;
    for (int i = totalSnaps - 1; i >= 0; i--) {
      dfs.createSnapshot(snapDir, String.format("snap_%04d", i));
      if (i % 300 == 0) System.err.println("[snap] created down to " + i);
    }
    System.err.println("[snap] created all " + totalSnaps);

    String dotSnap = "/diff/snapdir/.snapshot";
    FileStatus[] ls = dfs.listStatus(new Path(dotSnap));
    List<String> lsNames = new ArrayList<>(ls.length);
    for (FileStatus st : ls) lsNames.add(st.getPath().getName());
    List<String> sorted = new ArrayList<>(lsNames);
    Collections.sort(sorted);

    List<String> iterNames = new ArrayList<>();
    RemoteIterator<FileStatus> it = dfs.listStatusIterator(new Path(dotSnap));
    while (it.hasNext()) iterNames.add(it.next().getPath().getName());

    out.put("dotSnapCount", lsNames.size());
    out.put("dotSnapIsSorted", lsNames.equals(sorted));
    out.put("dotSnapIteratorMatches", iterNames.equals(lsNames));
    out.put("dotSnapFirst5", lsNames.subList(0, Math.min(5, lsNames.size())));
    out.put("dotSnapLast5", lsNames.subList(Math.max(0, lsNames.size() - 5), lsNames.size()));

    DFSClient client = dfs.getClient();
    out.put("dotSnapRawNoLoc", walkListPaths(client, dotSnap, false));
    out.put("dotSnapRawWithLoc", walkListPaths(client, dotSnap, true));

    // startAfter resumption on .snapshot
    Map<String, Object> snapStartAfter = new LinkedHashMap<>();
    for (String sa : new String[] {"snap_0500", "snap_0500z", "snap_1149", "zzzz"}) {
      DirectoryListing dl = client.listPaths(dotSnap, sa.getBytes(StandardCharsets.UTF_8), false);
      Map<String, Object> r = new LinkedHashMap<>();
      r.put("count", dl.getPartialListing().length);
      r.put("remaining", dl.getRemainingEntries());
      r.put("first", dl.getPartialListing().length > 0 ? dl.getPartialListing()[0].getLocalName() : null);
      snapStartAfter.put(sa, r);
    }
    out.put("dotSnapStartAfter", snapStartAfter);

    // Paths inside a snapshot
    Path snapRoot = new Path("/diff/snapdir/.snapshot/snap_0000");
    Path snapFile = new Path("/diff/snapdir/.snapshot/snap_0000/a.txt");
    FileStatus srSt = dfs.getFileStatus(snapRoot);
    FileStatus sfSt = dfs.getFileStatus(snapFile);
    out.put("snapRootIsDir", srSt.isDirectory());
    out.put("snapFileLen", sfSt.getLen());

    FileStatus[] srLs = dfs.listStatus(snapRoot);
    List<String> srLsNames = new ArrayList<>();
    for (FileStatus st : srLs) srLsNames.add(st.getPath().getName());
    out.put("snapRootListStatus", srLsNames);

    DirectoryListing singleSnapFile = client.listPaths("/diff/snapdir/.snapshot/snap_0000/a.txt",
        HdfsFileStatus.EMPTY_NAME, true);
    Map<String, Object> ssf = new LinkedHashMap<>();
    ssf.put("count", singleSnapFile.getPartialListing().length);
    ssf.put("remaining", singleSnapFile.getRemainingEntries());
    ssf.put("localName", singleSnapFile.getPartialListing()[0].getLocalName());
    ssf.put("len", singleSnapFile.getPartialListing()[0].getLen());
    out.put("snapSingleFileListing", ssf);

    List<String> snapLf = new ArrayList<>();
    RemoteIterator<LocatedFileStatus> slfIt = dfs.listFiles(snapRoot, true);
    while (slfIt.hasNext()) snapLf.add(slfIt.next().getPath().toUri().getPath());
    out.put("snapListFilesRecursive", snapLf);

    // disallowSnapshot when snapshots exist -> error
    try {
      dfs.disallowSnapshot(snapDir);
      out.put("disallowNonEmpty", "OK");
    } catch (Exception e) {
      out.put("disallowNonEmpty", errMap(e));
    }

    // disallowSnapshot on empty snapshottable dir -> OK
    Path snapEmpty = new Path("/diff/snap_empty");
    dfs.mkdirs(snapEmpty);
    dfs.allowSnapshot(snapEmpty);
    dfs.disallowSnapshot(snapEmpty);
    out.put("disallowEmpty", "OK");
    return out;
  }

  private static Map<String, Object> testStartAfter(DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    String dirStr = "/diff/startafter";
    Path dir = new Path(dirStr);
    dfs.mkdirs(dir);
    for (int i = 0; i < 10; i++) {
      try (FSDataOutputStream os = dfs.create(new Path(dir, String.format("e_%02d", i)), true)) {
        os.write("x".getBytes(StandardCharsets.UTF_8));
      }
    }
    DFSClient client = dfs.getClient();
    for (String sa : new String[] {"", "a", "e_04", "e_04z", "e_09", "z"}) {
      DirectoryListing dl = client.listPaths(dirStr, sa.getBytes(StandardCharsets.UTF_8), false);
      List<String> names = new ArrayList<>();
      for (HdfsFileStatus st : dl.getPartialListing()) names.add(st.getLocalName());
      Map<String, Object> r = new LinkedHashMap<>();
      r.put("names", names);
      r.put("remaining", dl.getRemainingEntries());
      out.put("sa_" + (sa.isEmpty() ? "EMPTY" : sa), r);
    }

    // Single file listing
    for (boolean nl : new boolean[] {false, true}) {
      DirectoryListing dl = client.listPaths(dirStr + "/e_00", HdfsFileStatus.EMPTY_NAME, nl);
      Map<String, Object> r = new LinkedHashMap<>();
      r.put("count", dl.getPartialListing().length);
      r.put("remaining", dl.getRemainingEntries());
      r.put("localName", dl.getPartialListing()[0].getLocalName());
      r.put("isLocated", dl.getPartialListing()[0] instanceof HdfsLocatedFileStatus);
      out.put("singleFile_needLoc_" + nl, r);
    }

    // Missing path
    DirectoryListing missing = client.listPaths(dirStr + "/no_such_file", HdfsFileStatus.EMPTY_NAME, false);
    out.put("missingRawIsNull", missing == null);
    try {
      dfs.listStatus(new Path(dirStr + "/no_such_file"));
      out.put("missingListStatus", "OK");
    } catch (Exception e) {
      out.put("missingListStatus", errMap(e));
    }
    return out;
  }

  private static Map<String, Object> testSnapshottableDirListing(Configuration conf, DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    Path base = new Path("/diff/sdirs");
    dfs.mkdirs(base);
    dfs.setPermission(base, new FsPermission((short) 0755));

    Path rootOwn = new Path(base, "root_own");
    Path aliceOwn = new Path(base, "alice_own");
    Path bobOwn = new Path(base, "bob_own");
    dfs.mkdirs(rootOwn);
    dfs.mkdirs(aliceOwn);
    dfs.mkdirs(bobOwn);
    dfs.setOwner(aliceOwn, "alice", "alicegrp");
    dfs.setOwner(bobOwn, "bob", "bobgrp");
    dfs.allowSnapshot(rootOwn);
    dfs.allowSnapshot(aliceOwn);
    dfs.allowSnapshot(bobOwn);
    dfs.createSnapshot(aliceOwn, "s1");

    for (String user : new String[] {"hdfs", "alice", "bob", "charlie"}) {
      List<Map<String, Object>> rows = asUser(user, () -> {
        try (DistributedFileSystem ufs = openDfs(conf, user)) {
          SnapshottableDirectoryStatus[] dirs = ufs.getSnapshottableDirListing();
          List<Map<String, Object>> list = new ArrayList<>();
          if (dirs != null) {
            Arrays.sort(dirs, Comparator.comparing(d -> d.getFullPath().toString()));
            for (SnapshottableDirectoryStatus d : dirs) {
              Map<String, Object> m = new LinkedHashMap<>();
              m.put("path", d.getFullPath().toString());
              m.put("owner", d.getDirStatus().getOwner());
              m.put("group", d.getDirStatus().getGroup());
              m.put("permission", String.format("%04o", d.getDirStatus().getPermission().toShort()));
              m.put("snapshotNumber", d.getSnapshotNumber());
              m.put("snapshotQuota", d.getSnapshotQuota());
              list.add(m);
            }
          }
          return list;
        }
      });
      out.put("as_" + user, rows);
    }
    return out;
  }

  private static Map<String, Object> describeLinkStatus(DistributedFileSystem dfs, String p) throws IOException {
    FileStatus st = dfs.getFileLinkStatus(new Path(p));
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("isSymlink", st.isSymlink());
    m.put("isDir", st.isDirectory());
    m.put("permission", String.format("%04o", st.getPermission().toShort()));
    m.put("owner", st.getOwner());
    m.put("group", st.getGroup());
    if (st.isSymlink()) {
      m.put("symlinkTarget", normalizeSymlink(st.getSymlink().toString()));
    }
    return m;
  }

  private static Map<String, Object> describeAcl(DistributedFileSystem dfs, String p) throws IOException {
    AclStatus acl = dfs.getAclStatus(new Path(p));
    List<String> entries = new ArrayList<>();
    for (AclEntry e : acl.getEntries()) {
      entries.add(e.toString());
    }
    Collections.sort(entries);
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("owner", acl.getOwner());
    m.put("group", acl.getGroup());
    m.put("permission", String.format("%04o", acl.getPermission().toShort()));
    m.put("entries", entries);
    return m;
  }

  private static Map<String, Object> testSymlinks(Configuration conf, DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    Path base = new Path("/diff/sym");
    dfs.mkdirs(base);
    dfs.setPermission(base, new FsPermission((short) 0755));

    // Setup parents owned by alice with modes 0700, 0770, 0755, and default ACL
    int[] modes = new int[] {0700, 0770, 0755};
    for (int mode : modes) {
      Path p = new Path(base, String.format("p%04o", mode));
      dfs.mkdirs(p);
      dfs.setOwner(p, "alice", "alicegrp");
      dfs.setPermission(p, new FsPermission((short) mode));
    }

    Path aclParent = new Path(base, "acl_parent");
    dfs.mkdirs(aclParent);
    dfs.setOwner(aclParent, "alice", "alicegrp");
    dfs.setPermission(aclParent, new FsPermission((short) 0755));
    dfs.setAcl(aclParent, AclEntry.parseAclSpec(
        "user::rwx,group::r-x,other::r-x,default:user::rwx,default:user:bob:r-x,default:group::r-x,default:mask::r-x,default:other::r-x",
        true));

    // Parent with mode 0500 (owner has r-x, no w) - superuser creates ancestors with createParent=true
    Path p0500 = new Path(base, "p0500");
    dfs.mkdirs(p0500);
    dfs.setPermission(p0500, new FsPermission((short) 0500));

    Path target = new Path("/diff/target_file");

    // As alice: createParent=false (existing parent vs missing parent), createParent=true under 0700/0770/0755/acl
    asUser("alice", () -> {
      try (DistributedFileSystem afs = openDfs(conf, "alice")) {
        afs.createSymlink(target, new Path("/diff/sym/p0755/direct_link"), false);
        out.put("direct_link", describeLinkStatus(afs, "/diff/sym/p0755/direct_link"));

        try {
          afs.createSymlink(target, new Path("/diff/sym/p0755/missing_parent/no_create"), false);
          out.put("createParent_false_missing", "OK");
        } catch (Exception e) {
          out.put("createParent_false_missing", errMap(e));
        }

        for (int mode : modes) {
          String prefix = String.format("/diff/sym/p%04o", mode);
          afs.createSymlink(target, new Path(prefix + "/a/b/link"), true);
          Map<String, Object> m = new LinkedHashMap<>();
          m.put("a", describeLinkStatus(afs, prefix + "/a"));
          m.put("b", describeLinkStatus(afs, prefix + "/a/b"));
          m.put("link", describeLinkStatus(afs, prefix + "/a/b/link"));
          out.put(String.format("mode_%04o", mode), m);
        }

        afs.createSymlink(target, new Path("/diff/sym/acl_parent/a/b/link"), true);
        Map<String, Object> am = new LinkedHashMap<>();
        am.put("a", describeLinkStatus(afs, "/diff/sym/acl_parent/a"));
        am.put("a_acl", describeAcl(afs, "/diff/sym/acl_parent/a"));
        am.put("b", describeLinkStatus(afs, "/diff/sym/acl_parent/a/b"));
        am.put("b_acl", describeAcl(afs, "/diff/sym/acl_parent/a/b"));
        am.put("link", describeLinkStatus(afs, "/diff/sym/acl_parent/a/b/link"));
        out.put("acl_parent", am);
      }
      return null;
    });

    // As superuser under 0500 parent -> inherited mode should be 0500 | 0300 = 0700
    dfs.createSymlink(target, new Path("/diff/sym/p0500/a/link"), true);
    Map<String, Object> m0500 = new LinkedHashMap<>();
    m0500.put("a", describeLinkStatus(dfs, "/diff/sym/p0500/a"));
    m0500.put("link", describeLinkStatus(dfs, "/diff/sym/p0500/a/link"));
    out.put("mode_0500_superuser", m0500);

    // Permission denial: bob trying to createSymlink inside alice's 0755 and 0700 dirs
    asUser("bob", () -> {
      try (DistributedFileSystem bfs = openDfs(conf, "bob")) {
        try {
          bfs.createSymlink(target, new Path("/diff/sym/p0755/bob_link"), false);
          out.put("bob_in_0755", "OK");
        } catch (Exception e) {
          out.put("bob_in_0755", errMap(e));
        }
        try {
          bfs.createSymlink(target, new Path("/diff/sym/p0700/bob_link"), false);
          out.put("bob_in_0700", "OK");
        } catch (Exception e) {
          out.put("bob_in_0700", errMap(e));
        }
      }
      return null;
    });

    return out;
  }

  private static Map<String, Object> testMiscRpcs(DistributedFileSystem dfs, String webhdfsBase) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    Path base = new Path("/diff/misc");
    dfs.mkdirs(base);
    Path file = new Path(base, "closed.txt");
    try (FSDataOutputStream os = dfs.create(file, true)) {
      os.write("hello".getBytes(StandardCharsets.UTF_8));
    }
    Path link = new Path(base, "mylink");
    dfs.createSymlink(file, link, false);

    // getFileLinkStatus
    out.put("linkStatus_symlink", describeLinkStatus(dfs, link.toString()));
    out.put("linkStatus_file", describeLinkStatus(dfs, file.toString()));
    out.put("linkStatus_dir", describeLinkStatus(dfs, base.toString()));
    try {
      dfs.getFileLinkStatus(new Path(base, "missing"));
      out.put("linkStatus_missing", "OK");
    } catch (Exception e) {
      out.put("linkStatus_missing", errMap(e));
    }

    // getLinkTarget
    out.put("linkTarget_symlink", dfs.getClient().getLinkTarget(link.toString()));
    for (String[] pair : new String[][] {
      {"file", file.toString()},
      {"dir", base.toString()},
      {"missing", base.toString() + "/missing"}
    }) {
      try {
        out.put("linkTarget_" + pair[0], dfs.getClient().getLinkTarget(pair[1]));
      } catch (Exception e) {
        out.put("linkTarget_" + pair[0], errMap(e));
      }
    }

    // isFileClosed
    out.put("isFileClosed_closed", dfs.isFileClosed(file));
    Path openFile = new Path(base, "open.txt");
    try (FSDataOutputStream os = dfs.create(openFile, true)) {
      os.write("writing".getBytes(StandardCharsets.UTF_8));
      os.hflush();
      out.put("isFileClosed_open", dfs.isFileClosed(openFile));
    }
    out.put("isFileClosed_afterClose", dfs.isFileClosed(openFile));
    for (String[] pair : new String[][] {
      {"dir", base.toString()},
      {"missing", base.toString() + "/missing"}
    }) {
      try {
        out.put("isFileClosed_" + pair[0], dfs.isFileClosed(new Path(pair[1])));
      } catch (Exception e) {
        out.put("isFileClosed_" + pair[0], errMap(e));
      }
    }

    // getStoragePolicies
    List<Map<String, Object>> policies = new ArrayList<>();
    List<BlockStoragePolicySpi> all = new ArrayList<>(dfs.getAllStoragePolicies());
    all.sort(Comparator.comparing(BlockStoragePolicySpi::getName));
    for (BlockStoragePolicySpi p : all) {
      Map<String, Object> pm = new LinkedHashMap<>();
      pm.put("name", p.getName());
      if (p instanceof BlockStoragePolicy) {
        pm.put("id", ((BlockStoragePolicy) p).getId());
      }
      pm.put("storageTypes", Arrays.toString(p.getStorageTypes()));
      pm.put("copyOnCreateFile", p.isCopyOnCreateFile());
      policies.add(pm);
    }
    out.put("storagePolicies", policies);

    // getStoragePolicy
    BlockStoragePolicySpi fp = dfs.getStoragePolicy(file);
    BlockStoragePolicySpi dp = dfs.getStoragePolicy(base);
    out.put("storagePolicy_file", fp == null ? null : fp.getName());
    out.put("storagePolicy_dir", dp == null ? null : dp.getName());
    try {
      BlockStoragePolicySpi mp = dfs.getStoragePolicy(new Path(base, "missing"));
      out.put("storagePolicy_missing", mp == null ? null : mp.getName());
    } catch (Exception e) {
      out.put("storagePolicy_missing", errMap(e));
    }

    // setQuotaByStorageType via RPC
    Path qdir = new Path(base, "qdir");
    dfs.mkdirs(qdir);
    dfs.setQuotaByStorageType(qdir, StorageType.SSD, 1048576L);
    ContentSummary cs = dfs.getContentSummary(qdir);
    Map<String, Object> qm = new LinkedHashMap<>();
    qm.put("quota", cs.getQuota());
    qm.put("spaceQuota", cs.getSpaceQuota());
    qm.put("ssdQuota", cs.getTypeQuota(StorageType.SSD));
    qm.put("diskQuota", cs.getTypeQuota(StorageType.DISK));
    out.put("quotaByStorageType_rpc", qm);

    // setQuotaByStorageType via WebHDFS
    if (webhdfsBase != null && !webhdfsBase.isEmpty()) {
      Path wqdir = new Path(base, "wqdir");
      dfs.mkdirs(wqdir);
      URL url = new URL(webhdfsBase + "/webhdfs/v1" + wqdir.toString()
          + "?op=SETQUOTABYSTORAGETYPE&storagetype=DISK&storagespacequota=2097152&user.name=hdfs");
      HttpURLConnection conn = (HttpURLConnection) url.openConnection();
      conn.setRequestMethod("PUT");
      conn.setDoOutput(false);
      int code = conn.getResponseCode();
      conn.disconnect();
      ContentSummary wcs = dfs.getContentSummary(wqdir);
      Map<String, Object> wqm = new LinkedHashMap<>();
      wqm.put("httpStatus", code);
      wqm.put("quota", wcs.getQuota());
      wqm.put("spaceQuota", wcs.getSpaceQuota());
      wqm.put("diskQuota", wcs.getTypeQuota(StorageType.DISK));
      out.put("quotaByStorageType_webhdfs", wqm);
    }

    return out;
  }

  private static Map<String, Object> testMkdirTimes(DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    long before = System.currentTimeMillis();
    dfs.mkdirs(new Path("/diff/times/m1"));
    dfs.mkdirs(new Path("/diff/times/m2/sub"));
    dfs.mkdirs(new Path("/diff/times/symparent"));
    dfs.createSymlink(new Path("/diff/target_file"), new Path("/diff/times/symparent/a/link"), true);
    long after = System.currentTimeMillis();

    for (String p : new String[] {
      "/diff/times/m1",
      "/diff/times/m2",
      "/diff/times/m2/sub",
      "/diff/times/symparent/a"
    }) {
      FileStatus st = dfs.getFileStatus(new Path(p));
      Map<String, Object> info = new LinkedHashMap<>();
      info.put("mtimeNonZero", st.getModificationTime() > 0);
      info.put("mtimeInRange", st.getModificationTime() >= before - 5000L && st.getModificationTime() <= after + 5000L);
      info.put("atimeIsZero", st.getAccessTime() == 0);
      out.put(p, info);
    }
    return out;
  }

  private static boolean isTokenEmpty(Token<?> tok) {
    if (tok == null) return true;
    byte[] id = tok.getIdentifier();
    byte[] pw = tok.getPassword();
    return (id == null || id.length == 0) && (pw == null || pw.length == 0);
  }

  private static Map<String, Object> testAccessDenialAndTokens(Configuration conf, DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    Path sec = new Path("/diff/sec");
    dfs.mkdirs(sec);
    dfs.setPermission(sec, new FsPermission((short) 0755));

    Path readableDir = new Path(sec, "readable_dir");
    dfs.mkdirs(readableDir);
    dfs.setOwner(readableDir, "alice", "alicegrp");
    dfs.setPermission(readableDir, new FsPermission((short) 0755));

    Path secretFile = new Path(readableDir, "secret.txt");
    asUser("alice", () -> {
      try (DistributedFileSystem afs = openDfs(conf, "alice");
           FSDataOutputStream os = afs.create(secretFile, true)) {
        os.write("top-secret-data".getBytes(StandardCharsets.UTF_8));
      }
      return null;
    });
    dfs.setPermission(secretFile, new FsPermission((short) 0600));

    Path privateDir = new Path(sec, "private_dir");
    dfs.mkdirs(privateDir);
    dfs.setOwner(privateDir, "alice", "alicegrp");
    dfs.setPermission(privateDir, new FsPermission((short) 0700));
    Path privFile = new Path(privateDir, "file.txt");
    asUser("alice", () -> {
      try (DistributedFileSystem afs = openDfs(conf, "alice");
           FSDataOutputStream os = afs.create(privFile, true)) {
        os.write("priv".getBytes(StandardCharsets.UTF_8));
      }
      try (DistributedFileSystem afs = openDfs(conf, "alice")) {
        afs.createSymlink(privFile, new Path(privateDir, "link"), false);
      }
      return null;
    });

    // As bob: can list readableDir, CANNOT read secret.txt, listing must NOT have block tokens
    asUser("bob", () -> {
      try (DistributedFileSystem bfs = openDfs(conf, "bob")) {
        FileStatus[] ls = bfs.listStatus(readableDir);
        out.put("bob_listReadableDirCount", ls.length);

        DirectoryListing dl = bfs.getClient().listPaths(readableDir.toString(), HdfsFileStatus.EMPTY_NAME, true);
        boolean allListingTokensEmpty = true;
        int listingBlockCount = 0;
        for (HdfsFileStatus st : dl.getPartialListing()) {
          if (st instanceof HdfsLocatedFileStatus) {
            LocatedBlocks lbs = ((HdfsLocatedFileStatus) st).getLocatedBlocks();
            if (lbs != null) {
              for (LocatedBlock lb : lbs.getLocatedBlocks()) {
                listingBlockCount++;
                if (!isTokenEmpty(lb.getBlockToken())) {
                  allListingTokensEmpty = false;
                }
              }
            }
          }
        }
        out.put("bob_listingBlockCount", listingBlockCount);
        out.put("bob_listingTokensEmpty", allListingTokensEmpty);

        try {
          bfs.open(secretFile).close();
          out.put("bob_openSecret", "OK");
        } catch (Exception e) {
          out.put("bob_openSecret", errMap(e));
        }

        try {
          bfs.getClient().getLocatedBlocks(secretFile.toString(), 0);
          out.put("bob_getBlockLocationsSecret", "OK");
        } catch (Exception e) {
          out.put("bob_getBlockLocationsSecret", errMap(e));
        }

        try {
          bfs.getStoragePolicy(secretFile);
          out.put("bob_getStoragePolicySecret", "OK");
        } catch (Exception e) {
          out.put("bob_getStoragePolicySecret", errMap(e));
        }

        try {
          bfs.listStatus(privateDir);
          out.put("bob_listPrivateDir", "OK");
        } catch (Exception e) {
          out.put("bob_listPrivateDir", errMap(e));
        }

        try {
          bfs.getFileLinkStatus(new Path(privateDir, "link"));
          out.put("bob_linkStatusPrivate", "OK");
        } catch (Exception e) {
          out.put("bob_linkStatusPrivate", errMap(e));
        }

        try {
          bfs.getClient().getLinkTarget(privateDir.toString() + "/link");
          out.put("bob_linkTargetPrivate", "OK");
        } catch (Exception e) {
          out.put("bob_linkTargetPrivate", errMap(e));
        }

        try {
          bfs.isFileClosed(privFile);
          out.put("bob_isFileClosedPrivate", "OK");
        } catch (Exception e) {
          out.put("bob_isFileClosedPrivate", errMap(e));
        }
      }
      return null;
    });

    // As alice: listing still has empty block tokens, while getLocatedBlocks has non-empty block tokens
    asUser("alice", () -> {
      try (DistributedFileSystem afs = openDfs(conf, "alice")) {
        DirectoryListing dl = afs.getClient().listPaths(readableDir.toString(), HdfsFileStatus.EMPTY_NAME, true);
        boolean aliceListingTokensEmpty = true;
        for (HdfsFileStatus st : dl.getPartialListing()) {
          if (st instanceof HdfsLocatedFileStatus) {
            LocatedBlocks lbs = ((HdfsLocatedFileStatus) st).getLocatedBlocks();
            if (lbs != null) {
              for (LocatedBlock lb : lbs.getLocatedBlocks()) {
                if (!isTokenEmpty(lb.getBlockToken())) {
                  aliceListingTokensEmpty = false;
                }
              }
            }
          }
        }
        out.put("alice_listingTokensEmpty", aliceListingTokensEmpty);

        LocatedBlocks lbs = afs.getClient().getLocatedBlocks(secretFile.toString(), 0);
        boolean aliceGetBlocksHasToken = !lbs.getLocatedBlocks().isEmpty()
            && !isTokenEmpty(lbs.getLocatedBlocks().get(0).getBlockToken());
        out.put("alice_getBlockLocationsHasToken", aliceGetBlocksHasToken);
      }
      return null;
    });

    return out;
  }

  private static byte[] makePayload(int len) {
    byte[] data = new byte[len];
    for (int i = 0; i < len; i++) {
      data[i] = (byte) ((i * 31 + 7) & 0xff);
    }
    return data;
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

  private static Map<String, Object> inspectTruncatedFile(
      DistributedFileSystem dfs, Path p, byte[] expected) throws Exception {
    Map<String, Object> m = new LinkedHashMap<>();
    FileStatus st = dfs.getFileStatus(p);
    m.put("len", st.getLen());
    m.put("isClosed", dfs.isFileClosed(p));
    byte[] got = new byte[(int) st.getLen()];
    try (FSDataInputStream in = dfs.open(p)) {
      in.readFully(got);
    }
    m.put("bytesMatch", Arrays.equals(got, expected));
    FileChecksum cs = dfs.getFileChecksum(p);
    m.put("checksumAlg", cs == null ? null : cs.getAlgorithmName());
    m.put("checksumHex", cs == null ? null : bytesToHex(cs.getBytes()));
    return m;
  }

  private static String bytesToHex(byte[] bytes) {
    StringBuilder sb = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      sb.append(String.format("%02x", b & 0xff));
    }
    return sb.toString();
  }

  private static Map<String, Object> testMidBlockTruncate(DistributedFileSystem dfs) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    byte[] full = makePayload(2500);

    // 1. In-place mid-block truncate (no snapshot)
    Path inplace = new Path("/diff/trunc/inplace.bin");
    try (FSDataOutputStream os = dfs.create(inplace, true)) {
      os.write(full);
    }
    boolean readyInplace = dfs.truncate(inplace, 777);
    out.put("inplace_initialReady", readyInplace);
    waitClosed(dfs, inplace);
    out.put("inplace_after", inspectTruncatedFile(dfs, inplace, Arrays.copyOf(full, 777)));
    // Truncate to same length is a no-op returning true
    out.put("inplace_sameLenReady", dfs.truncate(inplace, 777));
    // Truncate larger than current size throws IllegalArgumentException
    try {
      dfs.truncate(inplace, 900);
      out.put("inplace_growErr", "UNEXPECTED_OK");
    } catch (Exception e) {
      out.put("inplace_growErr", errMap(e));
    }

    // 2. Copy-on-truncate (with snapshot)
    Path snapRoot = new Path("/diff/trunc/snaproot");
    dfs.mkdirs(snapRoot);
    dfs.allowSnapshot(snapRoot);
    Path cotLive = new Path(snapRoot, "file.bin");
    try (FSDataOutputStream os = dfs.create(cotLive, true)) {
      os.write(full);
    }
    dfs.createSnapshot(snapRoot, "s1");
    boolean readyCot = dfs.truncate(cotLive, 600);
    out.put("cot_initialReady", readyCot);
    waitClosed(dfs, cotLive);
    out.put("cot_live_after", inspectTruncatedFile(dfs, cotLive, Arrays.copyOf(full, 600)));
    out.put("cot_snap_after", inspectTruncatedFile(dfs, new Path("/diff/trunc/snaproot/.snapshot/s1/file.bin"), full));

    return out;
  }
}
