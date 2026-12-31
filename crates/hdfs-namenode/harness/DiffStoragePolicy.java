import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.PrivilegedExceptionAction;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.*;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.hdfs.tools.StoragePolicyAdmin;
import org.apache.hadoop.security.UserGroupInformation;

public class DiffStoragePolicy {
  public static void main(String[] args) throws Exception {
    if (args.length < 2) {
      System.err.println("usage: DiffStoragePolicy <mode> <arg>");
      System.exit(2);
    }
    String mode = args[0];
    Configuration conf = new Configuration();
    switch (mode) {
      case "run-java-nn": {
        NameNode nn = NameNode.createNameNode(new String[]{}, conf);
        nn.join();
        break;
      }
      case "activate": {
        String[] hp = args[1].split(":");
        InetSocketAddress addr = new InetSocketAddress(hp[0], Integer.parseInt(hp[1]));
        try (HAServiceProtocolClientSideTranslatorPB ha =
            new HAServiceProtocolClientSideTranslatorPB(addr, conf,
                javax.net.SocketFactory.getDefault(), 10_000)) {
          ha.transitionToActive(new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER));
        }
        break;
      }
      case "wait-dn": {
        int want = Integer.parseInt(args[1]);
        try (DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(conf)) {
          for (int i = 0; i < 120; i++) {
            DatanodeInfo[] dns = dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE);
            if (dns.length >= want) return;
            Thread.sleep(250);
          }
          throw new IOException("Timed out waiting for " + want + " live DataNodes");
        }
      }
      case "save-namespace": {
        try (DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(conf)) {
          dfs.setSafeMode(SafeModeAction.ENTER);
          dfs.saveNamespace();
          dfs.setSafeMode(SafeModeAction.LEAVE);
        }
        break;
      }
      case "main": {
        String outPath = args[1];
        String httpAddr = args.length > 2 ? args[2] : conf.get("dfs.namenode.http-address");
        Map<String, Object> out = new LinkedHashMap<>();
        try (DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(conf)) {
          runMain(dfs, conf, httpAddr, out);
        }
        writeJson(outPath, out);
        break;
      }
      case "verify": {
        String outPath = args[1];
        Map<String, Object> out = new LinkedHashMap<>();
        try (DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(conf)) {
          out.put("state", dumpState(dfs));
        }
        writeJson(outPath, out);
        break;
      }
      default:
        throw new IllegalArgumentException("unknown mode: " + mode);
    }
  }

  static void runMain(DistributedFileSystem dfs, Configuration conf, String httpAddr,
      Map<String, Object> out) throws Exception {
    // s1: listPolicies
    Collection<? extends BlockStoragePolicySpi> all = dfs.getAllStoragePolicies();
    List<String> policyList = new ArrayList<>();
    for (BlockStoragePolicySpi p : all) policyList.add(p.toString());
    Collections.sort(policyList);
    out.put("s1_all_policies", policyList);

    // s1b: StoragePolicyAdmin -listPolicies
    out.put("s1_admin_list", runAdmin(conf, "-listPolicies"));

    // s2: default, set, inherit, override, unset
    dfs.mkdirs(new Path("/d1/sub"), new FsPermission((short) 0755));
    writeFile(dfs, "/d1/f1", (short) 1, "hello-d1-f1");
    Map<String, Object> s2 = new LinkedHashMap<>();
    s2.put("root_default", policySummary(dfs, "/"));
    s2.put("f1_default", policySummary(dfs, "/d1/f1"));

    dfs.setStoragePolicy(new Path("/d1"), "COLD");
    s2.put("d1_after_cold", policySummary(dfs, "/d1"));
    s2.put("sub_inherit_cold", policySummary(dfs, "/d1/sub"));
    s2.put("f1_inherit_cold", policySummary(dfs, "/d1/f1"));

    dfs.setStoragePolicy(new Path("/d1/f1"), "WARM");
    s2.put("f1_override_warm", policySummary(dfs, "/d1/f1"));

    dfs.unsetStoragePolicy(new Path("/d1/f1"));
    s2.put("f1_unset_reverts_cold", policySummary(dfs, "/d1/f1"));

    // Leave /d1 = COLD, /d1/sub = ALL_SSD for replay & cross-load verification
    dfs.setStoragePolicy(new Path("/d1/sub"), "ALL_SSD");
    s2.put("sub_all_ssd", policySummary(dfs, "/d1/sub"));
    out.put("s2_set_inherit_unset", s2);

    // s2b: StoragePolicyAdmin -getStoragePolicy / -setStoragePolicy / -unsetStoragePolicy
    Map<String, Object> s2Admin = new LinkedHashMap<>();
    dfs.mkdirs(new Path("/adm"), new FsPermission((short) 0755));
    s2Admin.put("get_unspec", runAdmin(conf, "-getStoragePolicy", "-path", "/adm"));
    s2Admin.put("set_warm", runAdmin(conf, "-setStoragePolicy", "-path", "/adm", "-policy", "WARM"));
    s2Admin.put("get_warm", runAdmin(conf, "-getStoragePolicy", "-path", "/adm"));
    s2Admin.put("unset", runAdmin(conf, "-unsetStoragePolicy", "-path", "/adm"));
    s2Admin.put("get_after_unset", runAdmin(conf, "-getStoragePolicy", "-path", "/adm"));
    out.put("s2_admin", s2Admin);

    // s3: LAZY_PERSIST copyOnCreateFile
    Map<String, Object> s3 = new LinkedHashMap<>();
    dfs.mkdirs(new Path("/lazy"), new FsPermission((short) 0755));
    dfs.setStoragePolicy(new Path("/lazy"), "LAZY_PERSIST");
    s3.put("lazy_dir", policySummary(dfs, "/lazy"));
    writeFile(dfs, "/lazy/f_lazy", (short) 1, "lazy-content");
    s3.put("lazy_file", policySummary(dfs, "/lazy/f_lazy"));
    s3.put("change_lazy_file_err", captureErr(() -> dfs.setStoragePolicy(new Path("/lazy/f_lazy"), "HOT")));
    s3.put("unset_lazy_file_err", captureErr(() -> dfs.unsetStoragePolicy(new Path("/lazy/f_lazy"))));
    s3.put("set_lazy_existing_file_err", captureErr(() -> dfs.setStoragePolicy(new Path("/d1/f1"), "LAZY_PERSIST")));
    out.put("s3_lazy_persist", s3);

    // s4: errors & permissions & satisfyStoragePolicy
    Map<String, Object> s4 = new LinkedHashMap<>();
    s4.put("invalid_policy", captureErr(() -> dfs.setStoragePolicy(new Path("/d1"), "NO_SUCH_POLICY")));
    s4.put("get_missing", captureErr(() -> dfs.getStoragePolicy(new Path("/no_such"))));
    s4.put("set_missing", captureErr(() -> dfs.setStoragePolicy(new Path("/no_such"), "HOT")));
    s4.put("unset_missing", captureErr(() -> dfs.unsetStoragePolicy(new Path("/no_such"))));
    s4.put("satisfy_disabled", captureErr(() -> dfs.satisfyStoragePolicy(new Path("/d1"))));

    dfs.mkdirs(new Path("/restricted"), new FsPermission((short) 0755));
    dfs.mkdirs(new Path("/noread"), new FsPermission((short) 0700));
    UserGroupInformation alice = UserGroupInformation.createRemoteUser("alice");
    s4.put("alice_set_denied", alice.doAs((PrivilegedExceptionAction<String>) () -> {
      try (DistributedFileSystem adfs = (DistributedFileSystem) FileSystem.newInstance(conf)) {
        return captureErr(() -> adfs.setStoragePolicy(new Path("/restricted"), "WARM"));
      }
    }));
    s4.put("alice_unset_denied", alice.doAs((PrivilegedExceptionAction<String>) () -> {
      try (DistributedFileSystem adfs = (DistributedFileSystem) FileSystem.newInstance(conf)) {
        return captureErr(() -> adfs.unsetStoragePolicy(new Path("/restricted")));
      }
    }));
    s4.put("alice_get_denied", alice.doAs((PrivilegedExceptionAction<String>) () -> {
      try (DistributedFileSystem adfs = (DistributedFileSystem) FileSystem.newInstance(conf)) {
        return captureErr(() -> adfs.getStoragePolicy(new Path("/noread")));
      }
    }));
    out.put("s4_errors_perms", s4);

    // s5: WebHDFS
    Map<String, Object> s5 = new LinkedHashMap<>();
    dfs.mkdirs(new Path("/webdir"), new FsPermission((short) 0755));
    s5.put("get_all", httpCall("GET", "http://" + httpAddr + "/webhdfs/v1/?op=GETALLSTORAGEPOLICY&user.name=hdfs"));
    s5.put("set_warm", httpCall("PUT", "http://" + httpAddr + "/webhdfs/v1/webdir?op=SETSTORAGEPOLICY&storagepolicy=WARM&user.name=hdfs"));
    s5.put("get_warm", httpCall("GET", "http://" + httpAddr + "/webhdfs/v1/webdir?op=GETSTORAGEPOLICY&user.name=hdfs"));
    s5.put("unset", httpCall("POST", "http://" + httpAddr + "/webhdfs/v1/webdir?op=UNSETSTORAGEPOLICY&user.name=hdfs"));
    s5.put("get_after_unset", httpCall("GET", "http://" + httpAddr + "/webhdfs/v1/webdir?op=GETSTORAGEPOLICY&user.name=hdfs"));
    // Set /webdir to COLD for cross-load verification
    httpCall("PUT", "http://" + httpAddr + "/webhdfs/v1/webdir?op=SETSTORAGEPOLICY&storagepolicy=COLD&user.name=hdfs");
    s5.put("satisfy_err", httpCall("PUT", "http://" + httpAddr + "/webhdfs/v1/webdir?op=SATISFYSTORAGEPOLICY&user.name=hdfs"));
    out.put("s5_webhdfs", s5);

    // s6: mixed DISK + ARCHIVE block placement
    Map<String, Object> s6 = new LinkedHashMap<>();
    dfs.mkdirs(new Path("/place_hot"), new FsPermission((short) 0755));
    dfs.setStoragePolicy(new Path("/place_hot"), "HOT");
    writeFile(dfs, "/place_hot/file", (short) 1, "hot-block-data");
    s6.put("hot_rep1", blockStorageTypes(dfs, "/place_hot/file"));

    dfs.mkdirs(new Path("/place_cold"), new FsPermission((short) 0755));
    dfs.setStoragePolicy(new Path("/place_cold"), "COLD");
    writeFile(dfs, "/place_cold/file", (short) 1, "cold-block-data");
    s6.put("cold_rep1", blockStorageTypes(dfs, "/place_cold/file"));

    dfs.mkdirs(new Path("/place_warm"), new FsPermission((short) 0755));
    dfs.setStoragePolicy(new Path("/place_warm"), "WARM");
    writeFile(dfs, "/place_warm/file", (short) 2, "warm-block-data");
    s6.put("warm_rep2", blockStorageTypes(dfs, "/place_warm/file"));

    dfs.mkdirs(new Path("/place_ssd_fb"), new FsPermission((short) 0755));
    dfs.setStoragePolicy(new Path("/place_ssd_fb"), "ALL_SSD");
    writeFile(dfs, "/place_ssd_fb/file", (short) 1, "ssd-fallback-data");
    s6.put("all_ssd_fallback_rep1", blockStorageTypes(dfs, "/place_ssd_fb/file"));

    out.put("s6_placement", s6);
    out.put("state", dumpState(dfs));
  }

  static Map<String, Object> dumpState(DistributedFileSystem dfs) throws Exception {
    String[] paths = {
      "/", "/d1", "/d1/sub", "/d1/f1", "/adm", "/lazy", "/lazy/f_lazy",
      "/webdir", "/place_hot/file", "/place_cold/file", "/place_warm/file", "/place_ssd_fb/file"
    };
    Map<String, Object> st = new LinkedHashMap<>();
    for (String p : paths) {
      st.put(p, policySummary(dfs, p));
    }
    return st;
  }

  static Map<String, Object> policySummary(DistributedFileSystem dfs, String path) throws Exception {
    Map<String, Object> m = new LinkedHashMap<>();
    BlockStoragePolicySpi eff = dfs.getStoragePolicy(new Path(path));
    FileStatus fs = dfs.getFileStatus(new Path(path));
    byte statusPolicy = (fs instanceof HdfsFileStatus) ? ((HdfsFileStatus) fs).getStoragePolicy() : -1;
    m.put("effective", eff.getName());
    m.put("statusPolicyId", (int) statusPolicy);
    return m;
  }

  static List<String> blockStorageTypes(DistributedFileSystem dfs, String path) throws Exception {
    LocatedBlocks lbs = dfs.getClient().getLocatedBlocks(path, 0, Long.MAX_VALUE);
    List<String> out = new ArrayList<>();
    for (LocatedBlock lb : lbs.getLocatedBlocks()) {
      for (StorageType st : lb.getStorageTypes()) {
        out.add(st.name());
      }
    }
    Collections.sort(out);
    return out;
  }

  static void writeFile(DistributedFileSystem dfs, String path, short rep, String body) throws Exception {
    try (FSDataOutputStream out = dfs.create(new Path(path), true, 4096, rep, 65536)) {
      out.write(body.getBytes(StandardCharsets.UTF_8));
    }
  }

  @FunctionalInterface interface ThrowingRun { void run() throws Exception; }
  static String captureErr(ThrowingRun r) {
    try {
      r.run();
      return "OK";
    } catch (Exception e) {
      String msg = e.getMessage() == null ? "" : e.getMessage().split("\r?\n")[0];
      return e.getClass().getSimpleName() + ": " + msg;
    }
  }

  static Map<String, Object> runAdmin(Configuration conf, String... args) throws Exception {
    PrintStream origOut = System.out;
    PrintStream origErr = System.err;
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    ByteArrayOutputStream baes = new ByteArrayOutputStream();
    int rc;
    try {
      System.setOut(new PrintStream(baos, true, StandardCharsets.UTF_8));
      System.setErr(new PrintStream(baes, true, StandardCharsets.UTF_8));
      rc = new StoragePolicyAdmin(conf).run(args);
    } finally {
      System.setOut(origOut);
      System.setErr(origErr);
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("rc", rc);
    m.put("out", baos.toString(StandardCharsets.UTF_8).trim());
    m.put("err", baes.toString(StandardCharsets.UTF_8).trim());
    return m;
  }

  static Map<String, Object> httpCall(String method, String urlStr) throws Exception {
    HttpURLConnection conn = (HttpURLConnection) new URL(urlStr).openConnection();
    conn.setRequestMethod(method);
    conn.setConnectTimeout(10_000);
    conn.setReadTimeout(10_000);
    int code = conn.getResponseCode();
    InputStream is = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
    String body = "";
    if (is != null) {
      body = new String(is.readAllBytes(), StandardCharsets.UTF_8).trim();
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("code", code);
    m.put("body", body);
    return m;
  }

  static void writeJson(String path, Object obj) throws Exception {
    try (Writer w = new OutputStreamWriter(new FileOutputStream(path), StandardCharsets.UTF_8)) {
      w.write(toJson(obj));
      w.write("\n");
    }
  }

  @SuppressWarnings("unchecked")
  static String toJson(Object o) {
    if (o == null) return "null";
    if (o instanceof Boolean || o instanceof Number) return o.toString();
    if (o instanceof String) {
      String s = (String) o;
      StringBuilder sb = new StringBuilder().append('"');
      for (int i = 0; i < s.length(); i++) {
        char ch = s.charAt(i);
        if (ch == '"') sb.append("\\\"");
        else if (ch == '\\') sb.append("\\\\");
        else if (ch == '\n') sb.append("\\n");
        else if (ch == '\r') sb.append("\\r");
        else if (ch == '\t') sb.append("\\t");
        else sb.append(ch);
      }
      sb.append('"');
      return sb.toString();
    }
    if (o instanceof List) {
      StringBuilder sb = new StringBuilder("[");
      boolean first = true;
      for (Object item : (List<?>) o) {
        if (!first) sb.append(",");
        first = false;
        sb.append(toJson(item));
      }
      sb.append("]");
      return sb.toString();
    }
    if (o instanceof Map) {
      StringBuilder sb = new StringBuilder("{");
      boolean first = true;
      for (Map.Entry<?, ?> e : ((Map<?, ?>) o).entrySet()) {
        if (!first) sb.append(",");
        first = false;
        sb.append(toJson(String.valueOf(e.getKey()))).append(":").append(toJson(e.getValue()));
      }
      sb.append("}");
      return sb.toString();
    }
    return toJson(o.toString());
  }
}
