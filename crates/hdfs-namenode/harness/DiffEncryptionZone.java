import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.PrivilegedExceptionAction;
import java.util.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.client.CreateEncryptionZoneFlag;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.hdfs.protocol.*;
import org.apache.hadoop.hdfs.server.namenode.NameNode;
import org.apache.hadoop.security.UserGroupInformation;

public class DiffEncryptionZone {
  public static void main(String[] args) throws Exception {
    if (args.length < 1) {
      System.err.println("usage: DiffEncryptionZone <mode> <arg>");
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
          throw new IOException("only " + dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length + " DNs registered");
        }
      }
      case "main": {
        String httpBase = args[1];
        runMain(conf, httpBase);
        break;
      }
      case "verify": {
        runVerify(conf);
        break;
      }
      case "read-sha": {
        String path = args[1];
        try (DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(conf);
             FSDataInputStream in = dfs.open(new Path(path))) {
          byte[] data = in.readAllBytes();
          System.out.println(sha256Hex(data));
        }
        break;
      }
      case "save-ns": {
        try (DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(conf)) {
          dfs.setSafeMode(SafeModeAction.ENTER);
          dfs.saveNamespace();
          dfs.setSafeMode(SafeModeAction.LEAVE);
        }
        break;
      }
      default:
        throw new IllegalArgumentException("unknown mode: " + mode);
    }
  }

  private static byte[] patternBytes(int len, int seed) {
    byte[] b = new byte[len];
    for (int i = 0; i < len; i++) {
      b[i] = (byte) ((i * 31 + seed * 17 + (i >> 7)) & 0xff);
    }
    return b;
  }

  private static String sha256Hex(byte[] data) throws Exception {
    MessageDigest md = MessageDigest.getInstance("SHA-256");
    byte[] digest = md.digest(data);
    StringBuilder sb = new StringBuilder();
    for (byte b : digest) sb.append(String.format("%02x", b & 0xff));
    return sb.toString();
  }

  private static String errSummary(Throwable t) {
    String msg = t.getMessage();
    if (msg == null) msg = "";
    int nl = msg.indexOf('\n');
    if (nl >= 0) msg = msg.substring(0, nl);
    return t.getClass().getSimpleName() + ": " + msg;
  }

  private static String httpGet(String urlStr) throws Exception {
    HttpURLConnection conn = (HttpURLConnection) new URL(urlStr).openConnection();
    conn.setRequestMethod("GET");
    int code = conn.getResponseCode();
    InputStream is = code < 400 ? conn.getInputStream() : conn.getErrorStream();
    byte[] body = is != null ? is.readAllBytes() : new byte[0];
    return code + ":" + new String(body, StandardCharsets.UTF_8);
  }

  private static List<String> listZonesSummary(DistributedFileSystem dfs) throws Exception {
    List<String> out = new ArrayList<>();
    RemoteIterator<EncryptionZone> it = dfs.listEncryptionZones();
    while (it.hasNext()) {
      EncryptionZone z = it.next();
      out.add(z.getPath() + "|" + z.getKeyName() + "|" + z.getSuite().getName() + "|" + z.getVersion().getVersion());
    }
    Collections.sort(out);
    return out;
  }

  private static void writeFile(DistributedFileSystem dfs, String path, byte[] data) throws Exception {
    try (FSDataOutputStream os = dfs.create(new Path(path), true)) {
      os.write(data);
    }
  }

  private static byte[] readFile(DistributedFileSystem dfs, String path) throws Exception {
    try (FSDataInputStream is = dfs.open(new Path(path))) {
      return is.readAllBytes();
    }
  }

  private static void runMain(Configuration conf, String httpBase) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    try (DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(conf)) {
      HdfsAdmin admin = new HdfsAdmin(dfs.getUri(), conf);

      // 1. ServerDefaults keyProviderUri
      FsServerDefaults sd = dfs.getServerDefaults(new Path("/"));
      out.put("server_defaults_kp_set", sd.getKeyProviderUri() != null && !sd.getKeyProviderUri().isEmpty());

      // Setup directories & plain file
      dfs.mkdirs(new Path("/ez1"));
      dfs.mkdirs(new Path("/ez2"));
      dfs.mkdirs(new Path("/ez_del"));
      dfs.mkdirs(new Path("/nonempty"));
      writeFile(dfs, "/nonempty/x.txt", "hi".getBytes(StandardCharsets.UTF_8));
      writeFile(dfs, "/plain.txt", "plain-content".getBytes(StandardCharsets.UTF_8));

      // 2. Create encryption zones & error cases
      dfs.createEncryptionZone(new Path("/ez1"), "ezkey128");
      dfs.createEncryptionZone(new Path("/ez2"), "ezkey256");
      dfs.createEncryptionZone(new Path("/ez_del"), "ezkey128");
      dfs.mkdirs(new Path("/ez1/sub"));
      dfs.createEncryptionZone(new Path("/ez1/sub"), "ezkey256");

      Map<String, String> errs = new LinkedHashMap<>();
      try { dfs.createEncryptionZone(new Path("/no_such_dir"), "ezkey128"); errs.put("missing_dir", "OK"); }
      catch (Exception e) { errs.put("missing_dir", errSummary(e)); }
      try { dfs.createEncryptionZone(new Path("/plain.txt"), "ezkey128"); errs.put("on_file", "OK"); }
      catch (Exception e) { errs.put("on_file", errSummary(e)); }
      try { dfs.createEncryptionZone(new Path("/nonempty"), "ezkey128"); errs.put("non_empty", "OK"); }
      catch (Exception e) { errs.put("non_empty", errSummary(e)); }
      try { dfs.createEncryptionZone(new Path("/ez1"), "ezkey128"); errs.put("already_ez", "OK"); }
      catch (Exception e) { errs.put("already_ez", errSummary(e)); }
      try { dfs.createEncryptionZone(new Path("/ez_badkey"), "missing_key"); errs.put("missing_key", "OK"); }
      catch (Exception e) { errs.put("missing_key", errSummary(e)); }

      // Non-superuser createEncryptionZone
      UserGroupInformation bob = UserGroupInformation.createRemoteUser("bob");
      errs.put("non_superuser_create", bob.doAs((PrivilegedExceptionAction<String>) () -> {
        try (DistributedFileSystem bdfs = (DistributedFileSystem) FileSystem.get(conf)) {
          bdfs.createEncryptionZone(new Path("/ez_bob"), "ezkey128");
          return "OK";
        } catch (Exception e) {
          return e.getClass().getSimpleName();
        }
      }));
      out.put("create_errors", errs);
      out.put("zones_initial", listZonesSummary(dfs));

      // 3. getEZForPath
      EncryptionZone ezForEz1 = dfs.getEZForPath(new Path("/ez1"));
      EncryptionZone ezForSub = dfs.getEZForPath(new Path("/ez1/sub"));
      EncryptionZone ezForPlain = dfs.getEZForPath(new Path("/plain.txt"));
      out.put("ez_for_ez1", ezForEz1 == null ? null : ezForEz1.getPath() + "|" + ezForEz1.getKeyName());
      out.put("ez_for_sub", ezForSub == null ? null : ezForSub.getPath() + "|" + ezForSub.getKeyName());
      out.put("ez_for_plain", ezForPlain == null ? null : ezForPlain.getPath());

      // 4. Write & read encrypted files (0-byte, small, multi-block AES-128, AES-256)
      byte[] emptyData = new byte[0];
      byte[] smallData = patternBytes(37, 1);
      byte[] multiData = patternBytes(300_000, 2);
      byte[] big256Data = patternBytes(200_000, 3);

      writeFile(dfs, "/ez1/empty.bin", emptyData);
      writeFile(dfs, "/ez1/small.bin", smallData);
      writeFile(dfs, "/ez1/multi.bin", multiData);
      writeFile(dfs, "/ez2/big256.bin", big256Data);

      out.put("read_empty_ok", Arrays.equals(emptyData, readFile(dfs, "/ez1/empty.bin")));
      out.put("read_small_ok", Arrays.equals(smallData, readFile(dfs, "/ez1/small.bin")));
      out.put("read_multi_ok", Arrays.equals(multiData, readFile(dfs, "/ez1/multi.bin")));
      out.put("read_big256_ok", Arrays.equals(big256Data, readFile(dfs, "/ez2/big256.bin")));

      // Random-offset pread across non-16-byte-aligned and block-boundary offsets
      boolean preadOk = true;
      int[] offsets = {0, 1, 15, 16, 17, 131071, 131072, 131073, 250000};
      try (FSDataInputStream in = dfs.open(new Path("/ez1/multi.bin"))) {
        for (int off : offsets) {
          byte[] buf = new byte[103];
          in.readFully(off, buf);
          byte[] expected = Arrays.copyOfRange(multiData, off, off + buf.length);
          if (!Arrays.equals(buf, expected)) {
            preadOk = false;
            break;
          }
        }
      }
      out.put("pread_offsets_ok", preadOk);

      // FileStatus & FileEncryptionInfo checks
      HdfsFileStatus stSmall = dfs.getClient().getFileInfo("/ez1/small.bin");
      HdfsFileStatus stPlain = dfs.getClient().getFileInfo("/plain.txt");
      FileEncryptionInfo fei128 = admin.getFileEncryptionInfo(new Path("/ez1/small.bin"));
      FileEncryptionInfo fei256 = admin.getFileEncryptionInfo(new Path("/ez2/big256.bin"));
      out.put("status_small_encrypted", stSmall.isEncrypted());
      out.put("status_plain_encrypted", stPlain.isEncrypted());
      out.put("fei128", fei128.getCipherSuite().getName() + "|" + fei128.getCryptoProtocolVersion().getVersion()
          + "|" + fei128.getKeyName() + "|iv=" + fei128.getIV().length + "|edek=" + fei128.getEncryptedDataEncryptionKey().length);
      out.put("fei256", fei256.getCipherSuite().getName() + "|" + fei256.getCryptoProtocolVersion().getVersion()
          + "|" + fei256.getKeyName() + "|iv=" + fei256.getIV().length + "|edek=" + fei256.getEncryptedDataEncryptionKey().length);

      // Raw ciphertext differs from plaintext
      byte[] rawSmall = readFile(dfs, "/.reserved/raw/ez1/small.bin");
      out.put("raw_differs_from_plain", rawSmall.length == smallData.length && !Arrays.equals(rawSmall, smallData));

      // 5. Rename & delete across zone boundaries
      Map<String, String> mv = new LinkedHashMap<>();
      mv.put("same_ez", String.valueOf(dfs.rename(new Path("/ez1/small.bin"), new Path("/ez1/small_moved.bin"))));
      try { dfs.rename(new Path("/ez1/small_moved.bin"), new Path("/outside.bin")); mv.put("ez_to_nonez", "OK"); }
      catch (Exception e) { mv.put("ez_to_nonez", errSummary(e)); }
      try { dfs.rename(new Path("/plain.txt"), new Path("/ez1/from_outside.bin")); mv.put("nonez_to_ez", "OK"); }
      catch (Exception e) { mv.put("nonez_to_ez", errSummary(e)); }
      try { dfs.rename(new Path("/ez1/small_moved.bin"), new Path("/ez2/cross.bin")); mv.put("ez1_to_ez2", "OK"); }
      catch (Exception e) { mv.put("ez1_to_ez2", errSummary(e)); }
      mv.put("rename_ez_root", String.valueOf(dfs.rename(new Path("/ez2"), new Path("/ez2_renamed"))));
      mv.put("delete_ez_root", String.valueOf(dfs.delete(new Path("/ez_del"), true)));
      out.put("rename_delete", mv);
      out.put("zones_after_mv_del", listZonesSummary(dfs));
      out.put("read_after_ez_rename_ok", Arrays.equals(big256Data, readFile(dfs, "/ez2_renamed/big256.bin")));

      // 6. Per-zone trash
      admin.provisionEncryptionZoneTrash(new Path("/ez1"));
      Map<String, String> trashMap = new LinkedHashMap<>();
      try { admin.provisionEncryptionZoneTrash(new Path("/ez1")); trashMap.put("reprovision", "OK"); }
      catch (Exception e) { trashMap.put("reprovision", e.getClass().getSimpleName()); }
      try { admin.provisionEncryptionZoneTrash(new Path("/nonempty")); trashMap.put("non_ez", "OK"); }
      catch (Exception e) { trashMap.put("non_ez", errSummary(e)); }
      trashMap.put("root_ez1_file", dfs.getTrashRoot(new Path("/ez1/small_moved.bin")).toUri().getPath());
      trashMap.put("root_plain_file", dfs.getTrashRoot(new Path("/plain.txt")).toUri().getPath());

      writeFile(dfs, "/ez1/trashme.bin", "bye".getBytes(StandardCharsets.UTF_8));
      Trash trash = new Trash(dfs, conf);
      boolean moved = trash.moveToTrash(new Path("/ez1/trashme.bin"));
      trashMap.put("moved_to_trash", String.valueOf(moved));
      trashMap.put("in_ez_trash", String.valueOf(dfs.exists(new Path("/ez1/.Trash/hdfs/Current/ez1/trashme.bin"))));
      out.put("trash", trashMap);

      // 7. WebHDFS checks
      Map<String, Object> wh = new LinkedHashMap<>();
      String whDefaults = httpGet(httpBase + "/webhdfs/v1/?op=GETSERVERDEFAULTS&user.name=hdfs");
      wh.put("defaults_has_kp", whDefaults.startsWith("200:") && whDefaults.contains("kms://http@"));
      String whEncStat = httpGet(httpBase + "/webhdfs/v1/ez1/small_moved.bin?op=GETFILESTATUS&user.name=hdfs");
      wh.put("enc_stat_has_encBit", whEncStat.startsWith("200:") && whEncStat.contains("\"encBit\":true"));
      String whPlainStat = httpGet(httpBase + "/webhdfs/v1/plain.txt?op=GETFILESTATUS&user.name=hdfs");
      wh.put("plain_stat_no_encBit", whPlainStat.startsWith("200:") && !whPlainStat.contains("encBit"));
      String whTrashRoot = httpGet(httpBase + "/webhdfs/v1/ez1/small_moved.bin?op=GETTRASHROOT&user.name=hdfs");
      wh.put("trash_root_ez1", whTrashRoot);
      out.put("webhdfs", wh);
    }
    System.out.println(toJson(out));
  }

  private static void runVerify(Configuration conf) throws Exception {
    Map<String, Object> out = new LinkedHashMap<>();
    try (DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(conf)) {
      HdfsAdmin admin = new HdfsAdmin(dfs.getUri(), conf);
      out.put("zones", listZonesSummary(dfs));
      FileEncryptionInfo fei1 = admin.getFileEncryptionInfo(new Path("/ez1/small_moved.bin"));
      FileEncryptionInfo fei2 = admin.getFileEncryptionInfo(new Path("/ez2_renamed/big256.bin"));
      out.put("fei1_key", fei1 == null ? null : fei1.getKeyName() + "|" + fei1.getCipherSuite().getName());
      out.put("fei2_key", fei2 == null ? null : fei2.getKeyName() + "|" + fei2.getCipherSuite().getName());
      out.put("ez_for_sub", dfs.getEZForPath(new Path("/ez1/sub")).getKeyName());
      out.put("ez_trash_exists", dfs.exists(new Path("/ez1/.Trash/hdfs/Current/ez1/trashme.bin")));
    }
    System.out.println(toJson(out));
  }

  private static String toJson(Object obj) {
    if (obj == null) return "null";
    if (obj instanceof Boolean || obj instanceof Number) return obj.toString();
    if (obj instanceof String s) {
      return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r") + "\"";
    }
    if (obj instanceof List<?> list) {
      StringBuilder sb = new StringBuilder("[");
      for (int i = 0; i < list.size(); i++) {
        if (i > 0) sb.append(",");
        sb.append(toJson(list.get(i)));
      }
      return sb.append("]").toString();
    }
    if (obj instanceof Map<?, ?> map) {
      StringBuilder sb = new StringBuilder("{");
      boolean first = true;
      for (Map.Entry<?, ?> e : map.entrySet()) {
        if (!first) sb.append(",");
        first = false;
        sb.append(toJson(e.getKey().toString())).append(":").append(toJson(e.getValue()));
      }
      return sb.append("}").toString();
    }
    return toJson(obj.toString());
  }
}
