import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.hdfs.*;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.hdfs.protocol.*;
import org.apache.hadoop.hdfs.protocolPB.PBHelperClient;
import org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.*;
import org.apache.hadoop.hdfs.protocol.proto.HdfsProtos.*;
import java.io.*;
import java.net.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;

public class StripedChecksum {
  static String hex(byte[] b) {
    StringBuilder s = new StringBuilder();
    for (byte x : b) s.append(String.format("%02x", x & 255));
    return s.toString();
  }
  static void xml(java.nio.file.Path file, Map<String,String> m) throws Exception {
    StringBuilder s = new StringBuilder("<configuration>\n");
    for (Map.Entry<String,String> e : m.entrySet())
      s.append("<property><name>").append(e.getKey()).append("</name><value>")
       .append(e.getValue()).append("</value></property>\n");
    s.append("</configuration>\n");
    Files.write(file, s.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }

  static BlockOpResponseProto send(int port, int opcode, byte[] request) throws Exception {
    try (Socket s = new Socket("127.0.0.1", port)) {
      s.setSoTimeout(20000);
      DataOutputStream out = new DataOutputStream(s.getOutputStream());
      out.writeShort(28);
      out.writeByte(opcode);
      int n = request.length;
      while ((n & ~0x7f) != 0) {
        out.writeByte((n & 0x7f) | 0x80);
        n >>>= 7;
      }
      out.writeByte(n);
      out.write(request);
      out.flush();
      return BlockOpResponseProto.parseDelimitedFrom(s.getInputStream());
    }
  }

  public static void main(String[] args) throws Exception {
    java.nio.file.Path root = Paths.get(args[0]);
    int rpc = 39320, http = 39370;
    Configuration c = new Configuration(false);
    c.addResource("core-default.xml");
    c.addResource("hdfs-default.xml");
    c.set("fs.defaultFS", "hdfs://127.0.0.1:" + rpc);
    c.set("dfs.namenode.rpc-bind-host", "127.0.0.1");
    c.set("dfs.namenode.http-bind-host", "127.0.0.1");
    c.set("hadoop.tmp.dir", root.resolve("tmp").toString());
    c.setLong("dfs.namenode.fs-limits.min-block-size", 65536);
    c.setBoolean("dfs.namenode.datanode.registration.ip-hostname-check", false);
    try {
      DistributedFileSystem fs = (DistributedFileSystem) FileSystem.newInstance(URI.create("hdfs://127.0.0.1:" + rpc), c);
      for (int i = 0; i < 240 && fs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length < 3; i++) {
        Thread.sleep(250);
      }
      HdfsAdmin admin = new HdfsAdmin(URI.create("hdfs://127.0.0.1:" + rpc), c);
      String policy = SystemErasureCodingPolicies.getByID(SystemErasureCodingPolicies.XOR_2_1_POLICY_ID).getName();
      admin.enableErasureCodingPolicy(policy);
      Path dir = new Path("/striped");
      fs.mkdirs(dir);
      admin.setErasureCodingPolicy(dir, policy);
      long mib = 1024L * 1024L;
      long[] sizes = {0, 1, 512, 1024, mib, mib + 1, 2 * mib + 777, 4 * mib, 4 * mib + 4097};
      List<String> files = new ArrayList<>();
      for (long size : sizes) {
        Path p = new Path("/striped/f-" + size);
        byte[] data = new byte[(int) size];
        new Random(size + 17).nextBytes(data);
        try (FSDataOutputStream out = fs.create(p, true, 65536, (short) 1, 4 * mib)) {
          out.write(data);
        }
        files.add(p.toUri().getPath());
      }
      for (String mode : new String[] {"default", "composite"}) {
        java.nio.file.Path conf = root.resolve(mode.equals("default") ? "conf" : "conf-composite");
        Files.createDirectories(conf);
        Map<String,String> core = new LinkedHashMap<>();
        core.put("fs.defaultFS", "hdfs://127.0.0.1:" + rpc);
        core.put("hadoop.proxyuser.hdfs.hosts", "*");
        core.put("hadoop.proxyuser.hdfs.groups", "*");
        xml(conf.resolve("core-site.xml"), core);
        Map<String,String> hdfs = new LinkedHashMap<>();
        hdfs.put("dfs.namenode.rpc-address", "127.0.0.1:" + rpc);
        hdfs.put("dfs.namenode.http-address", "127.0.0.1:" + http);
        hdfs.put("dfs.datanode.address", "127.0.0.1:39366");
        hdfs.put("dfs.datanode.http.address", "127.0.0.1:39364");
        hdfs.put("dfs.datanode.ipc.address", "127.0.0.1:39367");
        hdfs.put("dfs.datanode.data.dir", "file://" + root.resolve("rust-dn"));
        if (mode.equals("composite")) hdfs.put("dfs.checksum.combine.mode", "COMPOSITE_CRC");
        xml(conf.resolve("hdfs-site.xml"), hdfs);
        Map<String,String> hf = new LinkedHashMap<>();
        hf.put("httpfs.proxyuser.hdfs.hosts", "*");
        hf.put("httpfs.proxyuser.hdfs.groups", "*");
        hf.put("httpfs.hadoop.config.dir", conf.toString());
        xml(conf.resolve("httpfs-site.xml"), hf);
        Files.write(conf.resolve("httpfs-signature.secret"), "checksum-test-secret".getBytes(java.nio.charset.StandardCharsets.UTF_8));
      }
      System.out.println("READY");
      System.out.flush();
      BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
      String line;
      while ((line = in.readLine()) != null) {
        if (line.equals("quit")) break;
        int rustPort = Integer.parseInt(line);
        int diffs = 0, checks = 0;
        for (String file : files) {
          LocatedBlocks lbs = fs.getClient().getLocatedBlocks(file, 0, Long.MAX_VALUE);
          for (LocatedBlock lb : lbs.getLocatedBlocks()) {
            LocatedStripedBlock sb = (LocatedStripedBlock) lb;
            for (BlockChecksumTypeProto type : BlockChecksumTypeProto.values()) {
              OpBlockGroupChecksumProto req = OpBlockGroupChecksumProto.newBuilder()
                .setHeader(BaseHeaderProto.newBuilder()
                  .setBlock(PBHelperClient.convert(sb.getBlock())).build())
                .setDatanodes(PBHelperClient.convertToProto(sb.getLocations()))
                .addAllBlockTokens(PBHelperClient.convert(sb.getBlockTokens()))
                .setEcPolicy(PBHelperClient.convertErasureCodingPolicy(lbs.getErasureCodingPolicy()))
                .addAllBlockIndices(PBHelperClient.convertBlockIndices(sb.getBlockIndices()))
                .setRequestedNumBytes(sb.getBlockSize())
                .setBlockChecksumOptions(BlockChecksumOptionsProto.newBuilder()
                  .setBlockChecksumType(type).setStripeLength(0))
                .build();
              BlockOpResponseProto a = send(sb.getLocations()[0].getXferPort(), 90, req.toByteArray());
              BlockOpResponseProto b = send(rustPort, 90, req.toByteArray());
              checks++;
              boolean ok = a.getStatus() == org.apache.hadoop.hdfs.protocol.proto.DataTransferProtos.Status.SUCCESS
                  && b.getStatus() == a.getStatus()
                  && a.getChecksumResponse().equals(b.getChecksumResponse());
              if (!ok) {
                diffs++;
                System.out.println("DIFF " + file + " " + type + "\njava=" + a + "rust=" + b);
              }
            }
          }
        }
        System.out.println("DATANODE checks=" + checks + " differences=" + diffs);
        System.out.flush();
      }
    } finally {

    }
  }
}
