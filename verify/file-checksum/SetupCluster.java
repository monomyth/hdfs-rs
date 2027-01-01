import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.permission.*;
import org.apache.hadoop.fs.http.client.HttpFSFileSystem;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import java.io.*;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.*;

public class SetupCluster {
  public static void main(String[] args) throws Exception {
    String cmd = args[0];
    if ("activate".equals(cmd)) {
      String[] hp = args[1].split(":");
      org.apache.hadoop.ha.HAServiceProtocol proto =
          new org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB(
              new java.net.InetSocketAddress(hp[0], Integer.parseInt(hp[1])),
              new Configuration(false));
      proto.transitionToActive(new org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo(
          org.apache.hadoop.ha.HAServiceProtocol.RequestSource.REQUEST_BY_USER));
      System.out.println("ACTIVATED");
      return;
    }
    if ("wait-dn".equals(cmd)) {
      String nnUri = args[1];
      int want = Integer.parseInt(args[2]);
      Configuration conf = new Configuration(false);
      conf.set("fs.defaultFS", nnUri);
      DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(new URI(nnUri), conf);
      for (int i = 0; i < 60; i++) {
        if (dfs.getDataNodeStats(org.apache.hadoop.hdfs.protocol.HdfsConstants.DatanodeReportType.LIVE).length >= want) {
          System.out.println("DN_READY");
          return;
        }
        Thread.sleep(250);
      }
      throw new RuntimeException("Timed out waiting for DataNode");
    }
    if ("setup-ez".equals(cmd)) {
      String nnUri = args[1];
      String kmsUri = args[2];
      Configuration conf = new Configuration(false);
      conf.set("fs.defaultFS", nnUri);
      conf.set("hadoop.security.key.provider.path", kmsUri);
      FileSystem fs = FileSystem.get(new URI(nnUri), conf);
      Path ez = new Path("/ez");
      fs.mkdirs(ez);
      HdfsAdmin admin = new HdfsAdmin(new URI(nnUri), conf);
      admin.createEncryptionZone(ez, "k1");
      System.out.println("EZ_CREATED");
      return;
    }

  }
}
