import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.crypto.key.KeyProvider;
import org.apache.hadoop.crypto.key.KeyProviderCryptoExtension;
import org.apache.hadoop.crypto.key.kms.KMSClientProvider;
import org.apache.hadoop.crypto.key.kms.LoadBalancingKMSClientProvider;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.hdfs.client.CreateEncryptionZoneFlag;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.ha.protocolPB.HAServiceProtocolClientSideTranslatorPB;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.protocol.HdfsConstants;
import java.net.InetSocketAddress;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.*;

/**
 * Drives Hadoop's own KMSClientProvider and HDFS FileSystem client over HTTPS
 * against both Java 3.5.0 KMS and Rust hdfs-kms for rewrite-parity verification.
 */
public class DiffKms {
  static String hex(byte[] b) {
    StringBuilder sb = new StringBuilder();
    for (byte x : b) sb.append(String.format("%02x", x & 0xff));
    return sb.toString();
  }

  static String sha256(byte[] b) throws Exception {
    return hex(MessageDigest.getInstance("SHA-256").digest(b));
  }

  static void testKmsClientProvider(String kmsUri) throws Exception {
    Configuration conf = new Configuration();
    conf.set("hadoop.security.key.provider.path", kmsUri);
    URI uri = new URI(kmsUri);
    LoadBalancingKMSClientProvider kp = (LoadBalancingKMSClientProvider) new KMSClientProvider.Factory().createProvider(uri, conf);

    // 1. Create key via KMSClientProvider
    KeyProvider.Options opts = KeyProvider.options(conf);
    opts.setCipher("AES/CTR/NoPadding");
    opts.setBitLength(128);
    opts.setDescription("javakp-desc");
    KeyProvider.KeyVersion kv0 = kp.createKey("kpkey1", opts);
    if (!"kpkey1@0".equals(kv0.getVersionName())) {
      throw new RuntimeException("Expected kpkey1@0, got " + kv0.getVersionName());
    }

    // 2. Metadata & getKeys
    KeyProvider.Metadata meta = kp.getMetadata("kpkey1");
    if (meta == null || !"AES/CTR/NoPadding".equals(meta.getCipher()) || meta.getBitLength() != 128) {
      throw new RuntimeException("Unexpected metadata: " + meta);
    }
    if (kp.getMetadata("nonexistent_key_xyz") != null) {
      throw new RuntimeException("Expected null metadata for nonexistent key");
    }
    KeyProvider.Metadata[] metas = kp.getKeysMetadata("kpkey1", "nonexistent_key_xyz");
    if (metas.length != 2 || metas[0] == null || metas[1] != null) {
      throw new RuntimeException("Unexpected getKeysMetadata result");
    }
    if (!kp.getKeys().contains("kpkey1")) {
      throw new RuntimeException("getKeys missing kpkey1");
    }

    // 3. Current version & versions
    KeyProvider.KeyVersion cur = kp.getCurrentKey("kpkey1");
    if (!"kpkey1@0".equals(cur.getVersionName())) {
      throw new RuntimeException("Unexpected current key: " + cur.getVersionName());
    }

    // 4. Generate & decrypt EEK
    KeyProviderCryptoExtension.EncryptedKeyVersion eek0 = kp.generateEncryptedKey("kpkey1");
    KeyProvider.KeyVersion dek0 = kp.decryptEncryptedKey(eek0);
    if (dek0.getMaterial().length != 16) {
      throw new RuntimeException("Expected 16-byte DEK, got " + dek0.getMaterial().length);
    }

    // 5. Rollover + versions + reencrypt single & batch
    KeyProvider.KeyVersion kv1 = kp.rollNewVersion("kpkey1");
    if (!"kpkey1@1".equals(kv1.getVersionName())) {
      throw new RuntimeException("Expected kpkey1@1, got " + kv1.getVersionName());
    }
    List<KeyProvider.KeyVersion> vers = kp.getKeyVersions("kpkey1");
    if (vers.size() != 2) {
      throw new RuntimeException("Expected 2 versions, got " + vers.size());
    }
    KeyProviderCryptoExtension.EncryptedKeyVersion re1 = kp.reencryptEncryptedKey(eek0);
    if (!"kpkey1@1".equals(re1.getEncryptionKeyVersionName())) {
      throw new RuntimeException("Expected reencrypted version kpkey1@1, got " + re1.getEncryptionKeyVersionName());
    }
    KeyProvider.KeyVersion dekAfterRe = kp.decryptEncryptedKey(re1);
    if (!Arrays.equals(dek0.getMaterial(), dekAfterRe.getMaterial())) {
      throw new RuntimeException("DEK changed after reencrypt!");
    }
    List<KeyProviderCryptoExtension.EncryptedKeyVersion> batch = new ArrayList<>();
    batch.add(eek0);
    kp.reencryptEncryptedKeys(batch);
    if (!"kpkey1@1".equals(batch.get(0).getEncryptionKeyVersionName())) {
      throw new RuntimeException("Batch reencrypt failed");
    }
    KeyProvider.KeyVersion dekAfterBatch = kp.decryptEncryptedKey(batch.get(0));
    if (!Arrays.equals(dek0.getMaterial(), dekAfterBatch.getMaterial())) {
      throw new RuntimeException("DEK changed after batch reencrypt!");
    }

    // 6. invalidateCache & deleteKey
    kp.invalidateCache("kpkey1");
    kp.deleteKey("kpkey1");
    if (kp.getMetadata("kpkey1") != null) {
      throw new RuntimeException("Key still exists after deleteKey");
    }
    System.out.println("KMSClientProvider OK for " + kmsUri);
  }

  static void ezCreateAndWrite(String ezPath, String keyName, String filePath, String localFile) throws Exception {
    Configuration conf = new Configuration();
    FileSystem fs = FileSystem.get(conf);
    HdfsAdmin admin = new HdfsAdmin(fs.getUri(), conf);
    fs.mkdirs(new Path(ezPath));
    admin.createEncryptionZone(new Path(ezPath), keyName, EnumSet.noneOf(CreateEncryptionZoneFlag.class));
    byte[] data = Files.readAllBytes(Paths.get(localFile));
    try (FSDataOutputStream out = fs.create(new Path(filePath), true)) {
      out.write(data);
    }
    fs.close();
    System.out.println("JAVA_WROTE_SHA=" + sha256(data));
  }

  static void ezReadSha(String filePath) throws Exception {
    Configuration conf = new Configuration();
    FileSystem fs = FileSystem.get(conf);
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (FSDataInputStream in = fs.open(new Path(filePath))) {
      byte[] buf = new byte[8192];
      int n;
      while ((n = in.read(buf)) >= 0) baos.write(buf, 0, n);
    }
    fs.close();
    System.out.println(sha256(baos.toByteArray()));
  }

  public static void main(String[] args) throws Exception {
    switch (args[0]) {
      case "kms-client":
        testKmsClientProvider(args[1]);
        break;
      case "ez-write":
        ezCreateAndWrite(args[1], args[2], args[3], args[4]);
        break;
      case "ez-read-sha":
        ezReadSha(args[1]);
        break;
      case "activate": {
        String[] hp = args[1].split(":");
        Configuration c = new Configuration();
        HAServiceProtocolClientSideTranslatorPB ha = new HAServiceProtocolClientSideTranslatorPB(
            new InetSocketAddress(hp[0], Integer.parseInt(hp[1])), c,
            org.apache.hadoop.net.NetUtils.getDefaultSocketFactory(c), 15000);
        ha.transitionToActive(new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER));
        ha.close();
        break;
      }
      case "wait-dn": {
        int want = Integer.parseInt(args[1]);
        Configuration c = new Configuration();
        DistributedFileSystem dfs = (DistributedFileSystem) FileSystem.get(c);
        for (int i = 0; i < 80; i++) {
          if (dfs.getDataNodeStats(HdfsConstants.DatanodeReportType.LIVE).length >= want) {
            dfs.close();
            return;
          }
          Thread.sleep(250);
        }
        dfs.close();
        throw new RuntimeException("Timed out waiting for " + want + " live DataNodes");
      }
      default:
        throw new IllegalArgumentException("Unknown mode: " + args[0]);
    }
  }
}
