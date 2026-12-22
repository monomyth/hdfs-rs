package org.apache.hadoop.hdfs.server.namenode;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;

/** Read one file after failover and append the digest to the result file. */
public final class WireParityRead {
    private WireParityRead() {}

    public static void main(String[] args) throws Exception {
        Path confDir = Path.of(args[0]);
        Path result = Path.of(args[1]);
        Configuration conf = new HdfsConfiguration(false);
        conf.addResource(new org.apache.hadoop.fs.Path(confDir.resolve("core-site.xml").toString()));
        conf.addResource(new org.apache.hadoop.fs.Path(confDir.resolve("hdfs-site.xml").toString()));
        try (DistributedFileSystem fs = (DistributedFileSystem) FileSystem.get(conf)) {
            byte[] read = WireParity.read(fs, "/parity/keep");
            String line = "failover-read /parity/keep sha=" + WireParity.sha(read) + "\n";
            Files.writeString(result, Files.readString(result) + line);
            String expect = WireParity.sha("wire-parity-bytes".getBytes(StandardCharsets.UTF_8));
            if (!WireParity.sha(read).equals(expect)) {
                throw new IllegalStateException("failover read did not match");
            }
        }
    }
}
