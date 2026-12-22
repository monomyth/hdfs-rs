package org.apache.hadoop.hdfs.server.namenode;

import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.hdfs.DistributedFileSystem;
import org.apache.hadoop.hdfs.HdfsConfiguration;

/**
 * One Hadoop 3.5.0 client workload. The shell runs it once against a Java
 * NameNode and once against the Rust NameNode, with real DataNodes on both.
 */
public final class WireParity {
    private WireParity() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("WireParity <conf-dir> <result-file>");
        }
        Path confDir = Path.of(args[0]);
        Path result = Path.of(args[1]);
        Configuration conf = new HdfsConfiguration(false);
        conf.addResource(new org.apache.hadoop.fs.Path(confDir.resolve("core-site.xml").toString()));
        conf.addResource(new org.apache.hadoop.fs.Path(confDir.resolve("hdfs-site.xml").toString()));
        StringBuilder out = new StringBuilder();
        try (DistributedFileSystem fs = (DistributedFileSystem) FileSystem.get(conf)) {
            fs.mkdirs(new org.apache.hadoop.fs.Path("/parity"));
            out.append("mkdir /parity\n");
            byte[] payload = "wire-parity-bytes".getBytes(StandardCharsets.UTF_8);
            write(fs, "/parity/file", payload);
            out.append("create /parity/file bytes=").append(payload.length).append('\n');
            byte[] read = read(fs, "/parity/file");
            out.append("read /parity/file sha=").append(sha(read)).append('\n');
            if (!fs.rename(
                    new org.apache.hadoop.fs.Path("/parity/file"),
                    new org.apache.hadoop.fs.Path("/parity/renamed"))) {
                throw new IllegalStateException("rename failed");
            }
            out.append("rename /parity/renamed\n");
            if (!fs.setReplication(new org.apache.hadoop.fs.Path("/parity/renamed"), (short) 2)) {
                throw new IllegalStateException("setReplication failed");
            }
            short replication = fs.getFileStatus(new org.apache.hadoop.fs.Path("/parity/renamed"))
                    .getReplication();
            out.append("setReplication /parity/renamed replication=").append(replication).append('\n');
            write(fs, "/parity/keep", payload);
            out.append("create /parity/keep bytes=").append(payload.length).append('\n');
            try {
                fs.delete(new org.apache.hadoop.fs.Path("/parity"), false);
                throw new IllegalStateException("non-recursive delete of /parity succeeded");
            } catch (org.apache.hadoop.fs.PathIsNotEmptyDirectoryException expected) {
                out.append("delete-nonempty /parity PathIsNotEmptyDirectoryException\n");
            }
            if (!fs.delete(new org.apache.hadoop.fs.Path("/parity/renamed"), false)) {
                throw new IllegalStateException("delete failed");
            }
            out.append("delete /parity/renamed\n");
            out.append("listing ").append(listing(fs, "/parity")).append('\n');
        }
        Files.writeString(result, out.toString());
    }

    static void write(DistributedFileSystem fs, String path, byte[] payload) throws Exception {
        try (OutputStream out = fs.create(new org.apache.hadoop.fs.Path(path), true)) {
            out.write(payload);
        }
    }

    static byte[] read(DistributedFileSystem fs, String path) throws Exception {
        try (FSDataInputStream in = fs.open(new org.apache.hadoop.fs.Path(path))) {
            return in.readAllBytes();
        }
    }

    static String listing(DistributedFileSystem fs, String path) throws Exception {
        StringBuilder out = new StringBuilder();
        for (org.apache.hadoop.fs.FileStatus status :
                fs.listStatus(new org.apache.hadoop.fs.Path(path))) {
            if (out.length() > 0) {
                out.append(',');
            }
            out.append(status.getPath().getName())
                    .append(':')
                    .append(status.getLen())
                    .append(':')
                    .append(status.getReplication());
        }
        return out.toString();
    }

    static String sha(byte[] bytes) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
        StringBuilder out = new StringBuilder();
        for (byte value : digest) {
            out.append(String.format("%02x", value));
        }
        return out.toString();
    }
}
