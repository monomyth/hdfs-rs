package org.apache.hadoop.hdfs.server.namenode;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;

import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.protocol.HdfsFileStatus;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;

/**
 * Hadoop 3.5.0 load of one edit segment written by the Rust NameNode.
 * The retry cache stays enabled, which is the default and the live standby
 * path that rejected an empty client id.
 */
public final class LoadRustEdits {
    private LoadRustEdits() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            throw new IllegalArgumentException("usage: LoadRustEdits <edits> <name-dir>");
        }
        Path edits = Path.of(args[0]);
        Path nameDir = Path.of(args[1]);
        if (Files.exists(nameDir)) {
            deleteTree(nameDir);
        }
        Files.createDirectories(nameDir);
        HdfsConfiguration conf = new HdfsConfiguration();
        conf.set("dfs.namenode.name.dir", nameDir.toUri().toString());
        conf.set("dfs.namenode.edits.dir", nameDir.toUri().toString());
        conf.setBoolean("dfs.image.compress", false);
        conf.setBoolean("dfs.namenode.edits.asynclogging", false);
        conf.setBoolean("dfs.namenode.enable.retrycache", true);
        conf.set("hadoop.security.authentication", "simple");
        NameNode.format(conf);
        byte[] body = Files.readAllBytes(edits);
        int end = txidEnd(body);
        Path current = nameDir.resolve("current");
        Files.write(current.resolve(String.format("edits_%019d-%019d", 1, end)), body);
        FSImage fsImage = new FSImage(
            conf, FSNamesystem.getNamespaceDirs(conf), FSNamesystem.getNamespaceEditsDirs(conf));
        FSNamesystem namesystem = new FSNamesystem(conf, fsImage, false);
        fsImage.recoverTransitionRead(
            HdfsServerConstants.StartupOption.REGULAR,
            namesystem,
            HdfsServerConstants.StartupOption.REGULAR.createRecoveryContext());
        HdfsFileStatus dir = namesystem.getFileInfo("/chip-data/prusa-metrics", true, false, false);
        if (dir == null) {
            throw new IOException("Java loaded the edits but /chip-data/prusa-metrics is missing");
        }
        System.out.println("loaded txid=" + fsImage.getLastAppliedTxId()
            + " path=/chip-data/prusa-metrics");
        namesystem.close();
    }

    private static int txidEnd(byte[] body) {
        int count = 0;
        int pos = 8;
        while (pos + 13 <= body.length) {
            int length = java.nio.ByteBuffer.wrap(body, pos + 1, 4).getInt();
            if (length < 12) {
                break;
            }
            int frame = 1 + length + 4;
            if (pos + frame > body.length) {
                break;
            }
            count++;
            pos += frame;
        }
        return count;
    }

    private static void deleteTree(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException err) {
                    throw new RuntimeException(err);
                }
            });
        }
    }
}
