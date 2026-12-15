import java.io.File;
import java.net.URI;
import java.util.ArrayList;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.NamespaceInfo;

/**
 * Hadoop's QuorumJournalManager client against three Rust JournalNodes.
 *
 * TestQuorumJournalManager (32 tests) builds a MiniJournalCluster, which
 * starts JournalNode threads inside the same JVM. There is no setter for an
 * external address. Running that class executes Java JournalNodes. This spike
 * is the client those tests use, pointed at Rust processes the caller started.
 */
public final class RustQjmSpike {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("usage: RustQjmSpike qjournal://host:port;host:port;host:port/jid");
            System.exit(2);
        }
        Configuration conf = new Configuration(false);
        conf.set("hadoop.security.authentication", "simple");
        NamespaceInfo ns = new NamespaceInfo(11, "CID-spike", "BP-spike", 1L);
        QuorumJournalManager manager = new QuorumJournalManager(conf, URI.create(args[0]), ns);
        try {
            manager.format(ns, false);
            manager.recoverUnfinalizedSegments();
            var stream = manager.startLogSegment(1L, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
            stream.close();
            try {
                manager.finalizeLogSegment(1L, 1L);
                System.out.println("FAIL empty segment was finalized");
            } catch (Exception err) {
                System.out.println("PASS empty finalize refused: " + err.getClass().getSimpleName());
            }
            manager.purgeLogsOlderThan(1L);
            System.out.println("PASS qjm-client format recover start purge");
        } finally {
            manager.close();
        }
    }
}
