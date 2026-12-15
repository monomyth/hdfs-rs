import java.net.URI;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager;
import org.apache.hadoop.hdfs.server.namenode.EditLogOutputStream;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.NamespaceInfo;

/**
 * RPC-reachable pieces of TestQuorumJournalManager, TestEpochsAreUnique,
 * and TestJournal, run against whatever JournalNodes the URI names.
 * The upstream JUnit classes construct a Java Journal in-process and cannot
 * be pointed at this binary.
 */
public final class RunHadoopRpc {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("usage: RunHadoopRpc qjournal://host:port;.../jid");
            System.exit(2);
        }
        int passed = 0;
        int failed = 0;
        List<String> failures = new ArrayList<>();
        Configuration conf = new Configuration(false);
        conf.set("hadoop.security.authentication", "simple");
        NamespaceInfo ns = new NamespaceInfo(11, "CID-rpc", "BP-rpc", 1L);
        URI uri = URI.create(args[0]);
        try {
            passed += step("format", failures, () -> {
                try (QuorumJournalManager qjm = new QuorumJournalManager(conf, uri, ns)) {
                    if (qjm.hasSomeData()) {
                        throw new IllegalStateException("journal already had data");
                    }
                    qjm.format(ns, false);
                    if (!qjm.hasSomeData()) {
                        throw new IllegalStateException("format did not persist");
                    }
                }
            });
            passed += step("recover-empty", failures, () -> {
                try (QuorumJournalManager qjm = new QuorumJournalManager(conf, uri, ns)) {
                    qjm.recoverUnfinalizedSegments();
                }
            });
            passed += step("start-and-recover", failures, () -> {
                try (QuorumJournalManager writer = new QuorumJournalManager(conf, uri, ns)) {
                    writer.recoverUnfinalizedSegments();
                    EditLogOutputStream out = writer.startLogSegment(
                            1L, NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
                    out.abort();
                }
                try (QuorumJournalManager reader = new QuorumJournalManager(conf, uri, ns)) {
                    reader.recoverUnfinalizedSegments();
                }
            });
            passed += step("discard", failures, () -> {
                try (QuorumJournalManager qjm = new QuorumJournalManager(conf, uri, ns)) {
                    qjm.discardSegments(1L);
                }
            });
        } catch (Throwable err) {
            failed++;
            failures.add("setup: " + err);
        }
        failed += failures.size();
        // steps that returned 1 are passed; failures were also counted inside step as 0
        // Recompute: each step returns 1 or 0, and failures list has the names.
        System.out.println("hadoop-rpc passed=" + passed + " failed=" + failures.size());
        for (String failure : failures) {
            System.out.println("FAIL " + failure);
        }
        if (!failures.isEmpty()) {
            System.exit(1);
        }
    }

    private static int step(String name, List<String> failures, Step body) {
        try {
            body.run();
            System.out.println("PASS " + name);
            return 1;
        } catch (Throwable err) {
            failures.add(name + ": " + err);
            System.out.println("FAIL " + name + ": " + err);
            return 0;
        }
    }

    private interface Step {
        void run() throws Exception;
    }
}
