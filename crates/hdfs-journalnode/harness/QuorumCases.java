package org.hdfs.journal.harness;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.QJMTestUtil;
import org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol;
import org.apache.hadoop.hdfs.qjournal.protocol.RequestInfo;
import org.apache.hadoop.hdfs.qjournal.protocolPB.QJournalProtocolPB;
import org.apache.hadoop.hdfs.qjournal.protocolPB.QJournalProtocolTranslatorPB;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.namenode.EditLogInputStream;
import org.apache.hadoop.hdfs.server.namenode.EditLogOutputStream;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.NamespaceInfo;
import org.apache.hadoop.ipc.ProtobufRpcEngine2;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.net.NetUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Cases from {@code TestQuorumJournalManager} driven at three external Rust
 * JournalNodes. The upstream class builds a Java {@code JournalNode} in
 * {@code MiniJournalCluster}, so these methods are the same client calls
 * with process stop and start in place of {@code stopAndJoin}.
 */
public class QuorumCases {
    private static final int LAYOUT = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    private static final NamespaceInfo NS = QJMTestUtil.FAKE_NSINFO;
    private static final long INVALID = HdfsServerConstants.INVALID_TXID;

    private static RustTrio cluster;

    @BeforeAll
    static void startCluster() throws Exception {
        String bin = System.getenv().getOrDefault("RUST_BIN", "target/debug/hdfs-journalnode");
        cluster = RustTrio.start(Path.of(bin));
    }

    @AfterAll
    static void stopCluster() {
        if (cluster != null) {
            cluster.close();
        }
    }

    /**
     * {@code TestQuorumJournalManager.setupLoggers345} and
     * {@code doOutOfSyncTest} (lines 583-605 and 454-468). Lengths 3, 4, and 5.
     * The node that holds txid 5 is down for recovery, so the recovered end is 4.
     */
    @Test
    void recoveryWithUnequalSegmentLengths() throws Exception {
        String jid = "unequal";
        cluster.ensureAllUp();
        try (QuorumJournalManager qjm = qjm(jid)) {
            qjm.format(NS, false);
            qjm.recoverUnfinalizedSegments();
            EditLogOutputStream stream = qjm.startLogSegment(1, LAYOUT);
            try {
                QJMTestUtil.writeTxns(stream, 1, 3);
                cluster.stop(0);
                QJMTestUtil.writeTxns(stream, 4, 1);
                cluster.stop(1);
                Exception err = assertThrows(Exception.class, () -> QJMTestUtil.writeTxns(stream, 5, 1));
                assertTrue(chain(err).contains("QuorumException"), chain(err));
            } finally {
                stream.abort();
                cluster.ensureAllUp();
            }
        }
        cluster.stop(2);
        try (QuorumJournalManager recovery = qjm(jid)) {
            assertEquals(4L, QJMTestUtil.recoverAndReturnLastTxn(recovery));
        } finally {
            cluster.ensureAllUp();
        }
    }

    /**
     * {@code Journal.newEpoch} ({@code Journal.java} 347-349) and
     * {@code Journal.checkRequest} ({@code Journal.java} 486-489). A writer
     * that still uses the epoch from before {@code newEpoch} is rejected.
     */
    @Test
    void staleEpochWriterRejectedAfterNewEpoch() throws Exception {
        String jid = "staleepoch";
        cluster.ensureAllUp();
        QJournalProtocol node = proxy(cluster.rpcAddress(0));
        try {
            node.format(jid, null, NS, false);
            node.newEpoch(jid, null, NS, 1L);
            node.newEpoch(jid, null, NS, 2L);
            IOException err = assertThrows(IOException.class, () -> node.heartbeat(
                    new RequestInfo(jid, null, 1L, 1L, INVALID)));
            assertTrue(err.toString().contains("epoch"), err.toString());
        } finally {
            RPC.stopProxy(node);
        }
    }

    /**
     * {@code TestQuorumJournalManager.testCrashAtBeginningOfSegment}
     * (lines 291-310). The writer starts segment 4 and crashes before the
     * first transaction. Recovery keeps 1-3, then the next writer continues at 4.
     */
    @Test
    void crashMidSegmentThenRecovery() throws Exception {
        String jid = "crashmid";
        cluster.ensureAllUp();
        try (QuorumJournalManager qjm = qjm(jid)) {
            qjm.format(NS, false);
            qjm.recoverUnfinalizedSegments();
            writeFinalized(qjm, 1, 3);
            EditLogOutputStream crashed = qjm.startLogSegment(4, LAYOUT);
            crashed.abort();
        }
        try (QuorumJournalManager recovery = qjm(jid)) {
            recovery.recoverUnfinalizedSegments();
            assertEquals(3L, lastFinalized(recovery));
            writeFinalized(recovery, 4, 3);
            assertEquals(6L, lastFinalized(recovery));
        }
    }

    /**
     * {@code TestQuorumJournalManager.testReaderWhileAnotherWrites}
     * (lines 181-234). A finalized segment is visible. An open segment is
     * omitted until {@code inProgressOk} is false no longer applies, then
     * finalize makes both segments readable.
     */
    @Test
    void finalizedAndInProgressSelection() throws Exception {
        String jid = "select";
        cluster.ensureAllUp();
        try (QuorumJournalManager writer = qjm(jid)) {
            writer.format(NS, false);
            writer.recoverUnfinalizedSegments();
            writeFinalized(writer, 1, 3);
            try (QuorumJournalManager reader = qjm(jid)) {
                List<EditLogInputStream> streams = new ArrayList<>();
                reader.selectInputStreams(streams, 0, false);
                try {
                    assertEquals(1, streams.size());
                    QJMTestUtil.verifyEdits(streams, 1, 3);
                } finally {
                    closeAll(streams);
                }
            }
            EditLogOutputStream open = writer.startLogSegment(4, LAYOUT);
            QJMTestUtil.writeTxns(open, 4, 3);
            try (QuorumJournalManager reader = qjm(jid)) {
                List<EditLogInputStream> streams = new ArrayList<>();
                reader.selectInputStreams(streams, 0, false);
                try {
                    assertEquals(1, streams.size());
                    assertEquals(3L, streams.get(0).getLastTxId());
                } finally {
                    closeAll(streams);
                }
            }
            open.close();
            writer.finalizeLogSegment(4, 6);
            try (QuorumJournalManager reader = qjm(jid)) {
                List<EditLogInputStream> streams = new ArrayList<>();
                reader.selectInputStreams(streams, 0, false);
                try {
                    assertEquals(2, streams.size());
                    QJMTestUtil.verifyEdits(streams, 1, 6);
                } finally {
                    closeAll(streams);
                }
            }
        }
    }

    /**
     * {@code TestQuorumJournalManager.testOneJNMissingSegments} (lines 244-263).
     * One journal is down for segment 4-6, comes back, and a later segment is
     * written. A reader still sees transactions 1 through 9.
     */
    @Test
    void missedSegmentsCatchUp() throws Exception {
        String jid = "missed";
        cluster.ensureAllUp();
        try (QuorumJournalManager writer = qjm(jid)) {
            writer.format(NS, false);
            writer.recoverUnfinalizedSegments();
            writeFinalized(writer, 1, 3);
            cluster.stop(0);
            try {
                writeFinalized(writer, 4, 3);
            } finally {
                cluster.start(0);
            }
            writeFinalized(writer, 7, 3);
            cluster.stop(1);
            try (QuorumJournalManager reader = qjm(jid)) {
                List<EditLogInputStream> streams = new ArrayList<>();
                reader.selectInputStreams(streams, 1, false);
                try {
                    QJMTestUtil.verifyEdits(streams, 1, 9);
                } finally {
                    closeAll(streams);
                }
            }
        } finally {
            cluster.ensureAllUp();
        }
    }

    private static String chain(Throwable err) {
        StringBuilder out = new StringBuilder();
        Throwable cur = err;
        while (cur != null) {
            out.append(cur.getClass().getName()).append(' ');
            if (cur.getMessage() != null) {
                out.append(cur.getMessage()).append(' ');
            }
            cur = cur.getCause();
        }
        return out.toString();
    }

    private static void writeFinalized(QuorumJournalManager qjm, long start, int count) throws IOException {
        EditLogOutputStream stream = qjm.startLogSegment(start, LAYOUT);
        QJMTestUtil.writeTxns(stream, start, count);
        stream.close();
        qjm.finalizeLogSegment(start, start + count - 1);
    }

    private static long lastFinalized(QuorumJournalManager qjm) throws IOException {
        List<EditLogInputStream> streams = new ArrayList<>();
        try {
            qjm.selectInputStreams(streams, 0, false);
            long last = 0;
            for (EditLogInputStream stream : streams) {
                last = stream.getLastTxId();
            }
            return last;
        } finally {
            closeAll(streams);
        }
    }

    private static void closeAll(List<EditLogInputStream> streams) {
        for (EditLogInputStream stream : streams) {
            try {
                stream.close();
            } catch (IOException ignored) {
                // The assertion above already recorded the read result.
            }
        }
    }

    private static QuorumJournalManager qjm(String jid) throws IOException {
        Configuration conf = new Configuration(false);
        conf.set("hadoop.security.authentication", "simple");
        conf.setInt("ipc.client.connect.max.retries", 1);
        conf.setInt("ipc.client.connect.retry.interval", 200);
        return new QuorumJournalManager(conf, cluster.uri(jid), NS);
    }

    private static QJournalProtocol proxy(String address) throws IOException {
        Configuration conf = new Configuration(false);
        conf.set("hadoop.security.authentication", "simple");
        RPC.setProtocolEngine(conf, QJournalProtocolPB.class, ProtobufRpcEngine2.class);
        InetSocketAddress addr = NetUtils.createSocketAddr(address);
        QJournalProtocolPB pb = RPC.getProxy(
                QJournalProtocolPB.class, RPC.getProtocolVersion(QJournalProtocolPB.class), addr, conf);
        return new QJournalProtocolTranslatorPB(pb);
    }

    static final class RustTrio implements AutoCloseable {
        private final Path root;
        private final Path binary;
        private final Process[] processes = new Process[3];
        private final int[] rpc = {14020, 14021, 14022};

        private RustTrio(Path root, Path binary) {
            this.root = root;
            this.binary = binary;
        }

        static RustTrio start(Path binary) throws Exception {
            Path root = Files.createTempDirectory("rust-qjm");
            RustTrio trio = new RustTrio(root, binary);
            for (int i = 0; i < 3; i++) {
                trio.start(i);
            }
            return trio;
        }

        URI uri(String jid) {
            return URI.create("qjournal://127.0.0.1:" + rpc[0] + ";127.0.0.1:" + rpc[1]
                    + ";127.0.0.1:" + rpc[2] + "/" + jid);
        }

        String rpcAddress(int index) {
            return "127.0.0.1:" + rpc[index];
        }

        void stop(int index) throws Exception {
            Process process = processes[index];
            if (process == null) {
                return;
            }
            process.destroy();
            process.waitFor();
            processes[index] = null;
            waitClosed(rpc[index]);
        }

        void start(int index) throws Exception {
            if (processes[index] != null && processes[index].isAlive()) {
                return;
            }
            Path edits = root.resolve("jn" + index);
            Files.createDirectories(edits);
            int http = rpc[index] + 100;
            Path config = root.resolve("jn" + index + ".json");
            Files.writeString(config, "{\"dfs.journalnode.edits.dir\":\"" + edits
                    + "\",\"dfs.journalnode.rpc-address\":\"127.0.0.1:" + rpc[index]
                    + "\",\"dfs.journalnode.http-address\":\"127.0.0.1:" + http + "\"}\n");
            Process process = new ProcessBuilder(binary.toString(), "--config", config.toString(), "--no-drop-in")
                    .redirectOutput(root.resolve("jn" + index + ".log").toFile())
                    .redirectError(root.resolve("jn" + index + ".err").toFile())
                    .start();
            processes[index] = process;
            waitOpen(rpc[index]);
        }

        void ensureAllUp() throws Exception {
            for (int i = 0; i < 3; i++) {
                start(i);
            }
        }

        @Override
        public void close() {
            for (int i = 0; i < 3; i++) {
                if (processes[i] != null) {
                    processes[i].destroy();
                }
            }
        }

        private static void waitOpen(int port) throws Exception {
            long deadline = System.nanoTime() + 20_000_000_000L;
            while (System.nanoTime() < deadline) {
                try (java.net.Socket socket = new java.net.Socket()) {
                    socket.connect(new InetSocketAddress("127.0.0.1", port), 200);
                    return;
                } catch (IOException ignored) {
                    Thread.sleep(100);
                }
            }
            throw new IOException("rust journalnode did not listen on " + port);
        }

        private static void waitClosed(int port) throws Exception {
            long deadline = System.nanoTime() + 10_000_000_000L;
            while (System.nanoTime() < deadline) {
                try (java.net.Socket socket = new java.net.Socket()) {
                    socket.connect(new InetSocketAddress("127.0.0.1", port), 200);
                } catch (IOException ignored) {
                    return;
                }
                Thread.sleep(50);
            }
        }
    }
}
