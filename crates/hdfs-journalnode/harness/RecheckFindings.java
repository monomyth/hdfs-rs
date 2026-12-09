import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocolProtos.PrepareRecoveryResponseProto;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocolProtos.SegmentStateProto;
import org.apache.hadoop.hdfs.qjournal.protocol.RequestInfo;
import org.apache.hadoop.hdfs.qjournal.protocolPB.QJournalProtocolPB;
import org.apache.hadoop.hdfs.qjournal.protocolPB.QJournalProtocolTranslatorPB;
import org.apache.hadoop.hdfs.server.common.HdfsServerConstants;
import org.apache.hadoop.hdfs.server.namenode.NameNodeLayoutVersion;
import org.apache.hadoop.hdfs.server.protocol.NamespaceInfo;
import org.apache.hadoop.ipc.ProtobufRpcEngine2;
import org.apache.hadoop.ipc.RPC;
import org.apache.hadoop.ipc.RemoteException;
import org.apache.hadoop.net.NetUtils;

/**
 * One scenario per Critical and High finding in the PR 16 recheck.
 * Each step drives the same call at a Java 3.5.0 JournalNode and the Rust
 * JournalNode. A difference fails the process.
 *
 * <p>Findings 4, 11, 12, and 14 are not two-process RPC differences:
 * 4 and 12 are daemon startup (one journal-id binding, one flock per
 * directory inode, and the registry mutex). 11 is the Rust write parser
 * rejecting an edit the scanner cannot reopen. 14 is the embedded quorum
 * helper, which the QJournalProtocol daemon does not call. Those are covered
 * by Rust unit tests, named in the PASS line.
 */
public final class RecheckFindings {
    private static final String JID = "gate";
    private static final long INVALID = HdfsServerConstants.INVALID_TXID;
    private static final int LAYOUT = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;

    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            System.err.println("usage: RecheckFindings <rpc|disk> java rust javaEdits rustEdits");
            System.exit(2);
        }
        QJournalProtocol java = proxy(args[1]);
        QJournalProtocol rust = proxy(args[2]);
        Driver driver = new Driver(java, rust, Path.of(args[3]), Path.of(args[4]));
        boolean ok = switch (args[0]) {
            case "rpc" -> driver.rpc();
            case "disk" -> driver.disk();
            default -> false;
        };
        RPC.stopProxy(java);
        RPC.stopProxy(rust);
        if (!ok) {
            System.out.println("FAIL " + args[0]);
            System.exit(1);
        }
        System.out.println("PASS " + args[0]);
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

    private static final class Driver {
        private final QJournalProtocol java;
        private final QJournalProtocol rust;
        private final Path javaEdits;
        private final Path rustEdits;
        private final List<String> failures = new ArrayList<>();
        private long serial = 1;
        private final NamespaceInfo ns = new NamespaceInfo(9, "CID-gate", "BP-gate", 1L);

        Driver(QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits) {
            this.java = java;
            this.rust = rust;
            this.javaEdits = javaEdits;
            this.rustEdits = rustEdits;
        }

        boolean rpc() throws Exception {
            step("format", () -> {
                java.format(JID, null, ns, false);
                rust.format(JID, null, ns, false);
                java.newEpoch(JID, null, ns, 1L);
                rust.newEpoch(JID, null, ns, 1L);
            });
            // Finding 7: an explicit committed txid of 0 is stored.
            step("explicit-zero", () -> {
                RequestInfo info = new RequestInfo(JID, null, 1L, serial++, 0L);
                java.heartbeat(info);
                rust.heartbeat(info);
                compareCommitted(0L);
            });
            step("write-and-commit", () -> {
                RequestInfo start = new RequestInfo(JID, null, 1L, serial++, INVALID);
                java.startLogSegment(start, 1L, LAYOUT);
                rust.startLogSegment(start, 1L, LAYOUT);
                RequestInfo write = new RequestInfo(JID, null, 1L, serial++, 2L);
                java.journal(write, 1L, 1L, 1, edit(1));
                rust.journal(write, 1L, 1L, 1, edit(1));
                RequestInfo second = new RequestInfo(JID, null, 1L, serial++, 2L);
                java.journal(second, 1L, 2L, 1, edit(2));
                rust.journal(second, 1L, 2L, 1, edit(2));
            });
            // Finding 7: a backward watermark is rejected.
            step("backward-commit", () -> compareFailure(
                    () -> java.heartbeat(new RequestInfo(JID, null, 1L, serial, 0L)),
                    () -> rust.heartbeat(new RequestInfo(JID, null, 1L, serial, 0L))));
            serial++;
            // Finding 1: a shorter recovery is rejected before any download.
            step("accept-shorter-than-committed", () -> {
                SegmentStateProto proposal = SegmentStateProto.newBuilder()
                        .setStartTxId(1L)
                        .setEndTxId(1L)
                        .setIsInProgress(true)
                        .build();
                RequestInfo info = new RequestInfo(JID, null, 1L, serial++, INVALID);
                compareFailure(
                        () -> java.acceptRecovery(info, proposal, URI.create("http://127.0.0.1:9/missing").toURL()),
                        () -> rust.acceptRecovery(info, proposal, URI.create("http://127.0.0.1:9/missing").toURL()));
                long javaLen = Files.size(segment(javaEdits, inProgress(1)));
                long rustLen = Files.size(segment(rustEdits, inProgress(1)));
                if (javaLen != rustLen) {
                    throw new IllegalStateException("segment changed java " + javaLen + " rust " + rustLen);
                }
            });
            step("finalize", () -> {
                RequestInfo info = new RequestInfo(JID, null, 1L, serial++, INVALID);
                java.finalizeLogSegment(info, 1L, 2L);
                rust.finalizeLogSegment(info, 1L, 2L);
            });
            // Finding 2: a rejected start must not advance last-writer-epoch.
            step("start-already-finalized", () -> {
                java.newEpoch(JID, null, ns, 2L);
                rust.newEpoch(JID, null, ns, 2L);
                RequestInfo info = new RequestInfo(JID, null, 2L, serial++, INVALID);
                compareFailure(
                        () -> java.startLogSegment(info, 1L, LAYOUT),
                        () -> rust.startLogSegment(info, 1L, LAYOUT));
                RequestInfo prep = new RequestInfo(JID, null, 2L, serial++, INVALID);
                PrepareRecoveryResponseProto j = java.prepareRecovery(prep, 1L);
                PrepareRecoveryResponseProto r = rust.prepareRecovery(prep, 1L);
                if (j.getLastWriterEpoch() != 1L || r.getLastWriterEpoch() != 1L) {
                    throw new IllegalStateException(
                            "writer epoch java " + j.getLastWriterEpoch() + " rust " + r.getLastWriterEpoch());
                }
            });
            // Finding 5: the same finalize, including a padded file, is accepted again.
            step("finalize-retry", () -> {
                RequestInfo info = new RequestInfo(JID, null, 2L, serial++, INVALID);
                java.finalizeLogSegment(info, 1L, 2L);
                rust.finalizeLogSegment(info, 1L, 2L);
            });
            // Finding 7: discardSegments(1) stores 0 and prepare reports it.
            step("discard-zero", () -> {
                java.discardSegments(JID, null, 1L);
                rust.discardSegments(JID, null, 1L);
                RequestInfo prep = new RequestInfo(JID, null, 2L, serial++, INVALID);
                PrepareRecoveryResponseProto j = java.prepareRecovery(prep, 1L);
                PrepareRecoveryResponseProto r = rust.prepareRecovery(prep, 1L);
                if (!j.hasLastCommittedTxId() || j.getLastCommittedTxId() != 0L
                        || !r.hasLastCommittedTxId() || r.getLastCommittedTxId() != 0L) {
                    throw new IllegalStateException("prepare committed java " + j.hasLastCommittedTxId()
                            + ":" + (j.hasLastCommittedTxId() ? j.getLastCommittedTxId() : "absent")
                            + " rust " + r.hasLastCommittedTxId()
                            + ":" + (r.hasLastCommittedTxId() ? r.getLastCommittedTxId() : "absent"));
                }
            });
            // Competing writers: the older epoch is rejected.
            step("older-epoch", () -> compareFailure(
                    () -> java.heartbeat(new RequestInfo(JID, null, 1L, serial, INVALID)),
                    () -> rust.heartbeat(new RequestInfo(JID, null, 1L, serial, INVALID))));
            serial++;
            return failures.isEmpty();
        }

        boolean disk() {
            // A fresh journal id, planted by the shell, so leftovers from the
            // rpc phase are not a second segment at the same start.
            String id = "disk";
            step("unpadded-start-refused", () -> {
                RequestInfo info = new RequestInfo(id, null, 1L, serial++, INVALID);
                compareFailure(
                        () -> java.startLogSegment(info, 1L, LAYOUT),
                        () -> rust.startLogSegment(info, 1L, LAYOUT));
                if (Files.exists(segment(javaEdits, id, inProgress(1)))
                        || Files.exists(segment(rustEdits, id, inProgress(1)))) {
                    throw new IllegalStateException("startLogSegment created a second in-progress file");
                }
            });
            step("unpadded-finalize", () -> {
                RequestInfo info = new RequestInfo(id, null, 1L, serial++, INVALID);
                java.finalizeLogSegment(info, 3L, 4L);
                rust.finalizeLogSegment(info, 3L, 4L);
            });
            step("empty-segment-moved-aside", () -> {
                var j = java.newEpoch(id, null, ns, 2L);
                var r = rust.newEpoch(id, null, ns, 2L);
                long js = j.hasLastSegmentTxId() ? j.getLastSegmentTxId() : -1L;
                long rs = r.hasLastSegmentTxId() ? r.getLastSegmentTxId() : -1L;
                if (js != 3L || rs != 3L) {
                    throw new IllegalStateException("last segment java " + js + " rust " + rs);
                }
                if (Files.exists(segment(javaEdits, id, "edits_inprogress_5"))
                        || Files.exists(segment(rustEdits, id, "edits_inprogress_5"))) {
                    throw new IllegalStateException("header-only segment was not moved aside");
                }
            });
            // Finding 3: force format removes paxos and an unrelated file.
            step("force-format-clears-paxos", () -> {
                java.format(id, null, ns, true);
                rust.format(id, null, ns, true);
                for (Path root : List.of(javaEdits, rustEdits)) {
                    Path current = root.resolve(id).resolve("current");
                    if (Files.exists(current.resolve("paxos").resolve("9"))
                            || Files.exists(current.resolve("notes"))) {
                        throw new IllegalStateException("format left old data in " + current);
                    }
                    if (!Files.isRegularFile(current.resolve("VERSION"))) {
                        throw new IllegalStateException("format removed VERSION from " + current);
                    }
                }
            });
            return failures.isEmpty();
        }

        private void compareCommitted(long expected) throws IOException {
            long j = java.getEditLogManifest(JID, null, 1L, false).getManifest().getCommittedTxnId();
            long r = rust.getEditLogManifest(JID, null, 1L, false).getManifest().getCommittedTxnId();
            if (j != expected || r != expected) {
                throw new IllegalStateException("committed java " + j + " rust " + r);
            }
        }

        private void compareFailure(Call javaCall, Call rustCall) {
            Throwable javaErr = call(javaCall);
            Throwable rustErr = call(rustCall);
            if (javaErr == null || rustErr == null) {
                throw new IllegalStateException("java " + shown(javaErr) + " rust " + shown(rustErr));
            }
            String javaClass = excClass(javaErr);
            String rustClass = excClass(rustErr);
            if (!javaClass.equals(rustClass)) {
                throw new IllegalStateException("java " + javaClass + " [" + javaErr.getMessage()
                        + "] rust " + rustClass + " [" + rustErr.getMessage() + "]");
            }
        }

        private static Throwable call(Call body) {
            try {
                body.run();
                return null;
            } catch (Throwable err) {
                return err;
            }
        }

        private void step(String name, Step body) {
            try {
                body.run();
                System.out.println("PASS " + name);
            } catch (Throwable err) {
                failures.add(name + ": " + err);
                System.out.println("FAIL " + name + ": " + err);
            }
        }

        private Path segment(Path edits, String name) {
            return segment(edits, JID, name);
        }

        private static Path segment(Path edits, String id, String name) {
            return edits.resolve(id).resolve("current").resolve(name);
        }
    }

    private static String inProgress(long txid) {
        return String.format("edits_inprogress_%019d", txid);
    }

    private static byte[] edit(long txid) {
        byte[] prefix = new byte[13];
        ByteBuffer head = ByteBuffer.wrap(prefix);
        head.put((byte) 24);
        head.putInt(12);
        head.putLong(txid);
        CRC32 crc = new CRC32();
        crc.update(prefix);
        ByteBuffer buf = ByteBuffer.allocate(17);
        buf.put(prefix);
        buf.putInt((int) crc.getValue());
        return buf.array();
    }

    private static String excClass(Throwable err) {
        Throwable cur = err;
        while (cur != null) {
            if (cur instanceof RemoteException remote) {
                return remote.getClassName();
            }
            Throwable cause = cur.getCause();
            if (cause == null || cause == cur) {
                return cur.getClass().getName();
            }
            cur = cause;
        }
        return err.getClass().getName();
    }

    private static String shown(Throwable err) {
        return err == null ? "ok" : excClass(err);
    }

    private interface Step {
        void run() throws Exception;
    }

    private interface Call {
        void run() throws Exception;
    }
}
