import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.TreeMap;
import java.util.zip.CRC32;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocolProtos.GetEditLogManifestResponseProto;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocolProtos.NewEpochResponseProto;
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
 * Drive one Java 3.5.0 JournalNode and one Rust JournalNode with the same
 * QJournalProtocol calls. Responses, exception class names, and directory
 * trees must match. A difference fails unless it is named in {@link #allow}.
 *
 * <p>Upstream TestQuorumJournalManager, TestQJMWithFaults, TestEpochsAreUnique,
 * TestJournalNodeSync, TestJournal, and TestFileJournalManager construct a
 * Java Journal in-process. The steps below are the RPC-visible parts of those
 * tests: format, epoch, segment start, journal batches, finalize, manifest
 * for several sinceTxId and both inProgressOk values, an abandoned in-progress
 * segment, prepareRecovery, force format, and a restart mid-segment.
 */
public final class CompareJournals {
    private static final String JID = "ns1";
    private static final long INVALID = HdfsServerConstants.INVALID_TXID;
    private static final int LAYOUT = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;

    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            System.err.println(
                    "usage: CompareJournals <drive|resume|missing-commit|stored-zero> javaHost:port rustHost:port javaEdits rustEdits");
            System.exit(2);
        }
        String phase = args[0];
        QJournalProtocol java = proxy(args[1]);
        QJournalProtocol rust = proxy(args[2]);
        Driver driver = new Driver(java, rust, Path.of(args[3]), Path.of(args[4]));
        boolean ok = switch (phase) {
            case "drive" -> driver.drive();
            case "resume" -> driver.resume();
            case "missing-commit" -> driver.missingCommit();
            case "stored-zero" -> driver.storedZero();
            default -> {
                System.err.println("unknown phase " + phase);
                yield false;
            }
        };
        RPC.stopProxy(java);
        RPC.stopProxy(rust);
        if (!ok) {
            System.out.println("FAIL " + phase);
            System.exit(1);
        }
        System.out.println("PASS " + phase);
    }

    private static QJournalProtocol proxy(String address) throws IOException {
        Configuration conf = new Configuration(false);
        conf.set("hadoop.security.authentication", "simple");
        conf.setBoolean("ipc.client.tcpnodelay", true);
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
        private final NamespaceInfo ns = new NamespaceInfo(7, "CID-compare", "BP-compare", 1L);

        Driver(QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits) {
            this.java = java;
            this.rust = rust;
            this.javaEdits = javaEdits;
            this.rustEdits = rustEdits;
        }

        boolean drive() {
            System.out.println("layout " + LAYOUT);
            step("isFormatted-missing", () -> compareBool(java.isFormatted(JID, null), rust.isFormatted(JID, null)));
            step("getJournalState-unformatted", () -> compareFailure(
                    () -> java.getJournalState(JID, null), () -> rust.getJournalState(JID, null)));
            step("format", () -> {
                java.format(JID, null, ns, false);
                rust.format(JID, null, ns, false);
            });
            step("getJournalState", () -> compareEpoch());
            step("newEpoch", () -> {
                NewEpochResponseProto j = java.newEpoch(JID, null, ns, 1L);
                NewEpochResponseProto r = rust.newEpoch(JID, null, ns, 1L);
                compareText(String.valueOf(j.getLastSegmentTxId()), String.valueOf(r.getLastSegmentTxId()));
            });
            step("newEpoch-stale", () -> compareFailure(
                    () -> java.newEpoch(JID, null, ns, 1L), () -> rust.newEpoch(JID, null, ns, 1L)));
            step("startLogSegment", () -> {
                RequestInfo info = info(1);
                java.startLogSegment(info, 1L, LAYOUT);
                rust.startLogSegment(info, 1L, LAYOUT);
            });
            byte[] first = edit(1);
            byte[] second = edit(2);
            step("journal", () -> {
                RequestInfo info = info(1);
                java.journal(info, 1L, 1L, 1, first);
                rust.journal(info, 1L, 1L, 1, first);
                RequestInfo next = info(1);
                java.journal(next, 1L, 2L, 1, second);
                rust.journal(next, 1L, 2L, 1, second);
            });
            step("finalizeLogSegment", () -> {
                RequestInfo info = info(1);
                java.finalizeLogSegment(info, 1L, 2L);
                rust.finalizeLogSegment(info, 1L, 2L);
            });
            step("manifest-finalized", () -> {
                compareManifest(1L, false);
                compareManifest(1L, true);
                compareManifest(3L, false);
                compareManifest(3L, true);
            });
            step("start-abandoned", () -> {
                RequestInfo info = info(1);
                java.startLogSegment(info, 3L, LAYOUT);
                rust.startLogSegment(info, 3L, LAYOUT);
                RequestInfo write = info(1);
                java.journal(write, 3L, 3L, 1, edit(3));
                rust.journal(write, 3L, 3L, 1, edit(3));
                // A later start aborts the open stream and leaves the file name.
                RequestInfo later = info(1);
                java.startLogSegment(later, 5L, LAYOUT);
                rust.startLogSegment(later, 5L, LAYOUT);
                RequestInfo mid = info(1);
                java.journal(mid, 5L, 5L, 1, edit(5));
                rust.journal(mid, 5L, 5L, 1, edit(5));
            });
            step("manifest-gaps", () -> {
                compareManifest(1L, false);
                compareManifest(1L, true);
                compareManifest(3L, false);
                compareManifest(3L, true);
                compareManifest(5L, false);
                compareManifest(5L, true);
                compareManifest(6L, true);
            });
            step("prepareRecovery", () -> {
                RequestInfo info = info(1);
                PrepareRecoveryResponseProto j = java.prepareRecovery(info, 3L);
                PrepareRecoveryResponseProto r = rust.prepareRecovery(info, 3L);
                compareText(state(j), state(r));
            });
            return finish("drive");
        }

        boolean resume() {
            step("isFormatted-after-restart", () -> compareBool(java.isFormatted(JID, null), rust.isFormatted(JID, null)));
            step("epoch-after-restart", () -> compareEpoch());
            step("manifest-after-restart", () -> {
                compareManifest(1L, false);
                compareManifest(1L, true);
                compareManifest(5L, true);
            });
            step("finalize-after-restart", () -> {
                RequestInfo info = info(1);
                java.finalizeLogSegment(info, 5L, 5L);
                rust.finalizeLogSegment(info, 5L, 5L);
            });
            step("force-format", () -> {
                java.format(JID, null, ns, true);
                rust.format(JID, null, ns, true);
            });
            step("manifest-after-force-format", () -> compareManifest(1L, true));
            return finish("resume");
        }

        boolean missingCommit() {
            step("manifest-missing-commit", () -> compareManifest(1L, false));
            return finish("missing-commit");
        }

        boolean storedZero() {
            step("manifest-stored-zero", () -> {
                compareManifest(1L, false);
                compareManifest(1L, true);
                compareManifest(4L, false);
                compareManifest(8L, true);
            });
            return finish("stored-zero");
        }

        private void compareEpoch() throws IOException {
            compareText(
                    String.valueOf(java.getJournalState(JID, null).getLastPromisedEpoch()),
                    String.valueOf(rust.getJournalState(JID, null).getLastPromisedEpoch()));
        }

        private void compareManifest(long since, boolean inProgress) throws IOException {
            GetEditLogManifestResponseProto javaManifest = null;
            GetEditLogManifestResponseProto rustManifest = null;
            Throwable javaErr = null;
            Throwable rustErr = null;
            try {
                javaManifest = java.getEditLogManifest(JID, null, since, inProgress);
            } catch (Throwable err) {
                javaErr = err;
            }
            try {
                rustManifest = rust.getEditLogManifest(JID, null, since, inProgress);
            } catch (Throwable err) {
                rustErr = err;
            }
            if (javaErr != null || rustErr != null) {
                if (javaErr == null || rustErr == null || !excClass(javaErr).equals(excClass(rustErr))) {
                    throw new IllegalStateException(
                            "since " + since + " inProgress " + inProgress + " java " + shown(javaErr)
                                    + " rust " + shown(rustErr));
                }
                return;
            }
            // httpPort and fromURL are the process bind address. The manifest
            // itself (logs and committedTxnId) is the journal state.
            compareText(String.valueOf(javaManifest.getManifest().getCommittedTxnId()),
                    String.valueOf(rustManifest.getManifest().getCommittedTxnId()));
            compareText(javaManifest.getManifest().getLogsList().toString(),
                    rustManifest.getManifest().getLogsList().toString());
        }

        private static String state(PrepareRecoveryResponseProto response) {
            if (!response.hasSegmentState()) {
                return "none";
            }
            SegmentStateProto segment = response.getSegmentState();
            return segment.getStartTxId() + "-" + segment.getEndTxId() + ":" + segment.getIsInProgress();
        }

        private RequestInfo info(long epoch) {
            return new RequestInfo(JID, null, epoch, serial++, INVALID);
        }

        private void step(String name, Step body) {
            try {
                body.run();
                compareTrees(name);
                System.out.println("PASS " + name);
            } catch (Throwable err) {
                failures.add("FAIL " + name + ": " + chain(err));
                System.out.println("FAIL " + name + ": " + chain(err));
            }
        }

        private boolean finish(String phase) {
            if (failures.isEmpty()) {
                return true;
            }
            System.out.println("FAIL " + phase + " " + failures.size());
            for (String failure : failures) {
                System.out.println(failure);
            }
            return false;
        }

        private void compareFailure(Call javaCall, Call rustCall) {
            Throwable javaErr = null;
            Throwable rustErr = null;
            try {
                javaCall.run();
            } catch (Throwable err) {
                javaErr = err;
            }
            try {
                rustCall.run();
            } catch (Throwable err) {
                rustErr = err;
            }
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

        private void compareText(String javaText, String rustText) {
            if (!javaText.equals(rustText)) {
                throw new IllegalStateException("java [" + javaText + "] rust [" + rustText + "]");
            }
        }

        private void compareBool(boolean javaValue, boolean rustValue) {
            if (javaValue != rustValue) {
                throw new IllegalStateException("java " + javaValue + " rust " + rustValue);
            }
        }

        private void compareTrees(String step) throws IOException {
            TreeMap<String, byte[]> javaFiles = snapshot(javaEdits.resolve(JID));
            TreeMap<String, byte[]> rustFiles = snapshot(rustEdits.resolve(JID));
            for (String name : javaFiles.keySet()) {
                if (allow(name)) {
                    continue;
                }
                byte[] rustBytes = rustFiles.get(name);
                if (rustBytes == null) {
                    if (allowMissing(name, javaFiles.get(name), null)) {
                        continue;
                    }
                    throw new IllegalStateException(step + " rust missing " + name);
                }
                if (name.endsWith("VERSION")) {
                    compareProperties(javaFiles.get(name), rustBytes);
                    continue;
                }
                if (!Arrays.equals(javaFiles.get(name), rustBytes)) {
                    throw new IllegalStateException(step + " content differs " + name
                            + " java " + javaFiles.get(name).length + " rust " + rustBytes.length);
                }
            }
            for (String name : rustFiles.keySet()) {
                if (allow(name) || javaFiles.containsKey(name)) {
                    continue;
                }
                if (allowMissing(name, null, rustFiles.get(name))) {
                    continue;
                }
                throw new IllegalStateException(step + " rust extra " + name);
            }
        }

        /**
         * Named differences that are not journal contents.
         * in_use.lock records pid@host of whichever process holds the journal.
         */
        private static boolean allow(String name) {
            return name.endsWith("in_use.lock");
        }

        /**
         * committed-txid: Java BestEffortLongFile.lazyOpen creates an empty
         * file the first time a missing tracker is read, and still returns
         * INVALID_TXID (-12345). Rust leaves the file absent until a value is
         * stored. The manifest committedTxnId is compared separately. A stored
         * 8-byte value, including 0, is compared as bytes when both sides have it.
         */
        private static boolean allowMissing(String name, byte[] javaBytes, byte[] rustBytes) {
            if (!name.endsWith("committed-txid")) {
                return false;
            }
            byte[] present = javaBytes == null ? rustBytes : javaBytes;
            return present == null || present.length == 0;
        }

        private static void compareProperties(byte[] javaBytes, byte[] rustBytes) throws IOException {
            Properties javaProps = loadProps(javaBytes);
            Properties rustProps = loadProps(rustBytes);
            for (String key : List.of(
                    "storageType", "namespaceID", "clusterID", "cTime", "layoutVersion", "blockpoolID")) {
                String javaValue = javaProps.getProperty(key);
                String rustValue = rustProps.getProperty(key);
                if (javaValue == null && rustValue == null) {
                    continue;
                }
                if (javaValue == null || !javaValue.equals(rustValue)) {
                    throw new IllegalStateException(
                            "VERSION " + key + " java " + javaValue + " rust " + rustValue);
                }
            }
        }

        private static Properties loadProps(byte[] bytes) throws IOException {
            Properties props = new Properties();
            props.load(new java.io.ByteArrayInputStream(bytes));
            return props;
        }

        private static TreeMap<String, byte[]> snapshot(Path root) throws IOException {
            TreeMap<String, byte[]> out = new TreeMap<>();
            if (!Files.exists(root)) {
                return out;
            }
            Files.walkFileTree(root, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    out.put(root.relativize(file).toString(), Files.readAllBytes(file));
                    return FileVisitResult.CONTINUE;
                }
            });
            return out;
        }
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

    private static String chain(Throwable err) {
        StringBuilder out = new StringBuilder();
        Throwable cur = err;
        while (cur != null) {
            if (out.length() > 0) {
                out.append(" <- ");
            }
            out.append(cur.getClass().getName());
            if (cur.getMessage() != null) {
                out.append(": ").append(cur.getMessage());
            }
            Throwable cause = cur.getCause();
            cur = cause == cur ? null : cause;
        }
        return out.toString();
    }

    private static String shown(Throwable err) {
        return err == null ? "ok" : excClass(err) + " " + err.getMessage();
    }

    private interface Step {
        void run() throws Exception;
    }

    private interface Call {
        void run() throws Exception;
    }
}
