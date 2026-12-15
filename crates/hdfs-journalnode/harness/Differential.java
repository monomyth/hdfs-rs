import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.zip.CRC32;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol;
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
 * QJournalProtocol calls, then compare on-disk trees.
 *
 * Scenarios are the RPC shapes of TestJournal, TestJournalNode,
 * TestQJMWithFaults, TestQuorumJournalManager, and TestEpochsAreUnique.
 * Those classes construct a Java Journal in-process, so they cannot be
 * pointed at these two daemons. The calls are the same ones those tests make.
 */
public final class Differential {
    private static final long INVALID = HdfsServerConstants.INVALID_TXID;
    private static final int LAYOUT = NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION;
    private static final int RANDOM_ITERS = 300;

    public static void main(String[] args) throws Exception {
        if (args.length != 4 && args.length != 5) {
            System.err.println("usage: Differential <rpc|empty> javaAddr rustAddr javaEdits rustEdits");
            System.exit(2);
        }
        String mode = args[0];
        QJournalProtocol java = proxy(args[1]);
        QJournalProtocol rust = proxy(args[2]);
        Path javaEdits = Path.of(args[3]);
        Path rustEdits = Path.of(args[4]);
        List<String> failures = new ArrayList<>();
        try {
            if ("plant".equals(mode)) {
                NamespaceInfo ns = ns();
                both(failures, "plant",
                        () -> java.format("zero", null, ns, false),
                        () -> rust.format("zero", null, ns, false));
            } else if ("empty".equals(mode)) {
                emptyOpen(java, rust, javaEdits, rustEdits, failures);
            } else {
                scripted(java, rust, javaEdits, rustEdits, failures);
                random(java, rust, javaEdits, rustEdits, failures);
            }
        } finally {
            RPC.stopProxy(java);
            RPC.stopProxy(rust);
        }
        if (!failures.isEmpty()) {
            for (String failure : failures) {
                System.out.println("DIFF " + failure);
            }
            System.out.println("FAIL " + failures.size());
            System.exit(1);
        }
        System.out.println("PASS " + mode);
    }

    private static void scripted(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        String id = "script";
        NamespaceInfo ns = ns();
        both(failures, "format", () -> java.format(id, null, ns, false), () -> rust.format(id, null, ns, false));
        both(failures, "newEpoch", () -> java.newEpoch(id, null, ns, 1L), () -> rust.newEpoch(id, null, ns, 1L));
        RequestInfo start = info(id, 1L, 1L);
        both(failures, "start",
                () -> java.startLogSegment(start, 1L, LAYOUT),
                () -> rust.startLogSegment(start, 1L, LAYOUT));
        byte[] edits = edits(1, 3);
        RequestInfo write = info(id, 1L, 2L);
        both(failures, "journal",
                () -> java.journal(write, 1L, 1L, 3, edits),
                () -> rust.journal(write, 1L, 1L, 3, edits));
        RequestInfo fin = info(id, 1L, 3L);
        both(failures, "finalize",
                () -> java.finalizeLogSegment(fin, 1L, 3L),
                () -> rust.finalizeLogSegment(fin, 1L, 3L));
        both(failures, "epoch-repeat",
                () -> java.newEpoch(id, null, ns, 1L),
                () -> rust.newEpoch(id, null, ns, 1L));
        both(failures, "newEpoch2", () -> java.newEpoch(id, null, ns, 2L), () -> rust.newEpoch(id, null, ns, 2L));
        RequestInfo prep = info(id, 2L, 1L);
        both(failures, "prepare",
                () -> java.prepareRecovery(prep, 1L),
                () -> rust.prepareRecovery(prep, 1L));
        SegmentStateProto state = SegmentStateProto.newBuilder()
                .setStartTxId(1L).setEndTxId(3L).setIsInProgress(false).build();
        RequestInfo accept = info(id, 2L, 2L);
        both(failures, "accept",
                () -> java.acceptRecovery(accept, state, URI.create("http://127.0.0.1:9/unused").toURL()),
                () -> rust.acceptRecovery(accept, state, URI.create("http://127.0.0.1:9/unused").toURL()));
        RequestInfo purge = info(id, 2L, 3L);
        both(failures, "purge",
                () -> java.purgeLogsOlderThan(purge, 1L),
                () -> rust.purgeLogsOlderThan(purge, 1L));
        both(failures, "discard",
                () -> java.discardSegments(id, null, 100L),
                () -> rust.discardSegments(id, null, 100L));
        both(failures, "rollback",
                () -> java.doRollback(id, null),
                () -> rust.doRollback(id, null));
        compare(id, javaEdits, rustEdits, failures, "script");
    }

    private static void random(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        Random rng = new Random(0x3510L);
        NamespaceInfo ns = ns();
        for (int i = 0; i < RANDOM_ITERS; i++) {
            String id = "r" + i;
            long serial = 1;
            both(failures, id + ":format",
                    () -> java.format(id, null, ns, false),
                    () -> rust.format(id, null, ns, false));
            both(failures, id + ":epoch",
                    () -> java.newEpoch(id, null, ns, 1L),
                    () -> rust.newEpoch(id, null, ns, 1L));
            int count = 1 + rng.nextInt(3);
            RequestInfo start = info(id, 1L, serial++);
            both(failures, id + ":start",
                    () -> java.startLogSegment(start, 1L, LAYOUT),
                    () -> rust.startLogSegment(start, 1L, LAYOUT));
            byte[] edits = edits(1, count);
            RequestInfo write = info(id, 1L, serial++);
            int txns = count;
            both(failures, id + ":journal",
                    () -> java.journal(write, 1L, 1L, txns, edits),
                    () -> rust.journal(write, 1L, 1L, txns, edits));
            if (rng.nextBoolean()) {
                RequestInfo fin = info(id, 1L, serial++);
                int end = count;
                both(failures, id + ":finalize",
                        () -> java.finalizeLogSegment(fin, 1L, end),
                        () -> rust.finalizeLogSegment(fin, 1L, end));
            }
            if (rng.nextBoolean()) {
                both(failures, id + ":epoch2",
                        () -> java.newEpoch(id, null, ns, 2L),
                        () -> rust.newEpoch(id, null, ns, 2L));
                RequestInfo prep = info(id, 2L, serial++);
                both(failures, id + ":prepare",
                        () -> java.prepareRecovery(prep, 1L),
                        () -> rust.prepareRecovery(prep, 1L));
            }
            if (rng.nextInt(5) == 0) {
                both(failures, id + ":rollback",
                        () -> java.doRollback(id, null),
                        () -> rust.doRollback(id, null));
            }
            compare(id, javaEdits, rustEdits, failures, id);
            if ((i + 1) % 50 == 0) {
                System.out.println("random " + (i + 1));
            }
        }
    }

    private static void emptyOpen(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        NamespaceInfo ns = ns();
        both(failures, "empty-epoch",
                () -> java.newEpoch("zero", null, ns, 1L),
                () -> rust.newEpoch("zero", null, ns, 1L));
        compare("zero", javaEdits, rustEdits, failures, "empty");
        String javaName = names(javaEdits.resolve("zero").resolve("current")).toString();
        String rustName = names(rustEdits.resolve("zero").resolve("current")).toString();
        if (!javaName.contains(".empty") || !rustName.contains(".empty")) {
            failures.add("empty log was not moved aside java=" + javaName + " rust=" + rustName);
        }
    }

    private static void both(List<String> failures, String name, Call javaCall, Call rustCall) {
        Throwable javaErr = call(javaCall);
        Throwable rustErr = call(rustCall);
        if (javaErr == null && rustErr == null) {
            return;
        }
        if (javaErr != null && rustErr != null) {
            return;
        }
        failures.add(name + " java=" + shown(javaErr) + " rust=" + shown(rustErr));
    }

    private static void compare(String id, Path javaEdits, Path rustEdits, List<String> failures, String label) {
        Path javaCurrent = javaEdits.resolve(id).resolve("current");
        Path rustCurrent = rustEdits.resolve(id).resolve("current");
        try {
            List<String> javaNames = names(javaCurrent);
            List<String> rustNames = names(rustCurrent);
            dropUnsetCommit(javaNames, javaCurrent);
            dropUnsetCommit(rustNames, rustCurrent);
            if (!javaNames.equals(rustNames)) {
                failures.add(label + " names java=" + javaNames + " rust=" + rustNames);
                return;
            }
            for (String name : javaNames) {
                if (skip(name)) {
                    continue;
                }
                byte[] a = readIfPresent(javaCurrent.resolve(name));
                byte[] b = readIfPresent(rustCurrent.resolve(name));
                if (name.equals("committed-txid")) {
                    // BestEffortLongFile.lazyOpen creates a 0-byte file on the
                    // first get. A missing file is the same unset watermark.
                    if (a.length == 0 && b.length == 0) {
                        continue;
                    }
                    if (!sameNumber(a, b)) {
                        failures.add(label + " " + name + " differs");
                    }
                    continue;
                }
                if (name.startsWith("last-")) {
                    if (!sameNumber(a, b)) {
                        failures.add(label + " " + name + " differs");
                    }
                    continue;
                }
                if (name.startsWith("paxos/")) {
                    if (!samePaxos(a, b)) {
                        failures.add(label + " " + name + " decision differs");
                    }
                    continue;
                }
                if (!sameBytes(a, b)) {
                    failures.add(label + " " + name + " bytes differ len " + a.length + " " + b.length);
                }
            }
        } catch (IOException err) {
            failures.add(label + " compare " + err);
        }
    }

    private static boolean skip(String name) {
        return name.equals("in_use.lock") || name.equals("VERSION") || name.endsWith(".tmp");
    }

    private static List<String> names(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        List<String> names = new ArrayList<>();
        try (var stream = Files.list(dir)) {
            for (Path path : stream.toList()) {
                String name = path.getFileName().toString();
                if (name.equals("in_use.lock") || name.equals("VERSION") || Files.isDirectory(path)) {
                    if (name.equals("paxos") && Files.isDirectory(path)) {
                        try (var children = Files.list(path)) {
                            for (Path child : children.toList()) {
                                if (Files.isRegularFile(child)) {
                                    names.add("paxos/" + child.getFileName());
                                }
                            }
                        }
                    }
                    continue;
                }
                names.add(name);
            }
        }
        names.sort(Comparator.naturalOrder());
        return names;
    }

    private static void dropUnsetCommit(List<String> names, Path current) throws IOException {
        if (!names.contains("committed-txid")) {
            return;
        }
        if (readIfPresent(current.resolve("committed-txid")).length == 0) {
            names.remove("committed-txid");
        }
    }

    private static byte[] readIfPresent(Path path) throws IOException {
        if (!Files.isRegularFile(path)) {
            return new byte[0];
        }
        return Files.readAllBytes(path);
    }

    private static boolean samePaxos(byte[] a, byte[] b) {
        return prefix(a).equals(prefix(b));
    }

    private static String prefix(byte[] raw) {
        int end = 0;
        while (end < raw.length && raw[end] != '\n') {
            end++;
        }
        if (end < raw.length) {
            end++;
        }
        return new String(raw, 0, end, java.nio.charset.StandardCharsets.ISO_8859_1);
    }

    private static boolean sameNumber(byte[] a, byte[] b) {
        return text(a).equals(text(b));
    }

    private static String text(byte[] raw) {
        if (raw.length == 8) {
            return Long.toString(ByteBuffer.wrap(raw).getLong());
        }
        String value = new String(raw, java.nio.charset.StandardCharsets.UTF_8).trim();
        int line = value.indexOf('\n');
        return line < 0 ? value : value.substring(0, line).trim();
    }

    private static boolean sameBytes(byte[] a, byte[] b) {
        int endA = trimPadding(a);
        int endB = trimPadding(b);
        if (endA != endB) {
            return false;
        }
        for (int i = 0; i < endA; i++) {
            if (a[i] != b[i]) {
                return false;
            }
        }
        return true;
    }

    private static int trimPadding(byte[] raw) {
        int end = raw.length;
        while (end > 0 && raw[end - 1] == (byte) 0xff) {
            end--;
        }
        return end;
    }

    private static byte[] edits(int from, int count) {
        ByteBuffer out = ByteBuffer.allocate(count * 17);
        for (int txid = from; txid < from + count; txid++) {
            byte[] prefix = new byte[13];
            ByteBuffer head = ByteBuffer.wrap(prefix);
            head.put((byte) 24);
            head.putInt(12);
            head.putLong(txid);
            CRC32 crc = new CRC32();
            crc.update(prefix);
            out.put(prefix);
            out.putInt((int) crc.getValue());
        }
        return out.array();
    }

    private static RequestInfo info(String id, long epoch, long serial) {
        return new RequestInfo(id, null, epoch, serial, INVALID);
    }

    private static NamespaceInfo ns() {
        return new NamespaceInfo(11, "CID-diff", "BP-diff", 1L);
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

    private static Throwable call(Call body) {
        try {
            body.run();
            return null;
        } catch (Throwable err) {
            return err;
        }
    }

    private static String shown(Throwable err) {
        if (err == null) {
            return "ok";
        }
        Throwable cur = err;
        while (cur != null) {
            if (cur instanceof RemoteException remote) {
                return remote.getClassName() + " " + remote.getMessage();
            }
            cur = cur.getCause();
        }
        return err.getClass().getName() + " " + err.getMessage();
    }

    private interface Call {
        void run() throws Exception;
    }
}
