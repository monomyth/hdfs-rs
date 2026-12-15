import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
        if (args.length < 4) {
            System.err.println("usage: Differential <mode> javaAddr rustAddr javaEdits rustEdits");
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
            } else if ("gaps".equals(mode)) {
                staleReFinalize(java, rust, javaEdits, rustEdits, failures);
                damagedFf(java, rust, javaEdits, rustEdits, failures);
            } else if ("gaps-setup".equals(mode)) {
                NamespaceInfo ns = ns();
                for (String id : new String[] {"pad", "short"}) {
                    String name = id;
                    both(failures, name,
                            () -> java.format(name, null, ns, false),
                            () -> rust.format(name, null, ns, false));
                    both(failures, name + "-epoch",
                            () -> java.newEpoch(name, null, ns, 1L),
                            () -> rust.newEpoch(name, null, ns, 1L));
                }
            } else if ("probe".equals(mode)) {
                probe(java, rust, args.length > 5 ? args[5] : "crash", failures);
            } else if ("resume".equals(mode)) {
                bothRet(failures, "resume-state",
                        () -> java.getJournalState("script", null),
                        () -> rust.getJournalState("script", null));
                bothRet(failures, "resume-manifest",
                        () -> java.getEditLogManifest("script", null, 1L, true),
                        () -> rust.getEditLogManifest("script", null, 1L, true));
            } else if ("solo".equals(mode)) {
                solo(java, failures);
            } else if ("gaps-java".equals(mode)) {
                javaEmbed(java, javaEdits, failures);
            } else {
                scripted(java, rust, javaEdits, rustEdits, failures);
                random(java, rust, javaEdits, rustEdits, failures);
                wide(java, rust, javaEdits, rustEdits, failures);
                corruptTails(java, rust, javaEdits, rustEdits, failures);
                bigDownload(java, rust, javaEdits, rustEdits, failures);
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

    private static void probe(QJournalProtocol java, QJournalProtocol rust, String id, List<String> failures) {
        Throwable javaErr = null;
        Throwable rustErr = null;
        Object javaVal = null;
        Object rustVal = null;
        try {
            javaVal = java.getJournalState(id, null);
        } catch (Throwable err) {
            javaErr = err;
        }
        try {
            rustVal = rust.getJournalState(id, null);
        } catch (Throwable err) {
            rustErr = err;
        }
        if (!errClass(javaErr).equals(errClass(rustErr))) {
            failures.add("probe-state java=" + shown(javaErr) + " rust=" + shown(rustErr));
            return;
        }
        if (javaErr != null) {
            // The journal did not open. Later calls in the same Java process
            // then fail on the lock that open left behind.
            System.out.println("probe-state " + errClass(javaErr));
            return;
        }
        String left = canon(javaVal);
        String right = canon(rustVal);
        if (!left.equals(right)) {
            failures.add("probe-state response java=" + clip(left) + " rust=" + clip(right));
        } else {
            System.out.println("probe-state ok");
        }
        bothRet(failures, "probe-manifest",
                () -> java.getEditLogManifest(id, null, 1L, true),
                () -> rust.getEditLogManifest(id, null, 1L, true));
        RequestInfo prep = info(id, 1L, 1L);
        bothRet(failures, "probe-prepare",
                () -> java.prepareRecovery(prep, 1L),
                () -> rust.prepareRecovery(prep, 1L));
    }

    private static void solo(QJournalProtocol node, List<String> failures) throws Exception {
        String id = "crash";
        NamespaceInfo ns = ns();
        try {
            node.format(id, null, ns, false);
            node.newEpoch(id, null, ns, 1L);
            RequestInfo start = info(id, 1L, 1L);
            node.startLogSegment(start, 1L, LAYOUT);
            byte[] body = edits(1, 2);
            RequestInfo write = info(id, 1L, 2L);
            node.journal(write, 1L, 1L, 2, body);
            RequestInfo fin = info(id, 1L, 3L);
            node.finalizeLogSegment(fin, 1L, 2L);
            RequestInfo purge = info(id, 1L, 4L);
            node.purgeLogsOlderThan(purge, 1L);
            node.discardSegments(id, null, 100L);
            System.out.println("PASS solo");
        } catch (Throwable err) {
            failures.add("solo " + shown(err));
            throw err;
        }
    }

    private static void scripted(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        String id = "script";
        NamespaceInfo ns = ns();
        both(failures, "format", () -> java.format(id, null, ns, false), () -> rust.format(id, null, ns, false));
        bothRet(failures, "newEpoch", () -> java.newEpoch(id, null, ns, 1L), () -> rust.newEpoch(id, null, ns, 1L));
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
        bothRet(failures, "newEpoch2", () -> java.newEpoch(id, null, ns, 2L), () -> rust.newEpoch(id, null, ns, 2L));
        RequestInfo prep = info(id, 2L, 1L);
        bothRet(failures, "prepare",
                () -> java.prepareRecovery(prep, 1L),
                () -> rust.prepareRecovery(prep, 1L));
        bothRet(failures, "state",
                () -> java.getJournalState(id, null),
                () -> rust.getJournalState(id, null));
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
        long seed = 0x3510L;
        logSeed("random", seed);
        Random rng = new Random(seed);
        NamespaceInfo ns = ns();
        for (int i = 0; i < RANDOM_ITERS; i++) {
            String id = "r" + i;
            long serial = 1;
            both(failures, id + ":format",
                    () -> java.format(id, null, ns, false),
                    () -> rust.format(id, null, ns, false));
            bothRet(failures, id + ":epoch",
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
                bothRet(failures, id + ":epoch2",
                        () -> java.newEpoch(id, null, ns, 2L),
                        () -> rust.newEpoch(id, null, ns, 2L));
                RequestInfo prep = info(id, 2L, serial++);
                bothRet(failures, id + ":prepare",
                        () -> java.prepareRecovery(prep, 1L),
                        () -> rust.prepareRecovery(prep, 1L));
            }
            bothRet(failures, id + ":state",
                    () -> java.getJournalState(id, null),
                    () -> rust.getJournalState(id, null));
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

    private static void staleReFinalize(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        String id = "stale";
        NamespaceInfo ns = ns();
        both(failures, "stale-format", () -> java.format(id, null, ns, false), () -> rust.format(id, null, ns, false));
        bothRet(failures, "stale-epoch", () -> java.newEpoch(id, null, ns, 1L), () -> rust.newEpoch(id, null, ns, 1L));
        RequestInfo start = info(id, 1L, 1L);
        both(failures, "stale-start1",
                () -> java.startLogSegment(start, 1L, LAYOUT),
                () -> rust.startLogSegment(start, 1L, LAYOUT));
        RequestInfo write1 = info(id, 1L, 2L);
        byte[] one = edits(1, 1);
        both(failures, "stale-j1",
                () -> java.journal(write1, 1L, 1L, 1, one),
                () -> rust.journal(write1, 1L, 1L, 1, one));
        RequestInfo fin1 = info(id, 1L, 3L);
        both(failures, "stale-fin1",
                () -> java.finalizeLogSegment(fin1, 1L, 1L),
                () -> rust.finalizeLogSegment(fin1, 1L, 1L));
        RequestInfo start2 = info(id, 1L, 4L);
        both(failures, "stale-start2",
                () -> java.startLogSegment(start2, 2L, LAYOUT),
                () -> rust.startLogSegment(start2, 2L, LAYOUT));
        RequestInfo write2 = info(id, 1L, 5L);
        byte[] two = edits(2, 1);
        both(failures, "stale-j2",
                () -> java.journal(write2, 2L, 2L, 1, two),
                () -> rust.journal(write2, 2L, 2L, 1, two));
        // Journal.finalizeLogSegment closes the stream only when startTxId is
        // the segment it is writing. Re-finalizing segment 1 must leave segment 2 open.
        RequestInfo again = info(id, 1L, 6L);
        both(failures, "stale-refin",
                () -> java.finalizeLogSegment(again, 1L, 1L),
                () -> rust.finalizeLogSegment(again, 1L, 1L));
        RequestInfo purge = info(id, 1L, 7L);
        both(failures, "stale-purge",
                () -> java.purgeLogsOlderThan(purge, 2L),
                () -> rust.purgeLogsOlderThan(purge, 2L));
        String live = String.format("edits_inprogress_%019d", 2L);
        boolean javaLive = Files.exists(javaEdits.resolve(id).resolve("current").resolve(live));
        boolean rustLive = Files.exists(rustEdits.resolve(id).resolve("current").resolve(live));
        if (javaLive != rustLive) {
            failures.add("re-finalize purge live segment java=" + javaLive + " rust=" + rustLive);
        }
    }

    private static void damagedFf(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        String id = "ff";
        NamespaceInfo ns = ns();
        both(failures, "ff-format", () -> java.format(id, null, ns, false), () -> rust.format(id, null, ns, false));
        bothRet(failures, "ff-epoch", () -> java.newEpoch(id, null, ns, 1L), () -> rust.newEpoch(id, null, ns, 1L));
        byte[] body = damaged();
        Files.write(javaEdits.resolve(id).resolve("current").resolve(String.format("edits_inprogress_%019d", 1L)), body);
        Files.write(rustEdits.resolve(id).resolve("current").resolve(String.format("edits_inprogress_%019d", 1L)), body);
        RequestInfo prep = info(id, 1L, 1L);
        long javaEnd = endOf(java, prep);
        long rustEnd = endOf(rust, prep);
        if (javaEnd != rustEnd) {
            failures.add("damaged 0xff prepare end java=" + javaEnd + " rust=" + rustEnd);
        }
    }

    private static long endOf(QJournalProtocol node, RequestInfo info) {
        try {
            var response = node.prepareRecovery(info, 1L);
            if (!response.hasSegmentState()) {
                return -1L;
            }
            return response.getSegmentState().getEndTxId();
        } catch (Throwable err) {
            return -2L;
        }
    }

    private static void javaEmbed(QJournalProtocol java, Path javaEdits, List<String> failures) {
        try {
            RequestInfo pad = info("pad", 1L, 1L);
            java.startLogSegment(pad, 1L, LAYOUT);
            boolean paxos = Files.exists(javaEdits.resolve("pad").resolve("current").resolve("paxos").resolve("1"));
            System.out.println("java padded paxos=" + (paxos ? "present" : "absent"));
        } catch (Throwable err) {
            System.out.println("java padded error " + shown(err));
            failures.add("java padded " + shown(err));
        }
        try {
            RequestInfo start = info("short", 1L, 1L);
            java.startLogSegment(start, 1L, LAYOUT);
            System.out.println("java short accepted");
            failures.add("java short accepted a segment that already had a later transaction");
        } catch (Throwable err) {
            System.out.println("java short refused");
        }
    }

    private static byte[] damaged() {
        byte[] header = ByteBuffer.allocate(8).putInt(LAYOUT).putInt(0).array();
        byte[] first = edits(1, 1);
        byte[] second = edits(2, 1);
        byte[] out = new byte[header.length + first.length + 1 + second.length];
        System.arraycopy(header, 0, out, 0, header.length);
        System.arraycopy(first, 0, out, header.length, first.length);
        out[header.length + first.length] = (byte) 0xff;
        System.arraycopy(second, 0, out, header.length + first.length + 1, second.length);
        return out;
    }

    private static void both(List<String> failures, String name, Call javaCall, Call rustCall) {
        Throwable javaErr = call(javaCall);
        Throwable rustErr = call(rustCall);
        if (!errClass(javaErr).equals(errClass(rustErr))) {
            String diff = name + " java=" + shown(javaErr) + " rust=" + shown(rustErr);
            failures.add(diff);
            System.out.println("DIFF " + diff);
        } else {
            System.out.println(name + " " + (javaErr == null ? "ok" : errClass(javaErr)));
        }
    }

    private static void bothRet(
            List<String> failures, String name, Ret javaCall, Ret rustCall) {
        Object javaVal = null;
        Object rustVal = null;
        Throwable javaErr = null;
        Throwable rustErr = null;
        try {
            javaVal = javaCall.run();
        } catch (Throwable err) {
            javaErr = err;
        }
        try {
            rustVal = rustCall.run();
        } catch (Throwable err) {
            rustErr = err;
        }
        if (!errClass(javaErr).equals(errClass(rustErr))) {
            String diff = name + " java=" + shown(javaErr) + " rust=" + shown(rustErr);
            failures.add(diff);
            System.out.println("DIFF " + diff);
            return;
        }
        if (javaErr != null) {
            System.out.println(name + " " + errClass(javaErr));
            return;
        }
        String left = canon(javaVal);
        String right = canon(rustVal);
        if (!left.equals(right)) {
            String diff = name + " response java=" + clip(left) + " rust=" + clip(right);
            failures.add(diff);
            System.out.println("DIFF " + diff);
            return;
        }
        System.out.println(name + " ok");
    }

    private static String errClass(Throwable err) {
        if (err == null) {
            return "";
        }
        Throwable cur = err;
        while (!(cur instanceof RemoteException) && cur.getCause() != null && cur.getCause() != cur) {
            cur = cur.getCause();
        }
        if (cur instanceof RemoteException remote) {
            return remote.getClassName();
        }
        return cur.getClass().getName();
    }

    private static String canon(Object value) {
        if (value == null) {
            return "";
        }
        // httpPort and fromURL are the answering node's own address.
        StringBuilder kept = new StringBuilder();
        for (String line : String.valueOf(value).split("\n", -1)) {
            String trimmed = line.trim();
            if (trimmed.startsWith("httpPort:") || trimmed.startsWith("fromURL:")) {
                continue;
            }
            kept.append(line).append('\n');
        }
        return kept.toString();
    }

    private static String clip(String value) {
        return value.length() > 240 ? value.substring(0, 240) : value;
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

    private static void wide(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        long seed = 0xC0DE3510L;
        logSeed("wide", seed);
        Random rng = new Random(seed);
        String id = "wide";
        NamespaceInfo ns = ns();
        both(failures, "wide-format",
                () -> java.format(id, null, ns, false),
                () -> rust.format(id, null, ns, false));
        bothRet(failures, "wide-epoch",
                () -> java.newEpoch(id, null, ns, 1L),
                () -> rust.newEpoch(id, null, ns, 1L));
        long next = 1;
        long serial = 1;
        long firstEnd = 0;
        for (int seg = 0; seg < 4; seg++) {
            long startTx = next;
            int count = 1 + rng.nextInt(4);
            RequestInfo start = info(id, 1L, serial++);
            both(failures, "wide-start-" + seg,
                    () -> java.startLogSegment(start, startTx, LAYOUT),
                    () -> rust.startLogSegment(start, startTx, LAYOUT));
            byte[] body = edits((int) startTx, count);
            RequestInfo write = info(id, 1L, serial++);
            int txns = count;
            both(failures, "wide-journal-" + seg,
                    () -> java.journal(write, startTx, startTx, txns, body),
                    () -> rust.journal(write, startTx, startTx, txns, body));
            long end = startTx + count - 1;
            RequestInfo fin = info(id, 1L, serial++);
            both(failures, "wide-fin-" + seg,
                    () -> java.finalizeLogSegment(fin, startTx, end),
                    () -> rust.finalizeLogSegment(fin, startTx, end));
            if (seg == 0) {
                firstEnd = end;
            }
            if (seg > 0 && rng.nextBoolean()) {
                long againEnd = firstEnd;
                RequestInfo again = info(id, 1L, serial++);
                both(failures, "wide-refin-" + seg,
                        () -> java.finalizeLogSegment(again, 1L, againEnd),
                        () -> rust.finalizeLogSegment(again, 1L, againEnd));
            }
            if (rng.nextBoolean()) {
                RequestInfo purge = info(id, 1L, serial++);
                long min = startTx;
                both(failures, "wide-purge-" + seg,
                        () -> java.purgeLogsOlderThan(purge, min),
                        () -> rust.purgeLogsOlderThan(purge, min));
            }
            next = end + 1;
        }
        RequestInfo drop = info(id, 1L, serial++);
        long dropFrom = next + 10;
        both(failures, "wide-discard",
                () -> java.discardSegments(id, null, dropFrom),
                () -> rust.discardSegments(id, null, dropFrom));
        bothRet(failures, "wide-manifest",
                () -> java.getEditLogManifest(id, null, 1L, false),
                () -> rust.getEditLogManifest(id, null, 1L, false));
        compare(id, javaEdits, rustEdits, failures, "wide");
        download(java, rust, javaEdits, rustEdits, failures);
    }

    private static void download(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        String id = "download";
        NamespaceInfo ns = ns();
        both(failures, "dl-format",
                () -> java.format(id, null, ns, false),
                () -> rust.format(id, null, ns, false));
        both(failures, "dl-epoch",
                () -> java.newEpoch(id, null, ns, 1L),
                () -> rust.newEpoch(id, null, ns, 1L));
        RequestInfo start = info(id, 1L, 1L);
        both(failures, "dl-start",
                () -> java.startLogSegment(start, 1L, LAYOUT),
                () -> rust.startLogSegment(start, 1L, LAYOUT));
        int count = 80;
        byte[] body = edits(1, count);
        RequestInfo write = info(id, 1L, 2L);
        both(failures, "dl-journal",
                () -> java.journal(write, 1L, 1L, count, body),
                () -> rust.journal(write, 1L, 1L, count, body));
        RequestInfo fin = info(id, 1L, 3L);
        both(failures, "dl-fin",
                () -> java.finalizeLogSegment(fin, 1L, count),
                () -> rust.finalizeLogSegment(fin, 1L, count));
        int javaHttp = Integer.getInteger("diff.java.http", 11031);
        int rustHttp = Integer.getInteger("diff.rust.http", 12031);
        String javaUrl = "http://127.0.0.1:" + javaHttp + "/getJournal?jid=" + id + "&segmentTxId=1";
        String rustUrl = "http://127.0.0.1:" + rustHttp + "/getJournal?jid=" + id + "&segmentTxId=1";
        bothRet(failures, "dl-epoch2",
                () -> java.newEpoch(id, null, ns, 2L),
                () -> rust.newEpoch(id, null, ns, 2L));
        SegmentStateProto state = SegmentStateProto.newBuilder()
                .setStartTxId(1L).setEndTxId(count).setIsInProgress(false).build();
        // Each node downloads the segment the other is serving.
        RequestInfo acceptJ = info(id, 2L, 2L);
        RequestInfo acceptR = info(id, 2L, 3L);
        both(failures, "dl-cross",
                () -> java.acceptRecovery(acceptJ, state, URI.create(rustUrl).toURL()),
                () -> rust.acceptRecovery(acceptR, state, URI.create(javaUrl).toURL()));
        compare(id, javaEdits, rustEdits, failures, "download");
    }

    private static void corruptTails(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        NamespaceInfo ns = ns();
        String[] shapes = {"ffgap", "badcrc", "shortframe", "zerogap"};
        for (String id : shapes) {
            both(failures, id + "-format",
                    () -> java.format(id, null, ns, false),
                    () -> rust.format(id, null, ns, false));
            bothRet(failures, id + "-epoch",
                    () -> java.newEpoch(id, null, ns, 1L),
                    () -> rust.newEpoch(id, null, ns, 1L));
            byte[] body = corruptBody(id);
            String name = String.format("edits_inprogress_%019d", 1L);
            Files.write(javaEdits.resolve(id).resolve("current").resolve(name), body);
            Files.write(rustEdits.resolve(id).resolve("current").resolve(name), body);
            RequestInfo prep = info(id, 1L, 1L);
            bothRet(failures, id + "-prepare",
                    () -> java.prepareRecovery(prep, 1L),
                    () -> rust.prepareRecovery(prep, 1L));
        }
    }

    private static byte[] corruptBody(String shape) {
        byte[] header = ByteBuffer.allocate(8).putInt(LAYOUT).putInt(0).array();
        byte[] first = edits(1, 1);
        byte[] second = edits(2, 1);
        byte[] gap;
        if ("badcrc".equals(shape)) {
            byte[] bad = edits(1, 1);
            bad[bad.length - 1] ^= 0x01;
            gap = bad;
            first = new byte[0];
        } else if ("shortframe".equals(shape)) {
            gap = new byte[] {24, 0, 0, 0};
        } else if ("zerogap".equals(shape)) {
            gap = new byte[] {0};
        } else {
            gap = new byte[] {(byte) 0xff};
        }
        byte[] out = new byte[header.length + first.length + gap.length + second.length];
        int at = 0;
        System.arraycopy(header, 0, out, at, header.length);
        at += header.length;
        System.arraycopy(first, 0, out, at, first.length);
        at += first.length;
        System.arraycopy(gap, 0, out, at, gap.length);
        at += gap.length;
        System.arraycopy(second, 0, out, at, second.length);
        return out;
    }

    private static void bigDownload(
            QJournalProtocol java, QJournalProtocol rust, Path javaEdits, Path rustEdits, List<String> failures)
            throws Exception {
        String id = "big";
        NamespaceInfo ns = ns();
        both(failures, "big-format",
                () -> java.format(id, null, ns, false),
                () -> rust.format(id, null, ns, false));
        bothRet(failures, "big-epoch",
                () -> java.newEpoch(id, null, ns, 1L),
                () -> rust.newEpoch(id, null, ns, 1L));
        String name = String.format("edits_inprogress_%019d", 1L);
        Path source = javaEdits.resolve(id).resolve("current").resolve(name);
        long size = 100L * 1024L * 1024L + 64;
        try (var channel = FileChannel.open(source,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            ByteBuffer header = ByteBuffer.allocate(8 + 17);
            header.putInt(LAYOUT);
            header.putInt(0);
            header.put(edits(1, 1));
            header.flip();
            channel.write(header);
            ByteBuffer pad = ByteBuffer.allocate(1024 * 1024);
            while (pad.hasRemaining()) {
                pad.put((byte) 0xff);
            }
            while (channel.size() < size) {
                pad.flip();
                channel.write(pad);
            }
        }
        int javaHttp = Integer.getInteger("diff.java.http", 11031);
        String url = "http://127.0.0.1:" + javaHttp + "/getJournal?jid=" + id + "&segmentTxId=1";
        SegmentStateProto state = SegmentStateProto.newBuilder()
                .setStartTxId(1L).setEndTxId(1L).setIsInProgress(true).build();
        RequestInfo accept = info(id, 1L, 1L);
        try {
            rust.acceptRecovery(accept, state, URI.create(url).toURL());
        } catch (Throwable err) {
            failures.add("big download " + shown(err));
            return;
        }
        Path current = rustEdits.resolve(id).resolve("current");
        Path staged = current.resolve(name + ".epoch=1");
        Path live = current.resolve(name);
        if (Files.exists(staged)) {
            failures.add("staged epoch file still present " + staged);
            System.out.println("staged epoch file still present " + staged.getFileName());
        } else {
            System.out.println("staged epoch file absent " + staged.getFileName());
        }
        long got = Files.exists(live) ? Files.size(live) : -1L;
        if (got < 100L * 1024L * 1024L) {
            failures.add("downloaded segment is " + got + " bytes");
        }
        System.out.println("big download bytes " + got);
    }

    private static void logSeed(String name, long seed) {
        String line = name + " seed 0x" + Long.toHexString(seed);
        System.out.println(line);
        String path = System.getenv("DIFF_SEED_LOG");
        if (path == null || path.isEmpty()) {
            return;
        }
        try {
            Files.writeString(Path.of(path), line + "\n",
                    java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
        } catch (IOException err) {
            System.out.println("seed log " + err.getMessage());
        }
    }

    private interface Call {
        void run() throws Exception;
    }

    private interface Ret {
        Object run() throws Exception;
    }
}
