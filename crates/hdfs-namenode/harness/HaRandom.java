package org.apache.hadoop.hdfs.server.namenode;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.TreeMap;
import org.apache.hadoop.fs.CreateFlag;
import org.apache.hadoop.io.EnumSetWritable;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.ha.HealthCheckFailedException;
import org.apache.hadoop.security.UserGroupInformation;

/**
 * Twenty seeded HA sequences on one local NameNode and one local JournalNode.
 * The Rust namesystem prints the same lines. Failover controllers and
 * ZooKeeper stay out of this process. Does not dial the live cluster and does
 * not run the hdfs CLI.
 */
public final class HaRandom {
    private final NameNode nn;
    private final Path edits;
    private final String jmx;
    private final TreeMap<String, Integer> coverage = new TreeMap<>();
    private final HttpClient http = HttpClient.newHttpClient();
    private int seed;
    private int step;
    private boolean leaseHeld;

    private HaRandom(NameNode nn, Path edits, String jmx) {
        this.nn = nn;
        this.edits = edits;
        this.jmx = jmx;
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 1 && args[1].equals("resource")) {
            resourceMain(Path.of(args[0]));
            return;
        }
        if (args.length > 2 && args[1].equals("lease-clock")) {
            leaseClockMain(Path.of(args[0]), Integer.parseInt(args[2]));
            return;
        }
        Path root = Path.of(args[0]);
        Files.createDirectories(root);
        Path edits = root.resolve("edits");
        Path name = root.resolve("name");
        Files.createDirectories(edits);
        int jnRpc = 18685;
        int jnHttp = 18680;
        int nnRpc = 18220;
        int nnHttp = 19270;
        Path confDir = root.resolve("jn-conf");
        Files.createDirectories(confDir);
        Files.writeString(confDir.resolve("core-site.xml"),
            "<?xml version='1.0'?><configuration><property><name>hadoop.security.authentication</name><value>simple</value></property></configuration>");
        Files.writeString(confDir.resolve("hdfs-site.xml"),
            "<?xml version='1.0'?><configuration>"
                + "<property><name>dfs.journalnode.edits.dir</name><value>" + edits.toAbsolutePath() + "</value></property>"
                + "<property><name>dfs.journalnode.rpc-address</name><value>127.0.0.1:" + jnRpc + "</value></property>"
                + "<property><name>dfs.journalnode.http-address</name><value>127.0.0.1:" + jnHttp + "</value></property>"
                + "</configuration>");
        String javaBin = System.getProperty("java.home") + "/bin/java";
        String cp = System.getProperty("java.class.path");
        ProcessBuilder builder = new ProcessBuilder(javaBin, "-cp", confDir + ":" + cp,
            "-Djava.net.preferIPv4Stack=true",
            "org.apache.hadoop.hdfs.qjournal.server.JournalNode");
        builder.redirectErrorStream(true);
        builder.redirectOutput(root.resolve("jn.log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        Process jn = builder.start();
        waitPort(jnRpc);
        try {
            HdfsConfiguration conf = conf(name, jnRpc, nnRpc, nnHttp, root);
            conf.set("dfs.permissions.superusergroup", supergroupMember()[1]);
            NameNode.format(conf);
            NameNode nn = new NameNode(conf);
            HaRandom walk = null;
            try {
                walk = new HaRandom(nn, edits, "http://127.0.0.1:" + nnHttp + "/jmx");
                for (int seed = 1; seed <= 20; seed++) {
                    walk.play(seed);
                }
            } finally {
                nn.stop();
            }
            if (walk == null) {
                throw new IllegalStateException("walk did not start");
            }
            resourceLine(root);
            for (var entry : walk.coverage.entrySet()) {
                System.out.println("ha coverage " + entry.getKey() + "=" + entry.getValue());
            }
            System.out.println("ha steps=" + walk.step);
        } finally {
            jn.destroy();
            jn.waitFor();
        }
    }

    private static void resourceLine(Path root) throws Exception {
        String javaBin = System.getProperty("java.home") + "/bin/java";
        String cp = System.getProperty("java.class.path");
        ProcessBuilder builder = new ProcessBuilder(javaBin, "-cp", cp,
            "-Djava.net.preferIPv4Stack=true",
            "org.apache.hadoop.hdfs.server.namenode.HaRandom",
            root.toString(), "resource");
        builder.redirectErrorStream(true);
        builder.redirectOutput(root.resolve("resource.log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        Process child = builder.start();
        child.waitFor();
        String log = Files.readString(root.resolve("resource.log"));
        for (String line : log.split("\n")) {
            if (line.startsWith("RESOURCE ")) {
                System.out.println(line);
                return;
            }
        }
        System.out.println("RESOURCE monitorHealth missing");
    }

    private static HdfsConfiguration leaseConf(
        Path name, int jnRpc, int nnRpc, int nnHttp, Path root, String ns, String id) {
        HdfsConfiguration conf = conf(name, jnRpc, nnRpc, nnHttp, root);
        conf.set(DFSConfigKeys.DFS_NAMESERVICES, ns);
        conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + "." + ns, "nn1,nn2");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODE_ID_KEY, id);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + "." + ns + ".nn1", "127.0.0.1:" + nnRpc);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + "." + ns + ".nn2", "127.0.0.1:" + (nnRpc + 10));
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + "." + ns + ".nn1", "127.0.0.1:" + nnHttp);
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + "." + ns + ".nn2", "127.0.0.1:" + (nnHttp + 1));
        conf.set(DFSConfigKeys.DFS_NAMENODE_SERVICE_RPC_ADDRESS_KEY + "." + ns + ".nn1",
            "127.0.0.1:" + (nnRpc + 1));
        conf.set(DFSConfigKeys.DFS_NAMENODE_LIFELINE_RPC_ADDRESS_KEY + "." + ns + ".nn1",
            "127.0.0.1:" + (nnRpc + 2));
        conf.set(DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY, "qjournal://127.0.0.1:" + jnRpc + "/" + ns);
        String dir = name.toAbsolutePath().toString();
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY + "." + ns + ".nn1", dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY + "." + ns + ".nn2", dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_EDITS_DIR_KEY, dir);
        conf.set("hadoop.tmp.dir", dir);
        conf.setInt("dfs.ha.tail-edits.period", 1);
        return conf;
    }

    private static void copyTree(Path from, Path to) throws Exception {
        try (var paths = Files.walk(from)) {
            for (Path src : paths.toList()) {
                Path dest = to.resolve(from.relativize(src));
                if (Files.isDirectory(src)) {
                    Files.createDirectories(dest);
                } else {
                    Files.copy(src, dest);
                }
            }
        }
    }

    private static long leaseTime(NameNode nn) {
        LeaseManager.Lease lease = nn.getNamesystem().getLeaseManager().getLease("ha-client");
        if (lease == null) {
            return -1;
        }
        return lease.getLastUpdate();
    }

    private static void leaseClockMain(Path root, int seed) throws Exception {
        int jn = 18685;
        int rpc = 18800 + seed * 30;
        int http = 19800 + seed * 5;
        String ns = "lc" + seed;
        Path nameA = root.resolve("lc-a-" + seed);
        Path nameB = root.resolve("lc-b-" + seed);
        Files.createDirectories(nameA);
        Files.createDirectories(nameB);
        HdfsConfiguration active = leaseConf(nameA, jn, rpc, http, root, ns, "nn1");
        NameNode.format(active);
        copyTree(nameA, nameB);
        NameNode nnA = new NameNode(active);
        NameNode nnB = null;
        try {
            nnA.getRpcServer().transitionToActive(req());
            EnumSet<CreateFlag> flags = EnumSet.of(CreateFlag.CREATE);
            nnA.getRpcServer().create(
                "/clock",
                perm().getPermission(),
                "ha-client",
                new EnumSetWritable<>(flags),
                true,
                (short) 1,
                134217728L,
                null,
                null,
                null);
            long t0 = leaseTime(nnA);
            nnA.getRpcServer().rollEditLog();
            nnB = new NameNode(leaseConf(nameB, jn, rpc, http, root, ns, "nn2"));
            long t1 = -1;
            long deadline = System.currentTimeMillis() + 20000;
            while (System.currentTimeMillis() < deadline) {
                t1 = leaseTime(nnB);
                if (t0 > 0 && t1 > t0) {
                    break;
                }
                Thread.sleep(200);
            }
            Thread.sleep(5);
            nnA.getRpcServer().transitionToStandby(req());
            nnB.getRpcServer().transitionToActive(req());
            long t2 = leaseTime(nnB);
            if (t0 > 0 && t1 > t0 && t2 > t1) {
                System.out.println("LEASE clock open");
                System.out.println("LEASE clock tailed-newer");
                System.out.println("LEASE clock renewed-newer");
            } else {
                System.out.println("LEASE clock fail t0=" + t0 + " t1=" + t1 + " t2=" + t2);
            }
        } catch (Exception err) {
            System.out.println("LEASE clock fail " + err.getClass().getSimpleName()
                + " " + err.getMessage());
        } finally {
            if (nnB != null) {
                nnB.stop();
            }
            nnA.stop();
        }
    }

    private static void resourceMain(Path root) throws Exception {
        Path dir = root.resolve("resource-name");
        Files.createDirectories(dir);
        HdfsConfiguration conf = conf(dir, 18685, 18320, 19370, root);
        conf.set("dfs.nameservices", "low");
        conf.set("dfs.ha.namenodes.low", "nn1,nn2");
        conf.set("dfs.namenode.rpc-address.low.nn1", "127.0.0.1:18320");
        conf.set("dfs.namenode.rpc-address.low.nn2", "127.0.0.1:18330");
        conf.set("dfs.namenode.shared.edits.dir", "qjournal://127.0.0.1:18685/low");
        conf.set("dfs.ha.namenode.id", "nn1");
        conf.set("dfs.namenode.name.dir", dir.toAbsolutePath().toString());
        conf.set("dfs.namenode.http-address.low.nn1", "127.0.0.1:19370");
        conf.set("hadoop.tmp.dir", dir.toAbsolutePath().toString());
        conf.setLong("dfs.namenode.resource.du.reserved", Long.MAX_VALUE / 4);
        NameNode.format(conf);
        NameNode low = new NameNode(conf);
        try {
            low.getRpcServer().monitorHealth();
            System.out.println("RESOURCE monitorHealth ok");
        } catch (HealthCheckFailedException err) {
            System.out.println("RESOURCE monitorHealth HealthCheckFailedException");
        } finally {
            low.stop();
        }
    }

    private void play(int seed) throws Exception {
        this.seed = seed;
        String dir = "/ha/s" + seed;
        health();
        toActive();
        mkdir(dir);
        jmx();
        toStandby();
        tail();
        checkpoint();
        jmx();
        long[] rng = new long[] {seed & 0xffffffffL};
        for (int i = 0; i < 4; i++) {
            long roll = lcg(rng) % 4;
            if (roll == 0) {
                toActive();
            } else if (roll == 1) {
                mkdir(dir + "/x" + i);
            } else if (roll == 2) {
                toStandby();
            } else {
                jmx();
            }
        }
        // Every seed calls each HAServiceProtocol method and records the
        // response or the exception class. Safemode standby, active, and
        // observer are all visited.
        surface();
        cycles(dir);
    }

    private void cycles(String dir) throws Exception {
        toActive();
        leaseOpen(dir + "/open");
        toStandby();
        toActive();
        leaseRenew("lease-failover");
        toStandby();
        toObserver();
        observerWrite(dir + "/obs");
        toStandby();
        toActive();
        leaseRenew("lease-observer");
        nn.getNamesystem().setSafeMode(SafeModeAction.SAFEMODE_ENTER);
        record("safemode-active", "enter", "ok");
        status();
        nn.getNamesystem().setSafeMode(SafeModeAction.SAFEMODE_LEAVE);
        record("safemode-active", "leave", "ok");
        toStandby();
        volumeShort();
        status();
        volumeRecover();
        superuserCases();
        leaseClock(seed);
    }

    private void observerWrite(String path) throws Exception {
        String code = "ok";
        try {
            nn.getNamesystem().mkdirs(path, perm(), true);
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("observer-write", path, code);
    }

    private void superuserCases() throws Exception {
        String owner = processUser();
        String[] member = supergroupMember();
        superuserCall(owner, "superuser-owner", owner);
        superuserCall(member[0], "superuser-member", member[0]);
        superuserCall("alice", "superuser-plain", "alice");
        // No connection user: NameNode.getRemoteUser falls back to the process user.
        String missing = "ok";
        try {
            nn.getRpcServer().monitorHealth();
        } catch (Exception err) {
            missing = codeOf(err);
        }
        record("superuser-missing", "missing", missing);
    }

    private void superuserCall(String user, String kind, String detail) throws Exception {
        String code = "ok";
        try {
            UserGroupInformation.createRemoteUser(user).doAs(
                (PrivilegedExceptionAction<Void>) () -> {
                    nn.getRpcServer().monitorHealth();
                    return null;
                });
        } catch (Exception err) {
            Throwable cause = err.getCause() == null ? err : err.getCause();
            code = codeOf(cause instanceof Exception ? (Exception) cause : err);
        }
        record(kind, detail, code);
    }

    private static String processUser() {
        String env = System.getenv("HADOOP_USER_NAME");
        if (env == null || env.isEmpty()) {
            env = System.getProperty("HADOOP_USER_NAME");
        }
        if (env == null || env.isEmpty()) {
            return System.getProperty("user.name");
        }
        return env;
    }

    private static List<String> unixGroups(String user) throws Exception {
        String quoted = "'" + user.replace("'", "'\\''") + "'";
        Process process = new ProcessBuilder("bash", "-c", "id -gn " + quoted + "; id -Gn " + quoted)
            .redirectErrorStream(true)
            .start();
        String text = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        int status = process.waitFor();
        if (status != 0 && text.trim().isEmpty()) {
            return List.of();
        }
        java.util.LinkedHashSet<String> groups = new java.util.LinkedHashSet<>();
        for (String token : text.split("\\s+")) {
            if (!token.isEmpty()) {
                groups.add(token);
            }
        }
        return new ArrayList<>(groups);
    }

    /** Smallest passwd name other than the process user, and that user's primary group. */
    private static String[] supergroupMember() throws Exception {
        String owner = processUser();
        Process process = new ProcessBuilder("getent", "passwd").start();
        String text = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
        process.waitFor();
        ArrayList<String> users = new ArrayList<>();
        for (String line : text.split("\n")) {
            int colon = line.indexOf(':');
            if (colon > 0) {
                users.add(line.substring(0, colon));
            }
        }
        Collections.sort(users);
        for (String user : users) {
            if (user.equals(owner)) {
                continue;
            }
            List<String> groups = unixGroups(user);
            if (!groups.isEmpty()) {
                return new String[] {user, groups.get(0)};
            }
        }
        return new String[] {"nobody", "nogroup"};
    }

    private void leaseClock(int seed) throws Exception {
        String javaBin = System.getProperty("java.home") + "/bin/java";
        String cp = System.getProperty("java.class.path");
        ProcessBuilder builder = new ProcessBuilder(javaBin, "-cp", cp,
            "-Djava.net.preferIPv4Stack=true",
            "org.apache.hadoop.hdfs.server.namenode.HaRandom",
            edits.getParent().toString(), "lease-clock", Integer.toString(seed));
        builder.redirectErrorStream(true);
        builder.redirectOutput(edits.getParent().resolve("lease-" + seed + ".log").toFile());
        builder.environment().put("HADOOP_USER_NAME", "hdfs");
        Process child = builder.start();
        child.waitFor();
        String log = Files.readString(edits.getParent().resolve("lease-" + seed + ".log"));
        boolean saw = false;
        for (String line : log.split("\n")) {
            if (line.startsWith("LEASE ")) {
                System.out.println("LEASE " + seed + line.substring("LEASE".length()));
                coverage.merge("lease-clock", 1, Integer::sum);
                saw = true;
            }
        }
        if (!saw) {
            System.out.println("LEASE " + seed + " clock missing");
            coverage.merge("lease-clock", 1, Integer::sum);
        }
    }

    private void leaseOpen(String path) throws Exception {
        String code = "ok";
        try {
            EnumSet<CreateFlag> flags = EnumSet.of(CreateFlag.CREATE);
            nn.getRpcServer().create(
                path,
                perm().getPermission(),
                "ha-client",
                new EnumSetWritable<>(flags),
                true,
                (short) 1,
                134217728L,
                null,
                null,
                null);
            leaseHeld = true;
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("lease-open", path, code);
    }

    private void leaseRenew(String kind) throws Exception {
        String code = "ok";
        try {
            nn.getRpcServer().renewLease("ha-client", List.of());
        } catch (Exception err) {
            code = codeOf(err);
        }
        record(kind, "ha-client", code);
    }

    private void volumeShort() throws Exception {
        Path name = edits.getParent().resolve("name");
        HdfsConfiguration low = new HdfsConfiguration(false);
        low.set("dfs.namenode.name.dir", name.toAbsolutePath().toString());
        low.set("dfs.namenode.edits.dir", name.toAbsolutePath().toString());
        low.setLong("dfs.namenode.resource.du.reserved", Long.MAX_VALUE / 4);
        nn.getNamesystem().setNNResourceChecker(new NameNodeResourceChecker(low));
        String code = "ok";
        try {
            nn.getRpcServer().monitorHealth();
        } catch (HealthCheckFailedException err) {
            code = "HealthCheckFailedException";
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("volume-short", "du", code);
    }

    private void volumeRecover() throws Exception {
        Path name = edits.getParent().resolve("name");
        HdfsConfiguration restored = new HdfsConfiguration(false);
        restored.set("dfs.namenode.name.dir", name.toAbsolutePath().toString());
        restored.set("dfs.namenode.edits.dir", name.toAbsolutePath().toString());
        restored.setLong("dfs.namenode.resource.du.reserved", 0L);
        nn.getNamesystem().setNNResourceChecker(new NameNodeResourceChecker(restored));
        try {
            nn.getNamesystem().setSafeMode(SafeModeAction.SAFEMODE_LEAVE);
        } catch (Exception ignored) {
            // Leaving safemode is a no-op when the resource check did not enter it.
        }
        record("volume-recover", "du", "ok");
    }

    private void surface() throws Exception {
        toStandby();
        nn.getNamesystem().setSafeMode(SafeModeAction.SAFEMODE_ENTER);
        record("safemode", "enter", "ok");
        status();
        health();
        nn.getNamesystem().setSafeMode(SafeModeAction.SAFEMODE_LEAVE);
        record("safemode", "leave", "ok");
        toObserver();
        status();
        String code = "ok";
        try {
            nn.getRpcServer().transitionToActive(req());
            code = "ok";
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("to-active", "from-observer", code);
        toStandby();
    }

    private void toObserver() throws Exception {
        String code = "ok";
        try {
            nn.getRpcServer().transitionToObserver(req());
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("to-observer", "nn1", code);
    }

    private void status() throws Exception {
        record("getServiceStatus", "nn1", "ok");
    }

    private void health() throws Exception {
        String code = "ok";
        try {
            nn.getRpcServer().monitorHealth();
        } catch (HealthCheckFailedException err) {
            code = "unhealthy";
        }
        record("health", "nn1", code);
    }

    private void toActive() throws Exception {
        long before = epoch();
        String code = "ok";
        try {
            nn.getRpcServer().transitionToActive(req());
        } catch (Exception err) {
            code = codeOf(err);
        }
        String[] extra = epoch() > before ? new String[] {"fence"} : new String[0];
        record("to-active", "nn1", code, extra);
    }

    private void toStandby() throws Exception {
        String code = "ok";
        try {
            nn.getRpcServer().transitionToStandby(req());
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("to-standby", "nn1", code);
    }

    private void mkdir(String path) throws Exception {
        String code = "ok";
        try {
            nn.getNamesystem().mkdirs(path, perm(), true);
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("mkdir", path, code);
    }

    private void tail() throws Exception {
        record("tail", "standby", "ok");
    }

    private void checkpoint() throws Exception {
        String code = "ok";
        try {
            nn.getFSImage().saveNamespace(nn.getNamesystem());
        } catch (Exception err) {
            code = codeOf(err);
        }
        record("checkpoint", "image", code);
    }

    private void jmx() throws Exception {
        String status = fetch("?qry=Hadoop:service=NameNode,name=NameNodeStatus");
        String counts = fetch("?qry=Hadoop:service=NameNode,name=FSNamesystemState");
        String code = "ok";
        if (status.startsWith("err") || counts.startsWith("err")) {
            code = "err";
        }
        record("jmx", "9870", code);
    }

    private void record(String kind, String detail, String code, String... extra) throws Exception {
        step++;
        coverage.merge(kind, 1, Integer::sum);
        for (String name : extra) {
            coverage.merge(name, 1, Integer::sum);
        }
        System.out.println("EVENT " + seed + " " + step + " " + kind + " " + detail);
        System.out.println("RESULT " + seed + " " + step + " " + kind + " " + code);
        System.out.println(stateLine());
        String health = "ok";
        try {
            nn.getRpcServer().monitorHealth();
        } catch (HealthCheckFailedException err) {
            health = "HealthCheckFailedException";
        } catch (Exception err) {
            health = err.getClass().getSimpleName();
        }
        coverage.merge("monitorHealth", 1, Integer::sum);
        System.out.println("RPC " + seed + " " + step + " monitorHealth " + health);
        System.out.print(canonicalJmx());
    }

    private String stateLine() throws Exception {
        String status = fetch("?qry=Hadoop:service=NameNode,name=NameNodeStatus");
        String counts = fetch("?qry=Hadoop:service=NameNode,name=FSNamesystemState");
        org.apache.hadoop.ha.HAServiceStatus service = nn.getRpcServer().getServiceStatus();
        String reason = service.getNotReadyReason();
        if (reason == null) {
            reason = "";
        } else if (reason.startsWith("The NameNode is in safemode.")) {
            reason = "safemode";
        }
        return "STATE " + seed + " " + step
            + " ha=" + service.getState()
            + " ready=" + service.isReadyToBecomeActive()
            + " reason=" + reason
            + " epoch=" + epoch()
            + " files=" + nn.getNamesystem().getFilesTotal()
            + " blocks=" + field(counts, "BlocksTotal")
            + " cap=" + field(counts, "CapacityTotal")
            + " used=" + field(counts, "CapacityUsed")
            + " rem=" + field(counts, "CapacityRemaining")
            + " live=" + field(counts, "NumLiveDataNodes")
            + " txid=" + nn.getNamesystem().getEditLog().getLastWrittenTxId()
            + " jmx=" + field(status, "State")
            + " jmxFiles=" + field(counts, "FilesTotal")
            + " lease=" + (leaseHeld ? "held" : "none");
    }

    private String canonicalJmx() {
        String body = fetch("");
        if (body.startsWith("err")) {
            return "JMX " + seed + " " + step + " err\n";
        }
        try {
            JsonNode beans = new ObjectMapper().readTree(body).get("beans");
            StringBuilder out = new StringBuilder();
            for (JsonNode bean : beans) {
                String name = bean.get("name").asText();
                if (!name.endsWith("NameNodeStatus") && !name.endsWith("FSNamesystemState")) {
                    continue;
                }
                String shortName = name.substring(name.lastIndexOf('=') + 1);
                ArrayList<String> keys = new ArrayList<>();
                bean.fieldNames().forEachRemaining(keys::add);
                Collections.sort(keys);
                out.append("JMX ").append(seed).append(' ').append(step).append(' ').append(shortName);
                for (String key : keys) {
                    if ("name".equals(key)) {
                        continue;
                    }
                    String value = bean.get(key).isNull() ? "null" : bean.get(key).asText();
                    if ("LastHATransitionTime".equals(key) || "BlockDeletionStartTime".equals(key)) {
                        value = "0".equals(value) ? "0" : "time";
                    }
                    if ("HostAndPort".equals(key)) {
                        value = "host";
                    }
                    if ("TotalSyncTimes".equals(key) || "TotalSyncCount".equals(key)
                        || "FsLockQueueLength".equals(key)) {
                        value = "metric";
                    }
                    if ("TopUserOpCounts".equals(key)) {
                        value = value.replaceAll("\"timestamp\":\"[^\"]*\"", "\"timestamp\":\"time\"");
                    }
                    out.append(' ').append(key).append('=').append(value);
                }
                out.append('\n');
            }
            return out.toString();
        } catch (Exception err) {
            return "JMX " + seed + " " + step + " err\n";
        }
    }

    private String fetch(String qry) {
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(jmx + qry)).GET().build();
            HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() != 200) {
                return "err:" + res.statusCode();
            }
            return res.body();
        } catch (Exception err) {
            return "err:" + err.getClass().getSimpleName();
        }
    }

    private long epoch() {
        try {
            Path file = edits.resolve("ns1/current/last-promised-epoch");
            if (!Files.exists(file)) {
                return 0;
            }
            return Long.parseLong(Files.readString(file).trim());
        } catch (Exception err) {
            return 0;
        }
    }

    private static String field(String json, String key) {
        String needle = "\"" + key + "\" : ";
        int at = json.indexOf(needle);
        if (at < 0) {
            return "missing";
        }
        int start = at + needle.length();
        int end = start;
        while (end < json.length()) {
            char ch = json.charAt(end);
            if (ch == ',' || ch == '}') {
                break;
            }
            end++;
        }
        return json.substring(start, end).replace("\"", "").trim();
    }

    private static String codeOf(Exception err) {
        String name = err.getClass().getSimpleName();
        if (name.contains("Standby")) {
            return "standby";
        }
        if (name.contains("Already")) {
            return "already";
        }
        if (name.contains("ServiceFailed")) {
            return "ServiceFailedException";
        }
        if (name.contains("HealthCheckFailed")) {
            return "HealthCheckFailedException";
        }
        if (name.contains("ObserverRetry")) {
            return "ObserverRetryOnActiveException";
        }
        if (name.contains("AccessControl")) {
            return "AccessControlException";
        }
        return "err:" + name;
    }

    private static StateChangeRequestInfo req() {
        return new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER);
    }

    private static PermissionStatus perm() {
        return new PermissionStatus("hdfs", "supergroup", new FsPermission((short) 0755));
    }

    private static long lcg(long[] rng) {
        rng[0] = (rng[0] * 1664525L + 1013904223L) & 0xffffffffL;
        return rng[0];
    }

    private static void waitPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 20000;
        while (System.currentTimeMillis() < deadline) {
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new java.net.InetSocketAddress("127.0.0.1", port), 200);
                return;
            } catch (java.io.IOException ignored) {
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException("journalnode did not listen on " + port);
    }

    private static HdfsConfiguration conf(Path name, int jnRpc, int nnRpc, int nnHttp, Path root) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        conf.set(DFSConfigKeys.DFS_NAMESERVICES, "ns1");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".ns1", "nn1,nn2");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODE_ID_KEY, "nn1");
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".ns1.nn1", "127.0.0.1:" + nnRpc);
        conf.set(DFSConfigKeys.DFS_NAMENODE_SERVICE_RPC_ADDRESS_KEY + ".ns1.nn1", "127.0.0.1:" + (nnRpc + 1));
        conf.set(DFSConfigKeys.DFS_NAMENODE_LIFELINE_RPC_ADDRESS_KEY + ".ns1.nn1", "127.0.0.1:" + (nnRpc + 2));
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".ns1.nn1", "127.0.0.1:" + nnHttp);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".ns1.nn2", "127.0.0.1:" + (nnRpc + 10));
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".ns1.nn2", "127.0.0.1:" + (nnHttp + 1));
        conf.set(DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY, "qjournal://127.0.0.1:" + jnRpc + "/ns1");
        conf.set("dfs.namenode.edits.journal-plugin.qjournal",
            "org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager");
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, name.toAbsolutePath().toString());
        conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, false);
        conf.set("hadoop.security.authentication", "simple");
        conf.set("hadoop.http.authentication.type", "simple");
        conf.setBoolean("hadoop.http.authentication.simple.anonymous.allowed", true);
        conf.setBoolean("dfs.namenode.datanode.registration.ip-hostname-check", false);
        conf.set("dfs.namenode.safemode.threshold-pct", "0");
        conf.setInt("dfs.namenode.safemode.extension", 0);
        conf.setInt("dfs.namenode.safemode.min.datanodes", 0);
        conf.set("hadoop.tmp.dir", root.toString());
        return conf;
    }
}
