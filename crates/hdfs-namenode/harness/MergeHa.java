package org.apache.hadoop.hdfs.server.namenode;

import java.io.File;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.TreeMap;
import org.apache.hadoop.ha.HAServiceProtocol;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceStatus;
import org.apache.hadoop.ha.HealthMonitor;
import org.apache.hadoop.ha.ServiceFailedException;
import org.apache.hadoop.ha.ZKFailoverController;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.hdfs.tools.DFSZKFailoverController;
import org.apache.hadoop.hdfs.tools.NNHAServiceTarget;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.apache.zookeeper.server.ZooKeeperServer;

/**
 * Java HealthMonitor and ZKFC talk to the merged Rust standby. The Rust
 * process refuses to become active. The Java NameNode keeps its epoch.
 * Does not dial the live cluster and does not run the hdfs CLI.
 */
public final class MergeHa {
    private final HAServiceProtocol rust;
    private final NameNode active;
    private final Path epoch;
    private final byte[] epochBytes;
    private final TreeMap<String, Integer> coverage = new TreeMap<>();
    private int step;

    private MergeHa(HAServiceProtocol rust, NameNode active, Path epoch, byte[] epochBytes) {
        this.rust = rust;
        this.active = active;
        this.epoch = epoch;
        this.epochBytes = epochBytes;
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        Path ready = Path.of(args[1]);
        Path rustUp = Path.of(args[2]);
        Files.createDirectories(root);
        Path edits = root.resolve("edits");
        Files.createDirectories(edits);
        int jnRpc = 18691;
        int jnHttp = 18686;
        int zkPort = 22181;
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
        ZooKeeperServer zoo = null;
        ServerCnxnFactory zkFactory = null;
        NameNode nn1 = null;
        Thread zkfcThread = null;
        try {
            Path zkDir = root.resolve("zk");
            Path zkLog = zkDir.resolve("log");
            Path zkSnap = zkDir.resolve("snap");
            Files.createDirectories(zkLog);
            Files.createDirectories(zkSnap);
            System.setProperty("zookeeper.admin.enableServer", "false");
            zoo = new ZooKeeperServer(zkLog.toFile(), zkSnap.toFile(), 2000);
            zkFactory = ServerCnxnFactory.createFactory(new InetSocketAddress("127.0.0.1", zkPort), 32);
            zkFactory.startup(zoo);
            Path name1 = root.resolve("name1");
            Path name3 = root.resolve("name3");
            Files.createDirectories(name1);
            HdfsConfiguration first = nnConf(name1, jnRpc, zkPort, "nn1");
            NameNode.format(first);
            copyTree(name1, name3);
            nn1 = new NameNode(first);
            nn1.getRpcServer().transitionToActive(req());
            nn1.getNamesystem().setSafeMode(org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction.SAFEMODE_LEAVE);
            Path epoch = edits.resolve("stns/current/last-promised-epoch");
            byte[] epochBytes = Files.readAllBytes(epoch);
            Files.writeString(ready, "ready\n");
            long deadline = System.currentTimeMillis() + 60000;
            while (!Files.exists(rustUp)) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("rust standby did not start");
                }
                Thread.sleep(100);
            }
            HdfsConfiguration rustConf = nnConf(name3, jnRpc, zkPort, "nn2");
            NNHAServiceTarget target = new NNHAServiceTarget(rustConf, "stns", "nn2");
            HAServiceProtocol proxy = target.getProxy(rustConf, 10000);
            java.lang.reflect.Constructor<HealthMonitor> ctor = HealthMonitor.class
                .getDeclaredConstructor(org.apache.hadoop.conf.Configuration.class,
                    org.apache.hadoop.ha.HAServiceTarget.class);
            ctor.setAccessible(true);
            HealthMonitor monitor = ctor.newInstance(rustConf, target);
            Method start = HealthMonitor.class.getDeclaredMethod("start");
            start.setAccessible(true);
            start.invoke(monitor);
            Method healthState = HealthMonitor.class.getDeclaredMethod("getHealthState");
            healthState.setAccessible(true);
            deadline = System.currentTimeMillis() + 20000;
            while (healthState.invoke(monitor) != HealthMonitor.State.SERVICE_HEALTHY) {
                if (System.currentTimeMillis() > deadline) {
                    throw new IllegalStateException("HealthMonitor state " + healthState.invoke(monitor));
                }
                Thread.sleep(100);
            }
            MergeHa walk = new MergeHa(proxy, nn1, epoch, epochBytes);
            for (int seed = 1; seed <= 20; seed++) {
                walk.round();
            }
            DFSZKFailoverController zkfc = DFSZKFailoverController.create(rustConf);
            if (zkfc.run(new String[] {"-formatZK", "-force", "-nonInteractive"}) != 0) {
                throw new IllegalStateException("formatZK failed");
            }
            zkfcThread = new Thread(() -> {
                try {
                    zkfc.run(new String[0]);
                } catch (Exception err) {
                    err.printStackTrace();
                }
            }, "zkfc");
            zkfcThread.setDaemon(true);
            zkfcThread.start();
            Method become = ZKFailoverController.class.getDeclaredMethod("becomeActive");
            become.setAccessible(true);
            for (int i = 0; i < 20; i++) {
                try {
                    become.invoke(zkfc);
                    throw new IllegalStateException("ZKFC becomeActive succeeded");
                } catch (java.lang.reflect.InvocationTargetException err) {
                    if (!isServiceFailed(err.getCause())) {
                        throw new IllegalStateException(err.getCause());
                    }
                }
                walk.record("zkfc");
            }
            if (!java.util.Arrays.equals(epochBytes, Files.readAllBytes(epoch))) {
                throw new IllegalStateException("epoch changed after ZKFC");
            }
            nn1.getNamesystem().mkdirs("/merge/after", perm(), true);
            Method shutdown = HealthMonitor.class.getDeclaredMethod("shutdown");
            shutdown.setAccessible(true);
            shutdown.invoke(monitor);
            Method join = HealthMonitor.class.getDeclaredMethod("join");
            join.setAccessible(true);
            join.invoke(monitor);
            for (var entry : walk.coverage.entrySet()) {
                System.out.println("merge coverage " + entry.getKey() + "=" + entry.getValue());
            }
            System.out.println("merge steps=" + walk.step);
        } finally {
            if (nn1 != null) {
                nn1.stop();
            }
            if (zkFactory != null) {
                zkFactory.shutdown();
            }
            if (zoo != null) {
                zoo.shutdown();
            }
            jn.destroy();
            jn.waitFor();
        }
    }

    private void round() throws Exception {
        HAServiceStatus status = rust.getServiceStatus();
        if (status.isReadyToBecomeActive()) {
            throw new IllegalStateException("tailing standby is ready to become active");
        }
        if (status.getNotReadyReason() == null || status.getNotReadyReason().isEmpty()) {
            throw new IllegalStateException("missing not-ready reason");
        }
        record("status");
        rust.monitorHealth();
        record("health");
        rust.transitionToStandby(req());
        record("to-standby");
        try {
            rust.transitionToActive(req());
            throw new IllegalStateException("transitionToActive succeeded");
        } catch (java.io.IOException err) {
            if (!isServiceFailed(err)) {
                throw err;
            }
            record("to-active");
        }
        if (!java.util.Arrays.equals(epochBytes, Files.readAllBytes(epoch))) {
            throw new IllegalStateException("epoch changed");
        }
        active.getNamesystem().mkdirs("/merge/s" + step, perm(), true);
        record("epoch");
    }

    private static boolean isServiceFailed(Throwable err) {
        while (err != null) {
            if (err instanceof ServiceFailedException) {
                return true;
            }
            if (err instanceof org.apache.hadoop.ipc.RemoteException remote
                && remote.getClassName().endsWith("ServiceFailedException")) {
                return true;
            }
            err = err.getCause();
        }
        return false;
    }

    private void record(String kind) {
        step++;
        coverage.merge(kind, 1, Integer::sum);
        System.out.println("EVENT " + step + " " + kind);
    }

    private static org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo req() {
        return new org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo(RequestSource.REQUEST_BY_USER_FORCED);
    }

    private static HdfsConfiguration nnConf(Path name, int jnRpc, int zkPort, String id) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        String dir = name.toAbsolutePath().toString();
        conf.set(DFSConfigKeys.DFS_NAMESERVICES, "stns");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".stns", "nn1,nn2");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODE_ID_KEY, id);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".stns.nn1", "127.0.0.1:18941");
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".stns.nn2", "127.0.0.1:18961");
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".stns.nn1", "127.0.0.1:19942");
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".stns.nn2", "127.0.0.1:19962");
        conf.set(DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY, "qjournal://127.0.0.1:" + jnRpc + "/stns");
        conf.set("dfs.namenode.edits.journal-plugin.qjournal",
            "org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager");
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_EDITS_DIR_KEY, dir);
        conf.set("hadoop.tmp.dir", dir);
        conf.set("hadoop.security.authentication", "simple");
        conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, true);
        conf.set("ha.zookeeper.quorum", "127.0.0.1:" + zkPort);
        conf.set("dfs.ha.fencing.methods", "shell(/bin/true)");
        conf.set("dfs.namenode.safemode.threshold-pct", "0");
        conf.setInt("dfs.namenode.safemode.extension", 0);
        conf.setInt("dfs.ha.tail-edits.period", 1);
        conf.setInt("dfs.ha.log-roll.period", -1);
        conf.set("dfs.ha.zkfc.port", id.equals("nn2") ? "18019" : "18018");
        return conf;
    }

    private static org.apache.hadoop.fs.permission.PermissionStatus perm() {
        return new org.apache.hadoop.fs.permission.PermissionStatus(
            "hdfs", "supergroup", new org.apache.hadoop.fs.permission.FsPermission((short) 0755));
    }

    private static void copyTree(Path from, Path to) throws Exception {
        try (var paths = Files.walk(from)) {
            for (Path src : paths.toList()) {
                Path dest = to.resolve(from.relativize(src));
                if (Files.isDirectory(src)) {
                    Files.createDirectories(dest);
                } else if (!Files.exists(dest)) {
                    Files.copy(src, dest);
                }
            }
        }
    }

    private static void waitPort(int port) throws Exception {
        long deadline = System.currentTimeMillis() + 20000;
        while (System.currentTimeMillis() < deadline) {
            try (java.net.Socket socket = new java.net.Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", port), 200);
                return;
            } catch (java.io.IOException ignored) {
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException("port " + port + " did not open");
    }
}
