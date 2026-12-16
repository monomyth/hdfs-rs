package org.apache.hadoop.hdfs.server.namenode;

import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.TreeMap;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.HdfsConfiguration;
import org.apache.hadoop.ha.HAServiceProtocol.RequestSource;
import org.apache.hadoop.ha.HAServiceProtocol.StateChangeRequestInfo;
import org.apache.hadoop.hdfs.protocol.HdfsConstants.SafeModeAction;

/**
 * Twenty seeded sequences on two local NameNodes that share one JournalNode.
 * The standby tails the journal. The next active still sees a delete.
 * Does not dial the live cluster and does not run the hdfs CLI.
 */
public final class LongRandom {
    private final NameNode nn1;
    private final NameNode nn2;
    private final TreeMap<String, Integer> coverage = new TreeMap<>();
    private int seed;
    private int step;
    private int active;

    private LongRandom(NameNode nn1, NameNode nn2) {
        this.nn1 = nn1;
        this.nn2 = nn2;
    }

    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        Files.createDirectories(root);
        Path edits = root.resolve("edits");
        Files.createDirectories(edits);
        int jnRpc = 18687;
        int jnHttp = 18682;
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
        NameNode nn1 = null;
        NameNode nn2 = null;
        try {
            Path name1 = root.resolve("name1");
            Path name2 = root.resolve("name2");
            Files.createDirectories(name1);
            Files.createDirectories(name2);
            HdfsConfiguration first = conf(name1, jnRpc, 18920, 19920, root, "nn1");
            NameNode.format(first);
            copyTree(name1, name2);
            nn1 = new NameNode(first);
            nn2 = new NameNode(conf(name2, jnRpc, 18920, 19920, root, "nn2"));
            LongRandom walk = new LongRandom(nn1, nn2);
            for (int seed = 1; seed <= 20; seed++) {
                walk.play(seed);
            }
            for (var entry : walk.coverage.entrySet()) {
                System.out.println("long coverage " + entry.getKey() + "=" + entry.getValue());
            }
            System.out.println("long steps=" + walk.step);
        } finally {
            if (nn2 != null) {
                nn2.stop();
            }
            if (nn1 != null) {
                nn1.stop();
            }
            jn.destroy();
            jn.waitFor();
        }
    }

    private void play(int seed) throws Exception {
        this.seed = seed;
        String path = "/ln/s" + seed;
        toActive(1, "to-active");
        mkdir(path, "mkdir");
        tail(2);
        delete(path);
        tail(2);
        toStandby(1, "to-standby");
        toActive(2, "failover");
        replay(path);
        record("services-up", "nn2", "ok");
        toStandby(2, "to-standby");
        record("services-down", "nn2", "ok");
        nn1.getNamesystem().setSafeMode(SafeModeAction.SAFEMODE_ENTER);
        toActive(1, "repl-safemode");
        nn1.getNamesystem().setSafeMode(SafeModeAction.SAFEMODE_LEAVE);
        toStandby(1, "to-standby");
        toActive(1, "to-active");
        String quota = "/q" + seed;
        quotaSet(quota);
        mkdir(quota + "/x", "quota-mkdir");
        tail(2);
        long[] rng = new long[] {seed & 0xffffffffL};
        for (int i = 0; i < 4; i++) {
            long roll = lcg(rng) % 3;
            if (roll == 0) {
                mkdir("/ln/s" + seed + "/r" + i, "mkdir");
            } else if (roll == 1) {
                tail(2);
            } else {
                record("services-up", "nn1", "ok");
            }
        }
    }

    private void toActive(int id, String kind) throws Exception {
        NameNode nn = id == 1 ? nn1 : nn2;
        String code = "ok";
        try {
            if (active != 0 && active != id) {
                (active == 1 ? nn1 : nn2).getRpcServer().transitionToStandby(req());
            }
            nn.getRpcServer().transitionToActive(req());
            active = id;
        } catch (Exception err) {
            code = err.getClass().getSimpleName();
        }
        record(kind, id == 1 ? "nn1" : "nn2", code);
    }

    private void toStandby(int id, String kind) throws Exception {
        NameNode nn = id == 1 ? nn1 : nn2;
        String code = "ok";
        try {
            nn.getRpcServer().transitionToStandby(req());
            if (active == id) {
                active = 0;
            }
        } catch (Exception err) {
            code = err.getClass().getSimpleName();
        }
        record(kind, id == 1 ? "nn1" : "nn2", code);
    }

    private void mkdir(String path, String kind) throws Exception {
        NameNode nn = active == 2 ? nn2 : nn1;
        String code = "ok";
        try {
            if (active == 0) {
                code = "standby";
            } else {
                nn.getNamesystem().mkdirs(path, perm(), true);
                nn.getNamesystem().rollEditLog();
            }
        } catch (Exception err) {
            code = err.getClass().getSimpleName();
        }
        record(kind, path, code);
    }

    private void delete(String path) throws Exception {
        NameNode nn = active == 2 ? nn2 : nn1;
        String code = "ok";
        try {
            if (active == 0) {
                code = "standby";
            } else {
                nn.getNamesystem().delete(path, true, false);
                nn.getNamesystem().rollEditLog();
            }
        } catch (Exception err) {
            code = err.getClass().getSimpleName();
        }
        record("delete", path, code);
    }

    private void tail(int id) throws Exception {
        NameNode dst = id == 1 ? nn1 : nn2;
        NameNode src = dst == nn1 ? nn2 : nn1;
        long deadline = System.currentTimeMillis() + 20000;
        while (System.currentTimeMillis() < deadline) {
            if (dst.getNamesystem().getFilesTotal() == src.getNamesystem().getFilesTotal()) {
                break;
            }
            Thread.sleep(200);
        }
        String code = dst.getNamesystem().getFilesTotal() == src.getNamesystem().getFilesTotal()
            ? "ok" : "timeout";
        record("tail", id == 1 ? "nn1" : "nn2", code);
    }

    private void replay(String path) throws Exception {
        String code = "absent";
        try {
            if (nn2.getNamesystem().getFileInfo(path, false, false, false) != null) {
                code = "present";
            }
        } catch (Exception err) {
            code = err.getClass().getSimpleName();
        }
        record("replay", path, code);
    }

    private void quotaSet(String path) throws Exception {
        String code = "ok";
        try {
            NameNode nn = active == 2 ? nn2 : nn1;
            nn.getNamesystem().mkdirs(path, perm(), true);
            nn.getNamesystem().setQuota(path, 1L, -1L, null);
            nn.getNamesystem().rollEditLog();
        } catch (Exception err) {
            code = err.getClass().getSimpleName();
        }
        record("quota-set", path, code);
    }

    private void record(String kind, String detail, String code) throws Exception {
        step++;
        coverage.merge(kind, 1, Integer::sum);
        System.out.println("EVENT " + seed + " " + step + " " + kind + " " + detail);
        System.out.println("RESULT " + seed + " " + step + " " + kind + " " + code);
        System.out.println(stateLine());
    }

    private String stateLine() {
        return "STATE " + seed + " " + step
            + " active=" + active
            + " files1=" + nn1.getNamesystem().getFilesTotal()
            + " files2=" + nn2.getNamesystem().getFilesTotal()
            + " n1repl=" + repl(nn1)
            + " n1roll=" + roller(nn1)
            + " n1lease=" + lease(nn1)
            + " n1res=" + resource(nn1)
            + " n2repl=" + repl(nn2)
            + " n2roll=" + roller(nn2)
            + " n2lease=" + lease(nn2)
            + " n2res=" + resource(nn2);
    }

    private static int repl(NameNode nn) {
        return nn.getNamesystem().getBlockManager().isPopulatingReplQueues() ? 1 : 0;
    }

    private static int roller(NameNode nn) {
        return runnableFlag(nn.getNamesystem(), "nnEditLogRoller", "shouldRun");
    }

    private static int resource(NameNode nn) {
        return runnableFlag(nn.getNamesystem(), "nnrmthread", "shouldNNRmRun");
    }

    private static int lease(NameNode nn) {
        try {
            Field field = LeaseManager.class.getDeclaredField("shouldRunMonitor");
            field.setAccessible(true);
            return field.getBoolean(nn.getNamesystem().getLeaseManager()) ? 1 : 0;
        } catch (ReflectiveOperationException err) {
            return 0;
        }
    }

    private static int runnableFlag(Object owner, String threadField, String flag) {
        try {
            Field field = owner.getClass().getDeclaredField(threadField);
            field.setAccessible(true);
            Object thread = field.get(owner);
            if (thread == null) {
                return 0;
            }
            Object runnable = thread.getClass().getMethod("getRunnable").invoke(thread);
            Field should = runnable.getClass().getDeclaredField(flag);
            should.setAccessible(true);
            return should.getBoolean(runnable) ? 1 : 0;
        } catch (ReflectiveOperationException err) {
            return 0;
        }
    }

    private static HdfsConfiguration conf(Path name, int jnRpc, int nnRpc, int nnHttp, Path root, String id) {
        HdfsConfiguration conf = new HdfsConfiguration(false);
        String dir = name.toAbsolutePath().toString();
        conf.set(DFSConfigKeys.DFS_NAMESERVICES, "lnns");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODES_KEY_PREFIX + ".lnns", "nn1,nn2");
        conf.set(DFSConfigKeys.DFS_HA_NAMENODE_ID_KEY, id);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".lnns.nn1", "127.0.0.1:" + nnRpc);
        conf.set(DFSConfigKeys.DFS_NAMENODE_RPC_ADDRESS_KEY + ".lnns.nn2", "127.0.0.1:" + (nnRpc + 10));
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".lnns.nn1", "127.0.0.1:" + nnHttp);
        conf.set(DFSConfigKeys.DFS_NAMENODE_HTTP_ADDRESS_KEY + ".lnns.nn2", "127.0.0.1:" + (nnHttp + 1));
        conf.set(DFSConfigKeys.DFS_NAMENODE_SHARED_EDITS_DIR_KEY, "qjournal://127.0.0.1:" + jnRpc + "/lnns");
        conf.set("dfs.namenode.edits.journal-plugin.qjournal",
            "org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager");
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY, dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY + ".lnns.nn1", dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_NAME_DIR_KEY + ".lnns.nn2", dir);
        conf.set(DFSConfigKeys.DFS_NAMENODE_EDITS_DIR_KEY, dir);
        conf.set("hadoop.tmp.dir", dir);
        conf.set("hadoop.security.authentication", "simple");
        conf.setBoolean(DFSConfigKeys.DFS_HA_AUTO_FAILOVER_ENABLED_KEY, false);
        conf.set("dfs.namenode.safemode.threshold-pct", "0");
        conf.setInt("dfs.namenode.safemode.extension", 0);
        conf.setInt("dfs.namenode.safemode.min.datanodes", 0);
        conf.setInt("dfs.ha.tail-edits.period", 1);
        conf.setBoolean("dfs.ha.tail-edits.in-progress", true);
        return conf;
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

    private static StateChangeRequestInfo req() {
        return new StateChangeRequestInfo(RequestSource.REQUEST_BY_USER);
    }

    private static org.apache.hadoop.fs.permission.PermissionStatus perm() {
        return new org.apache.hadoop.fs.permission.PermissionStatus(
            "hdfs", "supergroup", new org.apache.hadoop.fs.permission.FsPermission((short) 0755));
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
        throw new IllegalStateException("port " + port + " did not open");
    }
}
