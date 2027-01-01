/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hdfs.qjournal;

// Test-only copy. build() and restartJournalNode() launch the Rust
// JournalNode instead of the in-process Java server. The class is compiled
// ahead of hadoop-hdfs-*-tests.jar so the real TestQuorumJournalManager
// picks it up.

import static org.apache.hadoop.hdfs.qjournal.QJMTestUtil.FAKE_NSINFO;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.List;
import java.util.concurrent.TimeoutException;

import java.util.function.Supplier;

import org.apache.hadoop.util.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hdfs.DFSConfigKeys;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.hadoop.hdfs.qjournal.client.QuorumJournalManager;
import org.apache.hadoop.hdfs.qjournal.server.JournalNode;
import org.apache.hadoop.metrics2.lib.DefaultMetricsSystem;
import org.apache.hadoop.net.NetUtils;

import org.apache.hadoop.thirdparty.com.google.common.base.Joiner;
import org.apache.hadoop.test.GenericTestUtils;

public final class MiniJournalCluster implements Closeable {

  public static final String CLUSTER_WAITACTIVE_URI = "waitactive";
  public static class Builder {
    private String baseDir;
    private int numJournalNodes = 3;
    private boolean format = true;
    private final Configuration conf;
    private int[] httpPorts = null;
    private int[] rpcPorts = null;

    static {
      DefaultMetricsSystem.setMiniClusterMode(true);
    }
    
    public Builder(Configuration conf) {
      this.conf = conf;
    }

    public Builder(Configuration conf, File baseDir) {
      this.conf = conf;
      baseDir(baseDir.toString());
    }

    public Builder baseDir(String d) {
      this.baseDir = d;
      return this;
    }
    
    public Builder numJournalNodes(int n) {
      this.numJournalNodes = n;
      return this;
    }

    public Builder format(boolean f) {
      this.format = f;
      return this;
    }

    public Builder setHttpPorts(int... ports) {
      this.httpPorts = ports;
      return this;
    }

    public Builder setRpcPorts(int... ports) {
      this.rpcPorts = ports;
      return this;
    }

    public MiniJournalCluster build() throws IOException {
      return new MiniJournalCluster(this);
    }
  }

  private static final class JNInfo {
    private JournalNode node;
    private final InetSocketAddress ipcAddr;
    private final String httpServerURI;

    private JNInfo(JournalNode node) {
      this.node = node;
      this.ipcAddr = node.getBoundIpcAddress();
      this.httpServerURI = node.getHttpServerURI();
    }
  }

  private static final Logger LOG =
      LoggerFactory.getLogger(MiniJournalCluster.class);
  private final File baseDir;
  private final JNInfo[] nodes;
  private final java.nio.file.Path failpointFile;
  private final boolean failpointArmed;
  private volatile boolean stopWatcher;
  
  private MiniJournalCluster(Builder b) throws IOException {

    if (b.httpPorts != null && b.httpPorts.length != b.numJournalNodes) {
      throw new IllegalArgumentException(
          "Num of http ports (" + b.httpPorts.length + ") should match num of JournalNodes ("
              + b.numJournalNodes + ")");
    }

    if (b.rpcPorts != null && b.rpcPorts.length != b.numJournalNodes) {
      throw new IllegalArgumentException(
          "Num of rpc ports (" + b.rpcPorts.length + ") should match num of JournalNodes ("
              + b.numJournalNodes + ")");
    }

    LOG.info("Starting MiniJournalCluster with " +
        b.numJournalNodes + " journal nodes");
    
    if (b.baseDir != null) {
      this.baseDir = new File(b.baseDir);
    } else {
      this.baseDir = new File(MiniDFSCluster.getBaseDirectory());
    }

    nodes = new JNInfo[b.numJournalNodes];
    this.baseDir.mkdirs();
    this.failpointFile = new File(baseDir, "rust-failpoint").toPath();
    this.failpointArmed = !"off".equals(System.getenv("HDFS_RS_JN_FAILPOINT_MODE"));
    if (failpointArmed) {
      java.nio.file.Files.writeString(failpointFile, "");
      Thread watcher = new Thread(this::watchInjector, "rust-failpoint");
      watcher.setDaemon(true);
      watcher.start();
    }

    for (int i = 0; i < b.numJournalNodes; i++) {
      if (b.format) {
        File dir = getStorageDir(i);
        LOG.debug("Fully deleting JN directory " + dir);
        FileUtil.fullyDelete(dir);
      }
      JournalNode jn = new RustJournalNode(failpointArmed ? failpointFile : null);
      jn.setConf(createConfForNode(b, i));
      jn.start();
      nodes[i] = new JNInfo(jn);
    }
  }

  /**
   * Set up the given Configuration object to point to the set of JournalNodes 
   * in this cluster.
   */
  public URI getQuorumJournalURI(String jid) {
    List<String> addrs = Lists.newArrayList();
    for (JNInfo info : nodes) {
      addrs.add("127.0.0.1:" + info.ipcAddr.getPort());
    }
    String addrsVal = Joiner.on(";").join(addrs);
    LOG.debug("Setting logger addresses to: " + addrsVal);
    try {
      return new URI("qjournal://" + addrsVal + "/" + jid);
    } catch (URISyntaxException e) {
      throw new AssertionError(e);
    }
  }

  /**
   * Start the JournalNodes in the cluster.
   */
  public void start() throws IOException {
    for (JNInfo info : nodes) {
      info.node.start();
    }
  }

  /**
   * Shutdown all of the JournalNodes in the cluster.
   * @throws IOException if one or more nodes failed to stop
   */
  public void shutdown() throws IOException {
    stopWatcher = true;
    boolean failed = false;
    for (JNInfo info : nodes) {
      try {
        info.node.stopAndJoin(0);
      } catch (Exception e) {
        failed = true;
        LOG.warn("Unable to stop journal node " + info.node, e);
      }
    }
    if (failed) {
      throw new IOException("Unable to shut down. Check log for details");
    }
  }

  private Configuration createConfForNode(Builder b, int idx) {
    Configuration conf = new Configuration(b.conf);
    File logDir = getStorageDir(idx);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_EDITS_DIR_KEY, logDir.toString());
    int httpPort = b.httpPorts != null ? b.httpPorts[idx] : 0;
    int rpcPort = b.rpcPorts != null ? b.rpcPorts[idx] : 0;
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_RPC_ADDRESS_KEY, "localhost:" + rpcPort);
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_HTTP_ADDRESS_KEY, "localhost:" + httpPort);
    return conf;
  }

  public File getStorageDir(int idx) {
    return new File(baseDir, "journalnode-" + idx).getAbsoluteFile();
  }
  
  public File getJournalDir(int idx, String jid) {
    return new File(getStorageDir(idx), jid);
  }
  
  public File getCurrentDir(int idx, String jid) {
    return new File(getJournalDir(idx, jid), "current");
  }
  
  public File getPreviousDir(int idx, String jid) {
    return new File(getJournalDir(idx, jid), "previous");
  }

  public JournalNode getJournalNode(int i) {
    return nodes[i].node;
  }

  public String getJournalNodeIpcAddress(int i) {
    return nodes[i].ipcAddr.toString();
  }

  public void restartJournalNode(int i) throws InterruptedException, IOException {
    JNInfo info = nodes[i];
    JournalNode jn = info.node;
    Configuration conf = new Configuration(jn.getConf());
    if (jn.isStarted()) {
      jn.stopAndJoin(0);
    }
    
    conf.set(DFSConfigKeys.DFS_JOURNALNODE_RPC_ADDRESS_KEY,
        NetUtils.getHostPortString(info.ipcAddr));

    final String uri = info.httpServerURI;
    if (uri.startsWith("http://")) {
      conf.set(DFSConfigKeys.DFS_JOURNALNODE_HTTP_ADDRESS_KEY,
          uri.substring(("http://".length())));
    } else if (info.httpServerURI.startsWith("https://")) {
      conf.set(DFSConfigKeys.DFS_JOURNALNODE_HTTPS_ADDRESS_KEY,
          uri.substring(("https://".length())));
    }

    JournalNode newJN = new RustJournalNode(failpointArmed ? failpointFile : null);
    newJN.setConf(conf);
    newJN.start();
    info.node = newJN;
  }

  public int getQuorumSize() {
    return nodes.length / 2 + 1;
  }

  public int getNumNodes() {
    return nodes.length;
  }

  /**
   * Wait until all the journalnodes start.
   */
  public void waitActive() throws IOException {
    for (int i = 0; i < nodes.length; i++) {
      final int index = i;
      try {
        GenericTestUtils.waitFor(new Supplier<Boolean>() {
          // wait until all JN's IPC server is running
          @Override public Boolean get() {
            try {
              QuorumJournalManager qjm =
                  new QuorumJournalManager(nodes[index].node.getConf(),
                      getQuorumJournalURI(CLUSTER_WAITACTIVE_URI), FAKE_NSINFO);
              qjm.hasSomeData();
              qjm.close();
            } catch (IOException e) {
              // Exception from IPC call, likely due to server not ready yet.
              return false;
            }
            return true;
          }
        }, 50, 3000);
      } catch (TimeoutException e) {
        throw new AssertionError("Time out while waiting for journal node " + index +
            " to start.");
      } catch (InterruptedException ite) {
        LOG.warn("Thread interrupted when waiting for node start", ite);
      }
    }
  }

  public void setNamenodeSharedEditsConf(String jid) {
    URI quorumJournalURI = getQuorumJournalURI(jid);
    for (int i = 0; i < nodes.length; i++) {
      nodes[i].node.getConf().set(DFSConfigKeys
          .DFS_NAMENODE_SHARED_EDITS_DIR_KEY, quorumJournalURI.toString());
    }
  }

  /**
   * While the test's JournalFaultInjector mock is stubbed to throw from
   * beforePersistPaxosData, tell every Rust JournalNode to fail after
   * syncLog and before the paxos write. Journal.java line 975.
   */
  private void watchInjector() {
    while (!stopWatcher) {
      String armed = "";
      try {
        Object injector = org.apache.hadoop.hdfs.qjournal.server.JournalFaultInjector.instance;
        Class<?> mockito = Class.forName("org.mockito.Mockito");
        Object details = mockito.getMethod("mockingDetails", Object.class).invoke(null, injector);
        boolean isMock = (Boolean) details.getClass().getMethod("isMock").invoke(details);
        if (isMock) {
          java.util.Collection<?> stubbings =
              (java.util.Collection<?>) details.getClass().getMethod("getStubbings").invoke(details);
          for (Object stub : stubbings) {
            Object invocation = stub.getClass().getMethod("getInvocation").invoke(stub);
            java.lang.reflect.Method method =
                (java.lang.reflect.Method) invocation.getClass().getMethod("getMethod").invoke(invocation);
            if ("beforePersistPaxosData".equals(method.getName())) {
              armed = "before-persist-paxos";
            }
          }
        }
      } catch (ReflectiveOperationException ignored) {
        armed = "";
      }
      try {
        java.nio.file.Path tmp = failpointFile.resolveSibling("rust-failpoint.tmp");
        java.nio.file.Files.writeString(tmp, armed);
        try {
          java.nio.file.Files.move(tmp, failpointFile,
              java.nio.file.StandardCopyOption.REPLACE_EXISTING,
              java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        } catch (java.nio.file.AtomicMoveNotSupportedException fallback) {
          java.nio.file.Files.move(tmp, failpointFile,
              java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
      } catch (java.io.IOException ignored) {
        // The next pass rewrites the file.
      }
      try {
        Thread.sleep(2);
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  /**
   * JournalNode whose IPC and HTTP ports are the external Rust process.
   */
  static final class RustJournalNode extends org.apache.hadoop.hdfs.qjournal.server.JournalNode {
    private final java.nio.file.Path failpointFile;
    private Process process;
    private java.net.InetSocketAddress ipc;
    private String httpUri = "http://127.0.0.1:0";

    RustJournalNode(java.nio.file.Path failpointFile) {
      this.failpointFile = failpointFile;
    }

    @Override
    public void start() throws java.io.IOException {
      org.apache.hadoop.conf.Configuration conf = getConf();
      String edits = conf.get(org.apache.hadoop.hdfs.DFSConfigKeys.DFS_JOURNALNODE_EDITS_DIR_KEY);
      String[] ports = bindPair(
          conf.get(org.apache.hadoop.hdfs.DFSConfigKeys.DFS_JOURNALNODE_RPC_ADDRESS_KEY),
          conf.get(org.apache.hadoop.hdfs.DFSConfigKeys.DFS_JOURNALNODE_HTTP_ADDRESS_KEY));
      String rpc = ports[0];
      String http = ports[1];
      conf.set(org.apache.hadoop.hdfs.DFSConfigKeys.DFS_JOURNALNODE_RPC_ADDRESS_KEY, rpc);
      conf.set(org.apache.hadoop.hdfs.DFSConfigKeys.DFS_JOURNALNODE_HTTP_ADDRESS_KEY, http);
      this.ipc = org.apache.hadoop.net.NetUtils.createSocketAddr(rpc);
      this.httpUri = "http://" + http;
      java.nio.file.Path cfg = java.nio.file.Path.of(edits, "rust-journalnode.json");
      java.nio.file.Files.createDirectories(cfg.getParent());
      String json = "{\"dfs.journalnode.edits.dir\":\"" + edits
          + "\",\"dfs.journalnode.rpc-address\":\"" + rpc
          + "\",\"dfs.journalnode.http-address\":\"" + http + "\"}\n";
      java.nio.file.Files.writeString(cfg, json);
      java.nio.file.Path log = cfg.getParent().resolve("rust-journalnode.log");
      if (!java.nio.file.Files.exists(log)) {
        java.nio.file.Files.createFile(log);
      }
      String bin = System.getenv("HDFS_RS_JOURNALNODE");
      if (bin == null || bin.isEmpty()) {
        throw new java.io.IOException("HDFS_RS_JOURNALNODE is not set");
      }
      ProcessBuilder builder = new ProcessBuilder(bin, "--config", cfg.toString(), "--no-drop-in")
          .redirectErrorStream(true)
          .redirectOutput(ProcessBuilder.Redirect.appendTo(cfg.getParent().resolve("rust-journalnode.log").toFile()));
      if (failpointFile != null) {
        builder.environment().put("HDFS_RS_JN_FAILPOINT", failpointFile.toString());
      }
      process = builder.start();
      long deadline = System.currentTimeMillis() + 20000;
      while (System.currentTimeMillis() < deadline) {
        try (java.net.Socket socket = new java.net.Socket()) {
          socket.connect(ipc, 200);
          return;
        } catch (java.io.IOException ignored) {
          if (!process.isAlive()) {
            throw new java.io.IOException("rust journalnode exited");
          }
          try {
            Thread.sleep(50);
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new java.io.IOException(interrupted);
          }
        }
      }
      throw new java.io.IOException("rust journalnode did not listen on " + rpc);
    }

    private static int configuredPort(String address) {
      if (address != null && address.contains(":")) {
        return Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
      }
      return 0;
    }

    /**
     * Pick the RPC and HTTP ports together. Choosing them one at a time closed
     * the first probe socket before the second probe opened, so the kernel could
     * hand out the same ephemeral port twice. The JournalNode then failed with
     * "cannot bind ... Address already in use" and the test saw
     * "rust journalnode exited". Holding the RPC probe open while the HTTP probe
     * binds keeps the two ports distinct.
     */
    private static String[] bindPair(String rpcAddress, String httpAddress)
        throws java.io.IOException {
      String host = "127.0.0.1";
      int rpcPort = configuredPort(rpcAddress);
      int httpPort = configuredPort(httpAddress);
      java.net.ServerSocket rpcProbe = null;
      java.net.ServerSocket httpProbe = null;
      try {
        if (rpcPort == 0) {
          rpcProbe = new java.net.ServerSocket(0);
          rpcPort = rpcProbe.getLocalPort();
        }
        if (httpPort == 0) {
          httpProbe = new java.net.ServerSocket(0);
          httpPort = httpProbe.getLocalPort();
        }
      } finally {
        if (rpcProbe != null) {
          rpcProbe.close();
        }
        if (httpProbe != null) {
          httpProbe.close();
        }
      }
      return new String[] {host + ":" + rpcPort, host + ":" + httpPort};
    }

    @Override
    public void stop(int secs) {
      if (process != null) {
        process.destroyForcibly();
        try {
          process.waitFor();
        } catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
        }
      }
    }

    @Override
    public void stopAndJoin(int secs) {
      stop(secs);
    }

    @Override
    public boolean isStarted() {
      return process != null && process.isAlive();
    }

    @Override
    public java.net.InetSocketAddress getBoundIpcAddress() {
      return ipc;
    }

    @Override
    public String getHttpServerURI() {
      return httpUri;
    }
  }

  @Override
  public void close() throws IOException {
    this.shutdown();
  }

}
