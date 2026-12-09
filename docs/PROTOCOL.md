# Protocol

## Decision

The DataNode speaks Hadoop's wire protocols from the first deployment. The NameNode client protocol and the quorum journal stay a small native protocol until a NameNode exists.

A replacement for one Java DataNode has to register, heartbeat, send block reports, and serve block reads and pipeline writes to the Java processes already in the cluster. Those conversations are `DatanodeProtocol` (Hadoop RPC, protobuf) and `DataTransferProtocol` (a length-prefixed packet stream with protobuf headers). Inventing a private protocol and translating later would not let the process join the cluster.

`ClientProtocol` (`ClientNamenodeProtocol`) and `QJournalProtocol` are different. `hdfs dfs`, `dfsadmin`, and `fsck` call `ClientProtocol`. `hdfs haadmin` calls `HAServiceProtocol`. `hdfs-journalnode` speaks `QJournalProtocol` (Hadoop RPC) on `dfs.journalnode.rpc-address`. The messages in `hdfs-proto::protocol` are a native JSON framing (a big-endian `u32` length and a JSON body) used by the in-process quorum helper. They are not Hadoop IPC.

Authentication for the DataNode is Hadoop `SIMPLE` first. Kerberos is later.

## Pluggable Hadoop version

chip010 runs Hadoop 3.5.0. Proto sources are still chosen at build time. `vendor/VERSION` is `3.5.0` for this cluster.

1. Set `HDFS_HADOOP_VERSION` or write the version as the first non-comment line of `crates/hdfs-proto/vendor/VERSION`. The default is `unset`.
2. Put that release's `.proto` files in `crates/hdfs-proto/vendor/hadoop/<version>/`.
3. `build.rs` runs `prost-build` on `proto/bundle.proto` and, when the directory exists, on every `.proto` in the vendor directory.

Until a version is vendored, `hadoop::HADOOP_PROTOS_VENDORED` is false and the DataNode binary only loads config and exits. It does not pretend to speak RPC.

Files to copy for the DataNode, from the matching tag (paths as in the Hadoop tree):

- `hadoop-hdfs-project/hadoop-hdfs/src/main/proto/DatanodeProtocol.proto`
- `hadoop-hdfs-project/hadoop-hdfs-client/src/main/proto/datatransfer.proto`
- the protos those files import (`hdfs.proto`, and any others the compiler asks for)

Do not vendor a newer tree than the cluster runs. Generated field numbers have to match the Java NameNode.

## What phase 1 must implement on that wire

- Hadoop RPC client: connection header, call id, protobuf payload, `SIMPLE` auth.
- `registerDatanode`, `sendHeartbeat`, `blockReport`, `blockReceivedAndDeleted`.
- Heartbeat response commands (`DNA_*`), including a no-op path while the disk is empty.
- `DataTransferProtocol` read and write: packets, checksums from `dfs.checksum.type`, offsets and lengths as `u64`.
- Stream packets. Do not buffer a whole block.

A directory without `current/VERSION` keeps the `blocks/` and `rbw/` replicas already on disk and reports them. Startup does not delete those files. An empty directory reports no blocks, and the cluster can re-replicate onto it. A directory that already has Java's `current/VERSION` is adopted in place: the process reads `datanodeUuid`, `storageID`, `clusterID`, and `layoutVersion` from that file and `blockpoolID` from each `current/BP-*/current/VERSION`, serves the existing `blk_<id>` and `blk_<id>_<generation>.meta` files, and writes new blocks in that same layout, keeping a new generation stamp in the meta filename. See `crates/hdfs-datanode/src/java_layout.rs`. `HDFS_RS_NEW_DATANODE` is not used for an adopted volume. The process holds `in_use.lock` with `fcntl` `F_SETLK` and deletes `BP-*/current/replicas` on startup and shutdown so a Java restart scans the directory instead of trusting that cache.
