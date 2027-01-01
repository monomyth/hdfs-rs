# hdfs-rs

hdfs-rs is a Rust implementation of HDFS for a cluster that already runs Apache Hadoop 3.5.0. The wire protocols and the on-disk layout follow that release.

The license is the Apache License, Version 2.0. [NOTICE](NOTICE) credits Apache Hadoop and says this is not an Apache Software Foundation project. [LICENSE](LICENSE) is the license text.

The Hadoop tree this code is checked against is release 3.5.0, commit `dbcc7cd797100e6b32cd84f85b53a5193a5f9af0`, recorded in `crates/hdfs-journalnode/verify/hadoop-3.5.0/PIN`. The vendored protocol buffers are the same release (`crates/hdfs-proto/vendor/VERSION`).

This page describes what the repository implements on `main`. It is not a claim about which processes a live cluster is running today. [LIMITS.md](LIMITS.md) lists the remaining limitations.

## What is converted to Rust

These Hadoop HDFS pieces have a Rust implementation in this repository.

| Piece | Binary | What it does |
| --- | --- | --- |
| NameNode | `hdfs-namenode` | High-availability NameNode, standby checkpoint, client and DataNode RPC, web UI, metrics |
| DataNode | `hdfs-datanode` | Register, heartbeat, block reports, reads, pipeline writes, Java data directory, web UI, metrics |
| JournalNode | `hdfs-journalnode` | Quorum journal protocol, edit-log storage in the Hadoop 3.5.0 layout, web UI, `/jmx`, and `/prom` |
| Failover controller | `hdfs-zkfc` | ZooKeeper election, health checks, fencing, and `ZKFCProtocol` |
| HttpFS | `hdfs-httpfs` | Separate HTTP and HTTPS gateway that serves `/webhdfs/v1` through the client library |
| Key Management Server | `hdfs-kms` | Key management REST API and encrypted keystore for encryption zones |
| Client library | (library) | Hadoop 3.5.0 NameNode and HA calls used by the `hdfs` command |
| Command line | `hdfs` | A subset of Hadoop's `hdfs` command, plus the server entry points |
| Configuration | (library) | Hadoop XML and JSON, same property names |
| Protocol types | (library) | Block ids, errors, file checksums, and Hadoop 3.5.0 protocol buffers |
| Erasure coding | (library) | Reed-Solomon and XOR codecs and erasure-coding policies |

`hdfs datanode`, `hdfs journalnode`, and `hdfs zkfc` start the same long-running servers. `hdfs namenode` only loads configuration and exits. The NameNode that listens is `hdfs-namenode`.

### NameNode

Without extra flags, `hdfs-namenode` loads configuration and exits. It does not listen.

`--standby` reads the journals and writes one `fsimage_<txid>`. `--standby --follow` keeps tailing `dfs.namenode.shared.edits.dir` (a `qjournal://` address), writes later images under `dfs.namenode.name.dir`, and answers the failover controller with `monitorHealth`, `getServiceStatus`, and `transitionToStandby`. That read-only process refuses `transitionToActive`. Its HTTP port returns a small JSON status document. After a save it can upload the image to the other NameNodes. HTTP 409 means the peer already has this transaction or a newer one. HTTP 417 means the peer is not active.

Without `--standby`, and with either `qjournal://` shared edits or `--journal` directories, the process starts as standby, tails the journals, and can become active on `transitionToActive`. Promotion recovers unclosed journal segments, takes a new journal epoch, and opens a writer. While it is active it serves client and DataNode RPC, writes edits to the journals, and can roll the edit log.

The HA HTTP address (`dfs.namenode.http-address`, default port 9870) serves:

- `/` and `/dfshealth.html` — overview
- `/explorer.html` — read-only file browser
- `/jmx` — Hadoop JSON metrics
- `/prom` and `/metrics` — Prometheus text
- `/conf`, `/startupProgress`, `/isActive`, `/topology`, `/fsck`, `/stacks`, `/logs`
- `/logLevel` — read-only
- `/webhdfs/v1` — read operations (`GETFILESTATUS`, `LISTSTATUS`, `GETCONTENTSUMMARY`, `GETBLOCKLOCATIONS`, `OPEN`, `GETFILECHECKSUM`) and write operations (`MKDIRS`, `RENAME`, `DELETE`, `SETREPLICATION`, `SETPERMISSION`, `SETOWNER`, and `CREATE` redirect)

Client and DataNode methods on the RPC port include `getServerDefaults`, `getFileInfo`, `getListing`, `getBlockLocations`, `getFsStats`, `getContentSummary`, `listCorruptFileBlocks`, `setReplication`, `setPermission`, `setOwner`, `mkdirs`, `rename`, `rename2`, `delete`, `create`, `append`, `truncate` (block-boundary and mid-block, including copy-on-truncate for snapshots), `concat`, `addBlock`, `getAdditionalDatanode`, `updateBlockForPipeline`, `updatePipeline`, `complete`, `abandonBlock`, `fsync`, `renewLease`, `recoverLease`, `commitBlockSynchronization`, `registerDatanode`, `sendHeartbeat`, `blockReport`, `blockReceivedAndDeleted`, `versionRequest`, `getDatanodeReport`, `refreshNodes`, `setSafeMode`, `saveNamespace`, `rollEdits`, `rollEditLog`, `getHAServiceState`, `setQuota`, and `getQuotaUsage`. High-availability methods include `getServiceStatus`, `monitorHealth`, `transitionToActive`, `transitionToStandby`, and `transitionToObserver`.

The checkpoint can load and save uncompressed Hadoop 3.5.0 images. Replay applies the common namespace edits, including permissions, owner, quotas, storage-type quotas, cache pools, cache directives, concat, append, truncate, storage policy, snapshots, access-control lists, extended attributes, and erasure coding. Images that contain access-control lists, extended attributes, snapshots, delegation-token records, or erasure-coded files can be loaded and written back. See [What is not implemented](#what-is-not-implemented-inside-the-converted-hdfs-components) for the edits and image sections that still stop a checkpoint.

### Filesystem features

- Snapshots: create, delete, and rename snapshots. A file or directory that a snapshot refers to can be renamed; the image keeps the `INODE_REFERENCE` records needed to read the snapshot.
- Trash: `fs.trash.interval` (minutes, default 0) enables trash. `hdfs dfs -rm` then moves deleted paths to trash unless `-skipTrash` is given. The active NameNode removes expired trash.
- Storage policies: eight built-in policies, managed with `hdfs storagepolicies` or WebHDFS. The NameNode returns both namespace and storage-type quotas in content summaries.
- Encryption zones: `hdfs crypto` creates and manages encryption zones. The client encrypts and decrypts file contents with AES-CTR and gets keys from the key management server named by `hadoop.security.key.provider.path`.
- Observer reads: after `hdfs haadmin -transitionToObserver`, an observer NameNode serves reads. With `dfs.namenode.state.context.enabled=true`, coordinated reads wait until the observer has applied the client's state. The Rust client reads from an observer when `dfs.client.failover.proxy.provider.<nameservice>` is `org.apache.hadoop.hdfs.server.namenode.ha.ObserverReadProxyProvider`.
- Erasure coding: the five built-in Hadoop 3.5.0 policies are present, and only `RS-6-3-1024k` is enabled by default. `hdfs ec` manages policies. The client writes and reads striped files and reconstructs data during a read when some DataNodes are unavailable. The NameNode asks DataNodes to rebuild missing striped blocks.
- Checksums: `hdfs dfs -checksum`, NameNode/DataNode WebHDFS, and HttpFS use the shared file checksum code in `crates/hdfs-proto/src/file_checksum.rs`. See [verify/file-checksum](verify/file-checksum/README.md).

### DataNode

The DataNode registers with each configured NameNode, sends heartbeats and block reports, and serves block reads, pipeline writes, and block checksums. Packet bodies are streamed. Fresh data directories and existing Java directories (`current/VERSION`) use the Hadoop 3.5.0 on-disk layout (`current/VERSION`, `current/BP-*/current/VERSION`, `finalized/subdirN/subdirN/blk_<id>`, `.meta`, `rbw/`, `tmp/`) by default, so a Rust DataNode can be stopped and replaced in place by a Java 3.5.0 DataNode. Existing legacy native directories (`dnid`, `blocks/`, or `rbw/` without `current/VERSION`) stay on the legacy native layout without migrating live data.

Heartbeat commands that this process carries out: transfer a block to another DataNode, delete an invalidated block, recover a replica, reconstruct a missing erasure-coded block, update block-access keys, set balancer bandwidth, re-register, and shut down. The inter-DataNode port answers `getReplicaVisibleLength`, `initReplicaRecovery`, and `updateReplicaUnderRecovery`.

The HTTP address (`dfs.datanode.http.address`) serves `/` and `/datanode.html`, `/jmx` (including `DirectoryScanner` and volume health), `/prom`, `/metrics`, `/conf`, `/stacks`, `/logs`, and a read-only `/logLevel` page. A periodic directory scanner (`dfs.datanode.directoryscan.interval`, default 21600 s) reconciles on-disk blocks against the in-memory block map and checks volume health without automatically deleting block files.

Set `HDFS_RS_DATANODE_UUID` to the Java `datanodeUuid` when the transfer address is already known to the NameNode. A new identifier at that address makes the NameNode drop the old replicas. `HDFS_RS_NEW_DATANODE=1` is only for an address that is not already a DataNode.

### JournalNode

`hdfs-journalnode` binds `dfs.journalnode.rpc-address` and serves Hadoop 3.5.0 `QJournalProtocol`: format, epoch, journal writes, heartbeats, segment start and finalize, purge, manifests, journaled edits, and recovery. Its HTTP port serves `GET /getJournal` for NameNode recovery alongside `/` and `/journalnode.html` (status UI), `/jmx` (`JournalNodeInfo`, `Journal-<jid>`, `JvmMetrics`), `/prom`, and `/metrics`. Edit files use the Hadoop 3.5.0 layout.

### Failover controller

`hdfs-zkfc` is the Hadoop 3.5.0 ZooKeeper failover controller for one NameNode. It joins the same election Java uses (`ActiveStandbyElectorLock` and `ActiveBreadCrumb`), checks NameNode health, fences the previous active with a graceful standby transition or with `sshfence` / `shell`, promises a higher journal epoch, and calls `transitionToActive`. It listens on `dfs.ha.zkfc.port` and serves `cedeActive` and `gracefulFailover` to `dfs.cluster.administrators` and the controller's own login user. Details are in [docs/ZKFC.md](docs/ZKFC.md).

The parent ZooKeeper path must already exist. This process does not run `hdfs zkfc -formatZK`. [deploy/README.md](deploy/README.md) has the unit file. Installing that unit is a separate operations step from landing the code.

### HttpFS and key management

`hdfs-httpfs --config-dir <dir>` reads `core-site.xml`, `hdfs-site.xml`, and `httpfs-site.xml`. Without `--config-dir` it uses `HTTPFS_CONFIG` or `HADOOP_CONF_DIR`. It listens on port 14000 by default and serves `/webhdfs/v1` and `/jmx`. It transfers file data itself, using its own upload URLs for the two-step create and append requests. It supports simple authentication, signed `hadoop.auth` cookies, proxy users (`doas`), read-only access mode, and optional HTTPS.

`hdfs-kms serve --bind <host:port> --keystore <file> --password-file <file>` starts the key management server at `/kms/v1/`. The default bind address is `0.0.0.0:9600`. Optional `--acls-xml` reads Hadoop `kms-acls.xml`; `--tls-cert` and `--tls-key` enable HTTPS. Keys can be imported from a JSON export or from a Hadoop Java keystore. See [docs/CONFIG.md](docs/CONFIG.md).

### Client and configuration

The Rust `hdfs` command accepts:

- `hdfs namenode -format [-clusterid <id>] [-force] [-nonInteractive]`, `-metadataVersion`
- `hdfs dfs` implements the Hadoop 3.5.0 verbs backed by current RPCs, including globbing, `-ls` sort flags, `-df`, `-put`/`-get` with multiple sources, `-getmerge`, `-find`, `-text`, `-checksum`, `-truncate`, `-concat`, `-setrep`, `-touch`, `-expunge`, snapshot commands, ACLs, extended attributes, `-help`, and `-usage`. See [LIMITS.md](LIMITS.md) for verbs and flags that are still missing.
- `hdfs lsSnapshottableDir` and `hdfs snapshotDiff <snapshotDir> <from> <to>`
- `hdfs storagepolicies -listPolicies`, `-getStoragePolicy`, `-setStoragePolicy`, `-unsetStoragePolicy`, `-satisfyStoragePolicy`
- `hdfs ec -listPolicies`, `-listCodecs`, `-enablePolicy`, `-disablePolicy`, `-removePolicy`, `-setPolicy`, `-getPolicy`, `-unsetPolicy`, `-verifyClusterSetup`
- `hdfs crypto -createZone`, `-listZones`, `-getFileEncryptionInfo`, `-provisionTrash`, `-reencryptZone`
- `hdfs dfsadmin -report [-live|-dead|-decommissioning|-enteringmaintenance|-inmaintenance]`, `-safemode get|enter|leave|wait|forceExit`, `-saveNamespace`, `-refreshNodes`, `-printTopology`, `-rollEdits`, `-setQuota`, `-clrQuota`, `-setSpaceQuota`, `-clrSpaceQuota`
- `hdfs fsck` with `-files`, `-blocks`, `-locations`, `-racks`, `-replicaDetails`, `-maintenance`, `-includeSnapshots`, `-openforwrite`, `-list-corruptfileblocks`, `-blockId`, `-showprogress`, `-delete`, and `-move`
- `hdfs haadmin -getAllServiceState`, `-getServiceState`, `-checkHealth`, `-transitionToActive`, `-transitionToStandby`, `-transitionToObserver`, `-failover`, `-ns`, `--forcemanual`, `--forceactive`, `--forcefence`
- `hdfs dfsadmin -setBalancerBandwidth`, `-getBalancerBandwidth`
- `hdfs balancer`
- `hdfs fetchdt [--renewer <name>] [--cancel|--renew|--print] <tokenfile>`
- `hdfs version`
- `hdfs getconf -namenodes|-secondaryNameNodes|-backupNodes|-journalNodes|-includeFile|-excludeFile|-nnRpcAddresses|-confKey <key>`
- `hdfs groups [username ...]`
- `hdfs jmxget [-server host] [-port http_port] [-service NameNode|DataNode|JournalNode] [-url http://host:port/jmx]`
- `hdfs oiv -i <fsimage> [-o <file>] [-p XML|Delimited|FileDistribution]`
- `hdfs oev -i <edits> [-o <file>] [-p xml|stats]`
- `hdfs config convert` from Hadoop XML to JSON

Hadoop 3.5.0 Java clients can also talk to these servers. The parity gate runs that Java client against the Rust NameNode.

Configuration loading is described in [docs/CONFIG.md](docs/CONFIG.md). Protocol notes are in [docs/PROTOCOL.md](docs/PROTOCOL.md).

## What is not converted from the original Hadoop stack

These pieces stay outside this repository. A cluster that uses hdfs-rs still needs the original software for them, or a later project.

| Piece | Status |
| --- | --- |
| Apache ZooKeeper | Still the Java ZooKeeper server. A Rust ZooKeeper is planned as a separate `zookeeper-rs` repository. `hdfs-zkfc` is a ZooKeeper client, not a ZooKeeper server. |
| YARN | Not in this repository. |
| MapReduce | Not in this repository. |
| HDFS Router-Based Federation | Not in this repository. |
| NFS Gateway | Not in this repository. |
| Mover | Not in this repository. |
| Secondary NameNode | Not in this repository. Checkpointing here is the HA standby path. |
| Hadoop `hdfs` command | The full Hadoop 3.5.0 client is still Java. Operators can keep using that client against hdfs-rs. The Rust `hdfs` command covers only the subset listed above. |

This repository is an HDFS server and a small client. It is not a Hadoop distribution.

## What is not implemented inside the converted HDFS components

Each item below was checked against the current source on `main`.

### NameNode

- `hdfs-namenode` with no flags, and `hdfs namenode`, do not serve RPC.
- `--standby --follow` never becomes active. Its HTTP port is a JSON status page, not `dfshealth.html`.
- `hdfs namenode -format` writes Hadoop 3.5.0 `current/VERSION` (`layoutVersion=-67`), `seen_txid`, and `fsimage_0000000000000000000`; it does not format ZooKeeper or remote JournalNodes.
- Edit replay refuses opcodes it does not apply, and the checkpoint then leaves the previous image in place (`crates/hdfs-namenode/src/edits.rs`).
- Image load refuses `INODE_SUB`, `INODE_DIR_SUB`, `INODE_REFERENCE_SUB`, and `EXTENDED_ACL` sections, unknown sections, and compressed images (`crates/hdfs-namenode/src/fsimage.rs`).
- Erasure-coding policies are read and changed through RPC and `hdfs ec`. WebHDFS and HttpFS do not provide the full set of erasure-coding operations; see [LIMITS.md](LIMITS.md#webhdfs).
- Block tokens appear in located blocks only when `dfs.block.access.token.enable=true`.
- Authentication is Hadoop `SIMPLE` or PQE. Kerberos is not implemented. When `hadoop.security.authentication=pqe`, `getDelegationToken`, `renewDelegationToken`, and `cancelDelegationToken` issue and verify ML-DSA-87 + HMAC-SHA-512 tokens only. Classical HMAC-SHA1, MD5, RSA, ECDSA, and unsigned tokens are rejected. `hdfs fetchdt` writes a JSON PQE token file.
- Safe-mode tip strings and striped safe-block counts are not implemented (`crates/hdfs-namenode/src/blockmap.rs`). `dfs.namenode.safemode.min.datanodes` is enforced alongside the block threshold.
- Edit-log retention (`dfs.namenode.retention.purge`, `dfs.namenode.num.extra.edits.retained`, `dfs.namenode.max.extra.edits.segments.retained`) purges local finalized edits on the standby after checkpointing and purges QJM segments from the active NameNode on checkpoint upload; the read-only standby never calls QJM `newEpoch`.
- Log-level changes from the UI are refused. WebHDFS `CREATE` redirects (`307 Temporary Redirect` / `noredirect=true`) to a live DataNode HTTP address.

### DataNode

- Authentication is Hadoop `SIMPLE` or PQE. Kerberos is not implemented (`crates/hdfs-datanode/src/rpc.rs`).
- Block tokens and encrypted data transfer are off by default. They are enabled with `dfs.block.access.token.enable` and `dfs.encrypt.data.transfer`; see [docs/CONFIG.md](docs/CONFIG.md).
- Short-circuit local reads use `dfs.client.read.shortcircuit` and `dfs.domain.socket.path`. The DataNode serves `getBlockLocalPathInfo` and the domain-socket ops `REQUEST_SHORT_CIRCUIT_SHM`, `REQUEST_SHORT_CIRCUIT_FDS`, and `RELEASE_SHORT_CIRCUIT_FDS`.
- Data-transfer operations other than write, read, transfer, block checksum, striped block-group checksum, balancer block copy and replace, and the short-circuit ops return "op is not implemented".
- Heartbeat commands for finalize and block id are noted and not executed (`crates/hdfs-datanode/src/commands.rs`).
- There is no disk balancer or interactive volume-failure admin UI beyond `/jmx` (`DirectoryScanner` / `VolumeFailures`) and `/prom`.
- `previous/` is left untouched. This is not Hadoop's DataNode upgrade rollback (`crates/hdfs-datanode/src/java_layout.rs`).
- `JvmMetrics.MemHeapUsedM` is resident memory reported in MiB. `GcCount` and `GcTimeMillis` are 0.

### JournalNode

- Layout upgrade, finalize, and pre-upgrade are refused. `canRollBack` returns false.
- `doRollback` succeeds only when `previous/` is absent. If `previous/` exists, the call returns an error and leaves the disk unchanged (`crates/hdfs-journalnode/src/service.rs`).
- Authentication is Hadoop `SIMPLE` or PQE. Kerberos is not implemented.

### Failover controller

- The controller does not format ZooKeeper.
- ZooKeeper TLS is refused. If `hadoop.zk.ssl.enabled` or `dfs.ha.zkfc.client.ssl.enabled` is true, the process exits before connecting (`crates/hdfs-zkfc/src/config.rs`).
- Kerberos is not implemented. The failover controller supports Hadoop `SIMPLE` and PQE for `ZKFCProtocol`.
- `hdfs haadmin -failover` delegates to ZKFC `gracefulFailover` when `dfs.ha.automatic-failover.enabled` is true, and performs manual standby/active transitions otherwise.

### Rust `hdfs` command

- `hdfs fsck -storagepolicies`, `-ec`, `-upgradedomains`, and `-replicate` are refused.
- Some `dfs` flags are missing, including `-ls -e`, `-count -e`, and `-count -t`. See [LIMITS.md](LIMITS.md#client).
- `dfs`, `dfsadmin`, `fsck`, and `haadmin` need a NameNode address in the loaded config. With no address they exit non-zero and do not open a socket.

## Build

Rust 1.89 or newer (`rust-version` in `Cargo.toml`). The toolchain file tracks stable.

```sh
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

Continuous integration builds the same four Linux targets:

- `x86_64-unknown-linux-gnu`
- `aarch64-unknown-linux-gnu`
- `armv7-unknown-linux-gnueabihf`
- `i686-unknown-linux-gnu`

```sh
rustup target add armv7-unknown-linux-gnueabihf aarch64-unknown-linux-gnu i686-unknown-linux-gnu
cargo install cargo-zigbuild
cargo zigbuild --workspace --target armv7-unknown-linux-gnueabihf
cargo zigbuild --workspace --target aarch64-unknown-linux-gnu
cargo zigbuild --workspace --target i686-unknown-linux-gnu
```

Block ids are 64-bit integers (`BlockId` in `crates/hdfs-proto/src/ids.rs`). Keep the DataNode streaming. A small board does not have room for a whole block in memory.

## Run

`examples/hdfs.json`, `examples/core-site.xml`, and `examples/hdfs-site.xml` are localhost samples. They are not a live cluster.

```sh
cargo run -p hdfs-datanode -- --config examples/hdfs.json
cargo run -p hdfs-cli -- datanode --config examples/hdfs.json
cargo run -p hdfs-cli -- dfs -ls /
cargo run -p hdfs-cli -- config convert \
  --core-site examples/core-site.xml \
  --hdfs-site examples/hdfs-site.xml \
  --out /tmp/hdfs.json
```

`hdfs-journalnode` binds `dfs.journalnode.rpc-address`. `hdfs-namenode --standby --follow` is the long-lived read-only standby. `hdfs-namenode` with `qjournal://` shared edits, or with `--journal` directories, is the HA NameNode that can become active. `hdfs-zkfc` is the failover controller. Configuration, including Hadoop XML, is described in [docs/CONFIG.md](docs/CONFIG.md).

Server binaries are `hdfs-datanode`, `hdfs-namenode`, `hdfs-journalnode`, `hdfs-zkfc`, `hdfs-httpfs`, and `hdfs-kms`. The same DataNode, JournalNode, and failover-controller entry points run as `hdfs datanode`, `hdfs journalnode`, and `hdfs zkfc`.

## Gates

[GATES.md](GATES.md) is the list of checks and the floors each one must meet. `verify/run-gates.sh` runs the set selected for one commit. `verify/run-gates.sh --all <commit>` runs the self-test and then every gate. A change that touches only docs, this file, or `LIMITS.md` selects no gates.

The script will not start unless addresses that must stay unreachable are listed in `verify/local/blocked-hosts` (one per line, not committed) or in `HDFS_RS_BLOCKED_HOSTS`. An empty `verify/local/blocked-hosts` file means no address is rejected. Gate logs go to `HDFS_RS_GATE_ROOT` when that is set, and otherwise to `target/gate`.

```sh
verify/run-gates.sh <commit>
verify/run-gates.sh --all <commit>
```

Continuous integration is `.github/workflows/ci.yml`. On a normal push or pull request it formats, runs Clippy, runs the selected tests, builds with the lockfile, and cross-builds `x86_64-unknown-linux-gnu` plus `armv7-unknown-linux-gnueabihf`. A push to `main`, a full `workflow_dispatch`, or a manifest change also builds `aarch64-unknown-linux-gnu` and `i686-unknown-linux-gnu`. The `select` job installs keyless `cargo-jevtest`, restores the latest `internal/test-map` cache, and logs whether the unit filter is `precise`, `reach`, or `all`. When `crates/hdfs-journalnode/` or `verify/` changes, the `journal-gate` job also runs the port check, the crash-image check, the differential, and the quorum journal tests on a GitHub-hosted runner. The NameNode walks (namespace, client, high availability, long run, standby tail, and the read-only merge walk) are part of `verify/run-gates.sh --all`, not that GitHub job.

## Performance

### AWS comparison with Apache Hadoop 3.5.0

On December 28, 2026, Java Hadoop 3.5.0 (JVM) and Rust `hdfs-rs` at commit `cc9448e` were run on the same AWS cluster of 10 nodes in `us-west-2a`, region `us-west-2` (run `run-20261228-aws-cc9448e`): 1 client on `c7i.xlarge`, 5 instances of `c7i.large` for the NameNodes, JournalNodes, and ZooKeeper, and 4 DataNodes on `m7i.xlarge`, with 600 GiB of gp3 storage in total. Both stacks were driven by the official Hadoop 3.5.0 Java client. In the first 2 trials, both Java trials ran before both Rust trials; the other 2 throughput trials alternated the order. Throughput tests transferred 256 MiB per stream.

![AWS benchmark: Rust hdfs-rs cc9448e vs Java Hadoop 3.5.0 (JVM)](docs/aws-benchmark.png)

| Metric | Java Hadoop 3.5.0 (JVM) | Rust `hdfs-rs` `cc9448e` | Rust vs Java |
|---|---:|---:|---|
| Startup (mean of 6 resets) | 53.206 s | 42.096 s | −20.9% |
| 1-stream write (mean of 4 trials) | 235.57 MiB/s | 396.52 MiB/s | +68.3% |
| 1-stream cold read (mean of 4 trials) | 225.09 MiB/s | 269.13 MiB/s | +19.6% (within noise) |
| 1-stream warm read (mean of 4 trials) | 220.31 MiB/s | 412.32 MiB/s | +87.2% |
| 8-stream write (mean of 4 trials) | 1,051.55 MiB/s | 1,046.91 MiB/s | −0.4% (within noise) |
| 8-stream cold read (mean of 4 trials) | 422.42 MiB/s | 464.95 MiB/s | +10.1% (within noise) |
| 8-stream warm read (mean of 4 trials) | 604.16 MiB/s | 1,197.44 MiB/s | +98.2% |
| Metadata wall, 4,000 operations incl. seeding (mean of 2 trials) | 104.825 s (38.16 ops/s) | 43.330 s (92.34 ops/s) | −58.7% time (2.42 times as fast) |
| Create p50 / p99 | 18.914 ms / 426.369 ms | 13.771 ms / 29.709 ms | −27.2% / −93.0% |
| Stat p50 / p99 | 0.382 ms / 6.704 ms | 0.524 ms / 7.673 ms | +37.4% / +14.5% |
| List p50 / p99 | 1.421 ms / 35.748 ms | 2.222 ms / 61.431 ms | +56.3% / +71.8% |
| Rename p50 / p99 | 3.875 ms / 16.489 ms | 2.953 ms / 11.137 ms | −23.8% / −32.5% |
| Delete p50 / p99 | 5.174 ms / 19.954 ms | 3.363 ms / 13.547 ms | −35.0% / −32.1% |
| Fault 1: graceful failover (1 trial) | 10.852 s | 10.316 s | −4.9% |
| Fault 2: JournalNode stop and catch-up (1 trial) | 135.400 s (6 / 5 / 5 segments) | 113.810 s (6 / 6 / 6 segments) | −15.9% |
| Fault 3: DataNode killed mid-write, 512 MiB put / restore 3 replicas (1 trial) | 12.730 s / 5.610 s | 12.870 s / 5.820 s | +1.1% / +3.7%, SHA-256 match on both |
| Fault 4: hard active NameNode crash (mean of 5 trials) | 4.641 s | 4.940 s | +6.4% (within noise) |
| Hard crash of nn2, failover to nn1 (mean of 3 trials) | 2.836 s | 3.018 s | +6.4% (within noise) |
| Hard crash of nn1, failover to nn2 (mean of 2 trials) | 7.348 s | 7.822 s | +6.4% (within noise) |
| Avg CPU per process, DataNode / NameNode / JournalNode / failover controller | 7.85% / 8.35% / 2.90% / 0.30% | 3.70% / 1.90% / 1.00% / 0.10% | Rust lower for all 4 daemons |
| Avg RAM, DataNode / NameNode / JournalNode / failover controller | 263.62 MiB / 267.64 MiB / 179.26 MiB / 146.77 MiB | 27.59 MiB / 10.02 MiB / 4.86 MiB / 5.44 MiB | −89.5% / −96.3% / −97.3% / −96.3% |

Cold read is the first read after the write; warm read is the second read. Metadata latency percentiles combine both metadata trials: 1,600 operations of each type per side. Memory and CPU are averaged over the first 2 trials. "Within noise" means an exact two-sided permutation test on the difference between the means gave p > 0.05.

Rust had higher average throughput on 1-stream writes and on all 4 read tests, started sooner, finished the metadata workload sooner, and used less CPU and memory. Both cold reads were higher on average for Rust, but the difference is within noise. Graceful failover (10.316 s vs 10.852 s) and JournalNode catch-up (113.810 s vs 135.400 s) also took Rust less time, in 1 trial each.

8-stream writes were essentially equal: Rust 1,046.91 MiB/s and Java 1,051.55 MiB/s, a difference of 0.4%, within noise. Rust was slightly slower to recover from a hard NameNode crash: 4.940 s vs 4.641 s on average, and slower in 4 of 5 paired trials. The overall difference is within noise, partly because crashing `nn1` took about 7 s to 8 s on both sides, compared with about 3 s for `nn2`.

In the single DataNode-kill test, Rust took longer to write the file (12.870 s vs 12.730 s) and longer to restore 3 replicas (5.820 s vs 5.610 s). Rust also had higher latency for `list` (p50 2.222 ms vs 1.421 ms; p99 61.431 ms vs 35.748 ms) and for `stat` (p50 0.524 ms vs 0.382 ms; p99 7.673 ms vs 6.704 ms).

The external SHA-256 verifier passed all 8 checks for Java and reported FAIL for all 8 checks for Rust (110 `unreadable_block` findings and 50 `missing_replica` findings). Every file it read back through the client matched its expected SHA-256: 155 of 155 file checks for Java and 160 of 160 file checks for Rust. The verifier's physical replica scan only looks for `*/finalized/blk_*` files, whereas the Rust DataNodes in this run used the native `blocks/<id>` layout. Separate scans of that layout in 6 snapshots found 3 matching replicas for 160 of 160 block checks.

### Earlier gate measurements

`bench/datanode-perf.sh` can record read and write rates and resident memory, and [docs/PERFORMANCE.md](docs/PERFORMANCE.md) says how to run it. No result file from that script is in this tree. Journal sync latency has not been measured separately.

The numbers below are from one full gate, `verify/run-gates.sh --all`, journal-gate `cr_01ma05308se8f9c78x9hjb27g5`, on commit `fc0f3c32fbefeb82e32320d588b223ff0b96a5bf`. Main contains that commit. They are not a measurement of later NameNode, web UI, or failover-controller commits. The published summary says exit code 0, 11 gates passed, 0 failed, after 18 minutes. It does not name the processor. Memory is the Rust process high-water mark (`VmHWM`, kilobytes) inside the journal-gate container, image `eclipse-temurin:17-jdk-jammy` in `verify/run-gates.sh`.

- Read-only merge walk, same summary (`merge steps=120`, `merge rss=13092`): 120 steps, high-water mark 13092 kB. The harness prints those lines (`crates/hdfs-namenode/harness/run-standby-ha.sh`).
- Tail-only standby, same summary (`standby steps=140`, `standby rss=11068`): 140 steps, high-water mark 11068 kB. The process prints `standby rss` from `VmHWM` (`crates/hdfs-namenode/src/follow.rs`).
- Unit tests, same summary (`unit PASS tests=367`): 367.

## Roll back a DataNode

The Rust unit and the Java unit must not both own the same data directory. On a host that was converted, disable Rust and enable Java again:

```sh
systemctl disable hdfs-rs-datanode
systemctl enable hdfs@datanode
```

That changes which DataNode unit is enabled for the next boot. Example unit files are under [deploy/](deploy/README.md). Copy them into `/etc/systemd/system/` and point `RequiresMountsFor` at that host's data directory. The drop-ins in this repository use example paths.

Do not start a DataNode with a freshly generated identifier on an address the NameNode already has. That registration makes the NameNode drop the old node's replicas. Set `HDFS_RS_DATANODE_UUID` to the Java `datanodeUuid`, or set `HDFS_RS_NEW_DATANODE=1` only when the address is new.

## Layout

```
crates/hdfs-proto        block ids, errors, Hadoop protocol buffers
crates/hdfs-pqe          post-quantum identity, RPC, and delegation tokens
crates/hdfs-config       Hadoop XML and JSON, one typed config
crates/hdfs-datanode     DataNode, datanode.html, /jmx, /metrics
crates/hdfs-namenode     HA NameNode, standby checkpoint, dfshealth.html, /jmx, /metrics
crates/hdfs-journalnode  quorum journal in the Hadoop 3.5.0 edit layout
crates/hdfs-client       client library
crates/hdfs-cli          hdfs command
crates/hdfs-zkfc         ZooKeeper failover controller
crates/hdfs-httpfs       HttpFS gateway
crates/hdfs-kms          key management server for encryption zones
crates/hdfs-ec           erasure-coding codecs and policies
```
