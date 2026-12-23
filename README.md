# hdfs-rs

hdfs-rs is a Rust implementation of HDFS for a cluster that already runs Apache Hadoop 3.5.0. The wire protocols and the on-disk layout follow that release.

The license is the Apache License, Version 2.0. [NOTICE](NOTICE) credits Apache Hadoop and says this is not an Apache Software Foundation project. [LICENSE](LICENSE) is the license text.

The Hadoop tree this code is checked against is release 3.5.0, commit `dbcc7cd797100e6b32cd84f85b53a5193a5f9af0`, recorded in `crates/hdfs-journalnode/verify/hadoop-3.5.0/PIN`. The vendored protocol buffers are the same release (`crates/hdfs-proto/vendor/VERSION`).

## What is running

The cluster has 10 nodes.

- A Rust DataNode is running on all 10. It registers with the NameNode, sends heartbeats and block reports, and serves reads and pipeline writes. An existing Java data directory can be used in place. A directory without Java's `current/VERSION` still uses the earlier `blocks/` layout.
- A Rust JournalNode is running on 3 of the nodes. It serves Hadoop's quorum journal protocol (`QJournalProtocol`) on `dfs.journalnode.rpc-address` until the process is stopped.
- The `hdfs` client is in use. The commands it accepts are listed below.
- A Rust NameNode is running as a read-only standby: `hdfs-namenode --standby --follow`. It tails `dfs.namenode.shared.edits.dir` (a `qjournal://` address) and writes namespace images under `dfs.namenode.name.dir`. On `dfs.namenode.rpc-address` it answers the failover controller: `monitorHealth`, `getServiceStatus`, and `transitionToStandby`. `getServiceStatus` stays standby and not ready to become active. `transitionToActive` returns `ServiceFailedException` ("The NameNode cannot become active.") and does not take a journal epoch, fence a writer, or open a segment. On main, after a save it also sends that image to the other NameNodes' HTTP addresses (`crates/hdfs-namenode/src/follow.rs`). HTTP 409 means the active already has this transaction or a newer one. HTTP 417 means the peer is not active. Both are ordinary results (`crates/hdfs-namenode/src/standby.rs`). Any other status is a failed upload. An empty address list skips the upload.

`hdfs-namenode` with no extra flags loads configuration and exits. It does not listen. `--standby` without `--follow` writes one image and exits.

The NameNode mode without `--standby --follow` is a different program. While it is standby it tails `dfs.namenode.shared.edits.dir` and applies those edits, and it does not write journals, fence, or save a checkpoint. `transitionToActive` can take over the journals. That is not the process running on the cluster. The Rust failover controller in this tree is not installed. The standby answers the controller that is already running. See [docs/ZKFC.md](docs/ZKFC.md).

## Client

`hdfs dfs` accepts `-ls`, `-put`, `-get`, `-mkdir`, `-rm`, and `-cat`. `hdfs dfsadmin` accepts `-report`, `-safemode`, and `-rollEdits`. `hdfs fsck` and `hdfs haadmin` talk to the NameNodes named in Hadoop XML or JSON.

These commands are refused: `-setrep`, `fsck -delete`, `fsck -move`, and `haadmin -failover`.

`dfs`, `dfsadmin`, `fsck`, and `haadmin` need a NameNode address in the loaded config (`dfs.namenode.rpc-address`, or the high-availability keys). With no address they exit non-zero and do not open a socket.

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

`examples/hdfs.json`, `examples/core-site.xml`, and `examples/hdfs-site.xml` are localhost samples. They are not the live cluster.

```sh
cargo run -p hdfs-datanode -- --config examples/hdfs.json
cargo run -p hdfs-cli -- datanode --config examples/hdfs.json
cargo run -p hdfs-cli -- dfs -ls /
cargo run -p hdfs-cli -- config convert \
  --core-site examples/core-site.xml \
  --hdfs-site examples/hdfs-site.xml \
  --out /tmp/hdfs.json
```

`hdfs-journalnode` binds `dfs.journalnode.rpc-address`. `hdfs-namenode --standby --follow` is the long-lived read-only standby described above. Configuration, including Hadoop XML, is described in [docs/CONFIG.md](docs/CONFIG.md).

Server binaries are `hdfs-datanode`, `hdfs-namenode`, and `hdfs-journalnode`. The same entry points run as `hdfs datanode`, `hdfs namenode`, and `hdfs journalnode`.

## Gates

[GATES.md](GATES.md) is the list of checks and the floors each one must meet. `verify/run-gates.sh` runs the set selected for one commit. `verify/run-gates.sh --all <commit>` runs the self-test and then every gate. A change that touches only docs, this file, or `LIMITS.md` selects no gates.

The script will not start unless addresses that must stay unreachable are listed in `verify/local/blocked-hosts` (one per line, not committed) or in `HDFS_RS_BLOCKED_HOSTS`. An empty `verify/local/blocked-hosts` file means no address is rejected. Gate logs go to `HDFS_RS_GATE_ROOT` when that is set, and otherwise to `target/gate`.

```sh
verify/run-gates.sh <commit>
verify/run-gates.sh --all <commit>
```

Continuous integration is `.github/workflows/ci.yml`. On a normal push or pull request it formats, runs Clippy, runs the selected tests, builds with the lockfile, and cross-builds the four targets above. When journal code changes, the `journal-gate` job also runs the port check, the crash-image check, the differential, and the quorum journal tests on a GitHub-hosted runner. The NameNode walks (namespace, client, high availability, long run, standby tail, and the read-only merge walk) are part of `verify/run-gates.sh --all`, not that GitHub job.

## Performance

DataNode throughput has not been measured yet. `bench/datanode-perf.sh` can record read and write rates and resident memory, and [docs/PERFORMANCE.md](docs/PERFORMANCE.md) says how to run it. No result file from that script is in this tree. Journal sync latency has not been measured yet.

The numbers below are from one full gate, `verify/run-gates.sh --all`, journal-gate `cr_01ma05308se8f9c78x9hjb27g5`, on commit `fc0f3c32fbefeb82e32320d588b223ff0b96a5bf`. Main contains that commit. They are not a measurement of the later checkpoint-upload commits. The published summary says exit code 0, 11 gates passed, 0 failed, after 18 minutes. It does not name the processor. Memory is the Rust process high-water mark (`VmHWM`, kilobytes) inside the journal-gate container, image `eclipse-temurin:17-jdk-jammy` in `verify/run-gates.sh`.

- Read-only merge walk, same summary (`merge steps=120`, `merge rss=13092`): 120 steps, high-water mark 13092 kB. The harness prints those lines (`crates/hdfs-namenode/harness/run-standby-ha.sh`).
- Tail-only standby, same summary (`standby steps=140`, `standby rss=11068`): 140 steps, high-water mark 11068 kB. The process prints `standby rss` from `VmHWM` (`crates/hdfs-namenode/src/follow.rs`).
- Unit tests, same summary (`unit PASS tests=367`): 367.

## NameNode replacement

Replacing the Java NameNode is still open. There is no date. The Rust NameNode on main is the read-only standby above. It does not become active. Sending a saved checkpoint to the other NameNode is on main. Still open, and not on main: pull request 31 asks the active NameNode to roll its edit log.

## Roll back a DataNode

The Rust unit and the Java unit must not both own the same data directory. On a host that was converted, disable Rust and enable Java again:

```sh
systemctl disable hdfs-rs-datanode
systemctl enable hdfs@datanode
```

That changes which DataNode unit is enabled for the next boot. It does not change the JournalNode or the standby. Example unit files are under [deploy/](deploy/README.md). Copy them into `/etc/systemd/system/` and point `RequiresMountsFor` at that host's data directory. The drop-ins in this repository use example paths.

Do not start a DataNode with a freshly generated identifier on an address the NameNode already has. That registration makes the NameNode drop the old node's replicas. Set `HDFS_RS_DATANODE_UUID` to the Java `datanodeUuid`, or set `HDFS_RS_NEW_DATANODE=1` only when the address is new.

## Layout

```
crates/hdfs-proto        block ids, errors, Hadoop protocol buffers
crates/hdfs-config       Hadoop XML and JSON, one typed config
crates/hdfs-datanode     DataNode
crates/hdfs-namenode     read-only standby, and other NameNode work
crates/hdfs-journalnode  quorum journal in the Hadoop 3.5.0 edit layout
crates/hdfs-client       client library
crates/hdfs-cli          hdfs command
crates/hdfs-zkfc         failover controller, not installed
```
