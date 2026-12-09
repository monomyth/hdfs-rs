# hdfs-rs

A Rust implementation of HDFS, aimed at replacing one Java DataNode in an existing cluster and, later, the rest of the system. Upstream reference: Apache Hadoop 3.5.0, with the DataNode wire version selected per cluster. See [docs/VERSIONS.md](docs/VERSIONS.md).

This is not an Apache project and it does not link Hadoop's Java code.

## Architecture

Phase 1 is the DataNode. It has to speak the Java NameNode's protocols. The JournalNode stores a Hadoop 3.5.0 quorum log. The NameNode standby tails that log and writes an fsimage; it does not fail over or serve client RPC.

```
Java NameNode
    ^
    |  DatanodeProtocol (Hadoop RPC, protobuf)
    |  register, heartbeat, block reports, commands
    |
hdfs-rs DataNode  <---- DataTransferProtocol ---->  Java client / Java DataNode
                     reads, pipeline writes, checksums
```

Later, an hdfs-rs NameNode would own the namespace, block map, edit log, and leases, and would journal through JournalNodes. Those paths use a small native protocol until phase 6. Details and the reason: [docs/PROTOCOL.md](docs/PROTOCOL.md).

```
hdfs client -- native ClientProtocol --> NameNode -- native journal --> JournalNode
```

Drop-in, in three layers:

- DataNode wire compatibility is phase 1 ([docs/ROADMAP.md](docs/ROADMAP.md)).
- Configuration reads Hadoop XML and JSON ([docs/CONFIG.md](docs/CONFIG.md)).
- The `hdfs` command runs `dfs` (`-ls`, `-put`, `-get`, `-mkdir`, `-rm`, `-cat`), `dfsadmin` (`-report`, `-safemode`, `-rollEdits`), `fsck`, and `haadmin` against the NameNodes in Hadoop XML or JSON. `-setrep`, `fsck -delete`, `fsck -move`, and `haadmin -failover` are refused. On-disk block layout matching Java is later; phase 1 starts from an empty data directory.

## Layout

```
crates/hdfs-proto        block ids, errors, native messages, prost bundle
crates/hdfs-config       Hadoop XML and JSON -> one typed config
crates/hdfs-datanode     DataNode binary and subsystem stubs
crates/hdfs-namenode     Standby checkpoint (no failover)
crates/hdfs-journalnode  Quorum journal in the Hadoop 3.5.0 edit layout
crates/hdfs-client       client library (operations return "not implemented")
crates/hdfs-cli          `hdfs` binary
```

Server binaries are `hdfs-datanode`, `hdfs-namenode`, and `hdfs-journalnode`. The same entry points run as `hdfs datanode`, `hdfs namenode`, and `hdfs journalnode`.

## Build and run

Requires Rust 1.89 or newer (stable is fine).

```sh
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

`hdfs-namenode` loads config and exits. It does not listen. `hdfs-journalnode` binds `dfs.journalnode.rpc-address` and serves Hadoop 3.5.0 `QJournalProtocol` until the process is stopped. `hdfs-namenode --standby --journal DIR` (repeat `--journal` once per quorum member) reads those journals and writes `current/fsimage_<txid>` under `dfs.namenode.name.dir`. It does not take the journal lock, roll a segment, or become active.

```sh
cargo run -p hdfs-datanode -- --config examples/hdfs.json
cargo run -p hdfs-cli -- datanode --config examples/hdfs.json
cargo run -p hdfs-cli -- dfs -ls /
cargo run -p hdfs-cli -- config convert \
  --core-site examples/core-site.xml \
  --hdfs-site examples/hdfs-site.xml \
  --out /tmp/hdfs.json
```

`dfs`, `dfsadmin`, `fsck`, and `haadmin` need a NameNode address in the loaded config (`dfs.namenode.rpc-address`, or the HA keys). With no address they exit non-zero and do not open a socket. `config convert` works.

### Cross builds

Every crate is meant to build for:

- `x86_64-unknown-linux-gnu`
- `aarch64-unknown-linux-gnu`
- `armv7-unknown-linux-gnueabihf` (likely chip010)
- `i686-unknown-linux-gnu`

Block lengths and offsets are `u64`, not `usize`. This tree does not use `AtomicU64`. Keep the DataNode streaming: these boards may have little RAM.

```sh
rustup target add armv7-unknown-linux-gnueabihf aarch64-unknown-linux-gnu i686-unknown-linux-gnu
cargo install cargo-zigbuild   # and put zig on PATH
cargo zigbuild --workspace --target armv7-unknown-linux-gnueabihf
cargo zigbuild --workspace --target aarch64-unknown-linux-gnu
cargo zigbuild --workspace --target i686-unknown-linux-gnu
```

CI runs those builds. See `.github/workflows/ci.yml`.

To compile Hadoop protos for a specific release:

```sh
# copy DatanodeProtocol.proto, datatransfer.proto, and their imports to
# crates/hdfs-proto/vendor/hadoop/<version>/
HDFS_HADOOP_VERSION=<version> cargo build -p hdfs-proto
```

`vendor/VERSION` is `3.5.0` (chip010, checked 2026-12-07). Override it only for a different cluster.

The DataNode serves Hadoop-shaped metrics on its HTTP port: `/prom`, `/metrics`, and `/jmx` (`DataNodeActivity`, `FSDatasetState`, `JvmMetrics`). See [docs/PERFORMANCE.md](docs/PERFORMANCE.md).
