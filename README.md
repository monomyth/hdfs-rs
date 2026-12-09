# hdfs-rs

A drop-in Rust rewrite of Hadoop 3.5.0 HDFS for 32-bit and 64-bit ARM and
for 32-bit and 64-bit x86.

It is meant to stand in for a Java DataNode, and later for the JournalNode
and NameNode, on an existing Hadoop 3.5.0 cluster. The wire protocols and
the on-disk layout follow that release. This is not an Apache Software
Foundation project. See [NOTICE](NOTICE) and [LICENSE](LICENSE).

What it does not do, including the NameNode features that fail closed, is
in [LIMITS.md](LIMITS.md). Those gaps are open work. Java already does them.

## Status

Honest as of main. Nothing below is a promise that a later pull request is
running.

**DataNode.** On main, including commit `23a675b`. It was deployed on the
boards that answered. One board never answered. It registers, heartbeats,
reports blocks, and serves reads and pipeline writes to a Java NameNode.
An existing Java data directory can be adopted in place. A directory
without Java's `current/VERSION` still uses the earlier `blocks/` layout.

**JournalNode.** The serve loop for Hadoop 3.5.0 `QJournalProtocol` is on
main, and `hdfs dfsadmin -rollEdits` is on main. The journals that are in
service were rolled back to Java. Rust is not running them. PR 16 is open
and is not deployed.

**NameNode.** The binary on main loads config and does not serve client
RPC. `--standby` tails journal directories and writes an fsimage. It does
not fail over, and it has not been started. It fails closed on ACLs,
xattrs, snapshots, delegation tokens, and erasure-coding policies. Java
applies those edits. They are open work here. PR 13 (takeover and recovery
of unclosed edits) is unmerged and has not been started.

**ZKFC.** `hdfs-zkfc` is in this tree and is not installed. It does not
fail over unless that process is running. Java ZKFC stays in charge until
then. See [docs/ZKFC.md](docs/ZKFC.md).

**CLI.** `hdfs dfs` (`-ls`, `-put`, `-get`, `-mkdir`, `-rm`, `-cat`),
`dfsadmin` (`-report`, `-safemode`, `-rollEdits`), `fsck`, and `haadmin`
talk to the NameNodes named in Hadoop XML or JSON. `-setrep`,
`fsck -delete`, `fsck -move`, and `haadmin -failover` are refused.

## Build

Rust 1.89 or newer.

```sh
cargo build --workspace
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
```

Cross builds, the same set CI uses:

- `x86_64-unknown-linux-gnu`
- `aarch64-unknown-linux-gnu`
- `armv7-unknown-linux-gnueabihf`
- `i686-unknown-linux-gnu`

```sh
rustup target add armv7-unknown-linux-gnueabihf aarch64-unknown-linux-gnu i686-unknown-linux-gnu
cargo install cargo-zigbuild   # and put zig on PATH
cargo zigbuild --workspace --target armv7-unknown-linux-gnueabihf
cargo zigbuild --workspace --target aarch64-unknown-linux-gnu
cargo zigbuild --workspace --target i686-unknown-linux-gnu
```

Block lengths and offsets are `u64`, not `usize`. The DataNode does not use
`AtomicU64`, so the 32-bit ARM target can link it. Keep the DataNode
streaming. A small board does not have room for a whole block in memory.

`vendor/VERSION` is `3.5.0`. Override it only when the protos must match a
different Hadoop release. See [docs/PROTOCOL.md](docs/PROTOCOL.md).

## Run

`examples/hdfs.json`, `examples/core-site.xml`, and `examples/hdfs-site.xml`
are localhost samples. They are not a live cluster. `hdfs-zkfc` is not
installed by this tree.

```sh
cargo run -p hdfs-datanode -- --config examples/hdfs.json
cargo run -p hdfs-cli -- datanode --config examples/hdfs.json
cargo run -p hdfs-cli -- dfs -ls /
cargo run -p hdfs-cli -- config convert \
  --core-site examples/core-site.xml \
  --hdfs-site examples/hdfs-site.xml \
  --out /tmp/hdfs.json
```

`hdfs-namenode` with no extra flags loads config and exits. It does not
listen. `hdfs-journalnode` binds `dfs.journalnode.rpc-address` and serves
`QJournalProtocol` until the process is stopped. `hdfs-namenode --standby`
with one `--journal DIR` per quorum member reads those journals and writes
`current/fsimage_<txid>` under `dfs.namenode.name.dir`. It does not become
active. See [LIMITS.md](LIMITS.md) before pointing `--standby` at a journal
that contains ACLs, xattrs, snapshots, delegation tokens, or an
erasure-coding policy.

`dfs`, `dfsadmin`, `fsck`, and `haadmin` need a NameNode address in the
loaded config (`dfs.namenode.rpc-address`, or the HA keys). With no address
they exit non-zero and do not open a socket.

Configuration, including Hadoop XML, is described in
[docs/CONFIG.md](docs/CONFIG.md).

## Roll back a DataNode to Java

The Rust unit and the Java unit must not both own the same data directory.

On a host that was converted, disable Rust and enable Java again:

```sh
systemctl disable hdfs-rs-datanode
systemctl enable hdfs@datanode
```

That changes which DataNode unit is enabled for the next boot. Leave the
Java JournalNode, NameNode, and ZKFC units as they are. Example unit files
are under [deploy/](deploy/README.md). Copy them into `/etc/systemd/system/`
and point `RequiresMountsFor` at the host's own data directory. The drop-ins
in this repository use example paths, not a particular machine.

Do not start a DataNode with a freshly generated UUID on an address the
NameNode already has. That registration makes the NameNode drop the old
node's replicas. Set `HDFS_RS_DATANODE_UUID` to the Java `datanodeUuid`, or
set `HDFS_RS_NEW_DATANODE=1` only when the address is new.

## Layout

```
crates/hdfs-proto        block ids, errors, Hadoop protos, prost bundle
crates/hdfs-config       Hadoop XML and JSON -> one typed config
crates/hdfs-datanode     DataNode
crates/hdfs-namenode     config load, and a standby checkpoint that does not fail over
crates/hdfs-journalnode  quorum journal in the Hadoop 3.5.0 edit layout
crates/hdfs-client       client library
crates/hdfs-cli          hdfs binary
```

Server binaries are `hdfs-datanode`, `hdfs-namenode`, and `hdfs-journalnode`.
The same entry points run as `hdfs datanode`, `hdfs namenode`, and
`hdfs journalnode`.
