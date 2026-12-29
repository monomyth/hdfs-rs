# Roadmap

The drop-in goal has three parts, and they are not the same phase:

- **DataNode wire compatibility** is phase 1. The process replaces one Java DataNode.
- **Config compatibility** is in the scaffold: Hadoop XML and JSON, same property keys. See `docs/CONFIG.md`.
- **CLI compatibility** (`hdfs dfs` output and the full flag set) and **on-disk layout** come after the DataNode is on the cluster.
- **NameNode, edit log, and QJM** come after that.

The standby checkpoint on main tails a journal quorum and writes an fsimage in the Hadoop 3.5.0 layout. It does not fail over, and it has not been started. It fails closed on erasure-coding policy edits (ACL, xattr, snapshot, and delegation-token edits are applied). Java applies those. They are open work, not limits Java shares. See [LIMITS.md](../LIMITS.md). Takeover is unmerged (PR 13). `hdfs-zkfc` is in the tree and is not installed; Java ZKFC stays in charge. Router-based federation is out of scope.

Where the pieces stand is in the [README](../README.md). This file is the original phase list, not a claim that every later phase is running.

## Phase 1 — DataNode on one node of a live Java cluster

The reference release is Hadoop 3.5.0. A DataNode board may be 32-bit ARM.

Done when all of the following are true:

- The binary is built for the node's architecture (`armv7-unknown-linux-gnueabihf` unless the board is something else).
- `vendor/VERSION` is that cluster's `hadoop version`, and prost generates `DatanodeProtocol` and `DataTransferProtocol` from that tree.
- The process registers with the Java NameNode (`registerDatanode`) using `SIMPLE` auth.
- Heartbeats continue for several intervals, and a full block report is accepted. An empty data directory reports no blocks.
- Incremental block reports (`blockReceivedAndDeleted`) are sent when a block is received or deleted.
- Commands in the heartbeat response are dispatched. While the disk is empty, transfer and invalidate can no-op, but they must not break the heartbeat.
- A Java client can read a block stored here, and a pipeline write from a Java client or Java DataNode completes, with checksums.
- Packet bodies are streamed. Offsets and lengths are `u64`.
- Deployed as a DataNode the Java NameNode shows as live. Commit `23a675b` was deployed on the boards that answered. One board never answered.
- If the cluster is HA, the DataNode uses the active NameNode address from the site XML (those keys are preserved today and not interpreted yet).

## Phase 2 — DataNode on-disk layout

An existing Java data directory is adopted in place: `current/VERSION` and `current/BP-*/current/finalized` / `rbw` are read, and new blocks are written as `blk_<id>` plus `blk_<id>_<generationStamp>.meta` so Java can start again on that directory. A directory without `current/VERSION` still uses the phase-1 `blocks/` layout.

Done when a data directory this process created from scratch also matches the Java DataNode layout for the same Hadoop version (`VERSION` included), so a disk can be reused without re-replication.

## Phase 3 — NameNode and a single-node put/get

The NameNode stays a stub until phase 1 is done.

Done when one hdfs-rs NameNode and one hdfs-rs DataNode on localhost complete `hdfs dfs -put` and `hdfs dfs -get` with identical bytes, replication 1. The namespace may be memory-only. This may still use the native client protocol.

## Phase 4 — Edit log and fsimage

Done when a NameNode restart restores the namespace from an fsimage plus later edits, and a crash does not discard a transaction that was already acknowledged. File names follow `docs/VERSIONS.md`. Byte-for-byte compatibility with Hadoop's image can wait for phase 6.

## Phase 5 — Quorum journal

Done when three JournalNodes accept a new epoch only if it fences `last-promised-epoch`, and a write is acknowledged only after a majority has it. One JournalNode can be down. The serve loop for that protocol is on main. The journals that are in service were rolled back to Java, so main is not what they are running. PR 16 is open and is not deployed. `hdfs-zkfc` elects and fences; it is not installed, and a standby NameNode does not take over.

## Phase 6 — Client wire, CLI, and image compatibility

Done when a Hadoop client of the chosen version can `-ls`, `-put`, and `-get` against an hdfs-rs NameNode, and hdfs-rs can read an fsimage, an edit segment, and a `blk_*` / `.meta` pair produced by that version.

CLI work that belongs here, not in phase 1: the rest of the `hdfs dfs` flag set. `dfs`, `dfsadmin` (`-report`, `-safemode`, `-rollEdits`), `fsck`, and `haadmin` already call the Hadoop 3.5.0 NameNode protocols. `-setrep` is refused. `hdfs fsck` uses the NameNode HTTP `/fsck` page.

Config work that belongs here: the key set covers HA and the DataNode properties a real `hdfs-site.xml` uses; `hdfs config convert` round-trips that directory for the keys we model; the opt-in XML policy is covered by tests (the warn policy and the drop-in override already are).
