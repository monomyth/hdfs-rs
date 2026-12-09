# Upstream version

Checked 2026-12-07 against:

- <https://hadoop.apache.org/releases.html> (download table)
- <https://hadoop.apache.org/release/3.5.0.html>
- tag `rel/release-3.5.0` in <https://github.com/apache/hadoop>
- the GitHub repo metadata: `default_branch` is `trunk`, `pushed_at` is `2026-12-07T07:33:12Z`

## What the download page lists

| Version | Date on the page |
| --- | --- |
| 3.5.0 | 2026 Apr 2 |
| 3.4.3 | 2026 Feb 24 |
| 3.3.6 | 2023 Jun 23 |
| 2.10.2 | 2022 May 31 |

The page does not use the word "supported". These are the tarballs it offers. 3.5.0's announcement calls it the first stable release of the 3.5 line (485 changes since 3.4, and since 3.4.3 in particular).

Trunk is not a tarball on that page. It is the GitHub default branch and it was updated the day this note was checked, so development continues past 3.5.0.

## Notes that differ from the 2026-12-07 check

- 3.5.0 is **2026 Apr 2**, not a window of April 1–2.
- 3.4.3 is **2026 Feb 24**, not an unspecified day in February.
- 3.3.6 is **2023 Jun 23**. The version was named; the page supplies the date.
- The download page also lists **2.10.2 (2022 May 31)**.

## What we track, and what phase 1 actually speaks

3.5.0 is the reference tree for defaults and for on-disk names below. The DataNode proto bundle is **not** pinned to 3.5.0. The cluster version is unknown and may be older. `crates/hdfs-proto/vendor/VERSION` selects the tree that `prost` compiles. See `docs/PROTOCOL.md`.

Defaults confirmed in the 3.5.0 tag (`core-default.xml`, `hdfs-default.xml`):

- `fs.defaultFS` = `file:///`
- `hadoop.tmp.dir` = `/tmp/hadoop-${user.name}`
- `dfs.replication` = `3`
- `dfs.blocksize` = `134217728`
- `dfs.namenode.rpc-address` empty; the property text says the default RPC port is 8020
- `dfs.namenode.name.dir` = `file://${hadoop.tmp.dir}/dfs/name`
- `dfs.datanode.data.dir` = `file://${hadoop.tmp.dir}/dfs/data`
- `dfs.datanode.address` = `0.0.0.0:9866`
- `dfs.datanode.ipc.address` = `0.0.0.0:9867`
- `dfs.datanode.http.address` = `0.0.0.0:9864`
- `dfs.datanode.hostname` empty
- `dfs.heartbeat.interval` = `3`
- `dfs.checksum.type` = `CRC32C`
- `dfs.journalnode.rpc-address` = `0.0.0.0:8485`
- `dfs.journalnode.http-address` = `0.0.0.0:8480`
- `dfs.journalnode.edits.dir` = `/tmp/hadoop/dfs/journalnode/`
- `GenerationStamp.LAST_RESERVED_STAMP` = `1000`

## Protocols to match

Phase 1, for the vendored version, not necessarily 3.5.0:

- `DatanodeProtocol.proto` — register, heartbeat, block report, incremental block report, commands
- `datatransfer.proto` plus the packet stream — client and pipeline reads and writes

Later, still against a chosen Hadoop version (3.5.0 unless we have a reason to track trunk):

- `ClientNamenodeProtocol.proto` (`ClientProtocol`)
- `QJournalProtocol.proto`
- `ClientDatanodeProtocol.proto`, `InterDatanodeProtocol.proto`
- `NamenodeProtocol.proto` when a standby NameNode exists (not scheduled)
- `DatanodeLifelineProtocol.proto`

Those files were present on the 3.5.0 tag under `hadoop-hdfs-project/hadoop-hdfs/src/main/proto` and `hadoop-hdfs-project/hadoop-hdfs-client/src/main/proto`.

## On-disk formats to match later

Not phase 1. Phase 1 starts from an empty data directory.

NameNode image and edits, from the 3.5.0 sources:

- `fsimage.proto`: magic `HDFSIMG1`, section bodies, `FileSummary`, trailing 4-byte summary length. File name `fsimage_%019d`.
- Edit segments: `edits_%019d-%019d`, `edits_inprogress_%019d`, plus `seen_txid`. The log is the binary edit-op format. `editlog.proto` on that tag only defines the ACL and XAttr payloads inside some ops.
- DataNode blocks: prefix `blk_`, metadata suffix `.meta`, metadata name `blk_<id>_<generationStamp>.meta`, `BlockMetadataHeader` version `1`, checksum type from `dfs.checksum.type`.
- JournalNode: `last-promised-epoch`, `last-writer-epoch`, `committed-txid`, beside the edit segments.

Block lengths and file offsets in this repo are `u64`.
