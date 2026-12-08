# PR 1 adversarial review: Hadoop 3.5 DataNode (RPC, transfer, /jmx)

- Author model: **Grok 4.7**
- Reviewer model: **Claude Opus 5.5**
- PR: https://cursor.com/codebase/monomyth/hdfs-rs/pull/1, branch `cursor/datanode-rpc-transfer-f025`, reviewed at `d7d4cfb`
- Scope: code, `bench/datanode-perf.sh`, `deploy/hdfs-rs-datanode.service`, and the deploy and rollback steps in the PR body. No product code was changed. The live cluster and the Java baseline bench were not touched.

## Verdict: HOLD SWAP

Do not run the chip010 swap or the bench as written. Two problems make the swap unsafe on a cluster with replication 2 and chip005 and chip008 offline:

1. **chip010 takes writes but never tells the NameNode it has them.** The process advertises free space, reports zero load, accepts `WRITE_BLOCK`, and acks SUCCESS. It never sends an incremental block report (IBR), and its full block report is always empty. Every replica the NameNode places on chip010 is invisible to it. Each such block counts one live replica, so the NameNode re-replicates it. Re-replication can pick chip010 again, where the data is dropped again, so it never converges. Because chip010 reports zero load, the NameNode picks it more often than other nodes. If a pipeline loses its other node, the client keeps going with chip010 alone (the replace-datanode policy does not replace a node at replication 2). `complete()` then never sees a replica, and lease recovery cannot finish because chip010 ignores recovery commands and does not serve IPC on 9867. That loses acked data. (Finding C1.)
2. **The swap drops every chip010 replica from the NameNode right away, and the PR body does not say so.** The Rust process registers a new DataNode UUID at the Java DataNode's transfer address (`192.168.1.50:9866`). `DatanodeManager.registerDatanode` handles a known transfer address with a different UUID by calling `removeDatanode` and `wipeDatanode` on the old descriptor. All of chip010's replicas leave the block map at that moment. The usual 10.5-minute dead-node grace period does not apply. Every chip010 block drops to one live replica, or zero if its partner was on chip005 or chip008 and has not been re-replicated yet. A re-replication storm then runs across the 483 MB boards. The PR body says only the bench puts are affected. (Finding C2.)

Also: the code has never talked to a real Hadoop 3.5.0 NameNode or Java client. Its first contact would be the live, degraded cluster.

**What would unblock a heartbeat-only first swap:**
- Report `remaining=0` so the NameNode never chooses chip010 for a write or WebHDFS target.
- Return `ERROR` for every `WRITE_BLOCK`.
- Before the swap, `hdfs fsck /` must be HEALTHY, and `hdfs dfsadmin -report` must show 0 under-replicated and 0 missing blocks.
- Keep the window short. Roll back on any missing block.
- Run against a local `apache/hadoop:3.5.0` NameNode and DataNode first.

A full swap needs C1 fixed: real IBRs and full reports, INVALIDATE handling, and stage-aware writes.

## Findings, by severity

### Critical

**C1. No block is ever reported, but the node accepts writes and advertises capacity.**
`crates/hdfs-datanode/src/runtime.rs:101` always calls `actor.heartbeat(&stats, &[])`. Nothing anywhere pushes a `BlockEvent`; `BlockReports` (`block_report.rs`) is unused outside `run()`. `messages.rs:138-143` hard-codes `blocks: Vec::new()` in every full report. Meanwhile `data_xceiver.rs:103` acks the connect and `data_xceiver.rs:133` acks every packet. `messages.rs:116-117` reports `xmits_in_progress=0` and `xceiver_count=0`, and `block_pool_used` is never set. `commands.rs:52-58` turns INVALIDATE and TRANSFER into no-ops.

Consequences on the live cluster:
- Blocks written to chip010 are under-replicated as soon as they close. Re-replication to chip010 gets swallowed, and the NameNode retries every `pending.timeout` (5 min).
- Pipeline recovery that leaves chip010 as the only survivor makes `complete()` fail, and the file cannot be recovered.
- `hdfs dfs -get` in the Rust bench run reads from the *other* node, so `read_*_mbs` does not measure Rust at all.
- Deleted blocks are never removed from `blocks/`, so the bench leaves about 512 MiB of orphans on the USB disk on every run.

Fix:
- Send `RECEIVING_BLOCK` when a write is accepted and `RECEIVED_BLOCK` after the last packet is durable. Send them to every actor right away, not on the next 3 s tick. Give each actor its own queue that keeps events until that actor's `blockReceivedAndDeleted` succeeds.
- Build the full report from finalized files, with the generation stamp and length taken from the sidecar.
- Carry out INVALIDATE (delete the file, then send a `DELETED` IBR), but only for commands from the active NameNode.
- Report the real active-xceiver count and `block_pool_used = dfs_used`.
- Until all of that is in, report `remaining=0` and refuse `WRITE_BLOCK`.

**C2. The deploy plan drops all chip010 replicas immediately, and the PR body does not disclose it.**
`runtime.rs:346-360` creates a fresh `hdfs-rs-<hex>` DataNode UUID. `endpoints.rs:87` advertises the same `ip:9866` as the Java DataNode. On Hadoop 3.5.0, `DatanodeManager.registerDatanode` finds `nodeN` (same transfer address) different from `nodeS` (same UUID, which is null here), then calls `removeDatanode(nodeN)` and `wipeDatanode(nodeN)`. That runs `removeBlocksAssociatedTo` and moves every chip010 block into needed-reconstruction at once. Rollback does the same thing in reverse: Java re-registers, the Rust descriptor is wiped, and the full report brings the replicas back, so the NameNode sees over-replication and deletes extras. No data is destroyed while `/var/lib/hadoop-hdfs/data` is intact, but availability and durability drop for the whole window. A second board failure during the window means missing blocks.

Fix (procedure):
- State this in the PR body.
- Add preflight gates: `hdfs fsck / | grep -E 'Status|Missing|Under-replicated'` must show HEALTHY, 0 missing, and 0 under-replicated. `hdfs dfsadmin -report` must show both NameNodes with every other live node `Normal`.
- Add a rollback trigger: roll back if `MissingBlocks > 0` on `http://192.168.1.41:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem`.
- Keep the window to minutes, not hours.

### High

**H1. Pipeline recovery and append zero out acked data.**
`data_xceiver.rs:109-114` opens the replica with `.truncate(true)` and never reads `op.stage`. When a client recovers a pipeline (`PIPELINE_SETUP_STREAMING_RECOVERY`, `*_APPEND*`, `PIPELINE_CLOSE_RECOVERY`), it reconnects with a new generation stamp and resends from the acked offset. The truncate wipes the earlier bytes, and the seek leaves zeros. Probe result: after writing `hello-`, then recovering and sending `block` at offset 6, the replica holds `"\0\0\0\0\0\0block"`. Reads then serve those zeros with freshly computed, valid CRCs (see M3).

Fix: switch on `stage`.
- `PIPELINE_SETUP_CREATE`: create the replica, and fail if it already exists with a newer generation stamp.
- Recovery and append stages: open without truncate, check the generation stamp, `set_len(min_bytes_rcvd)`, and then require `offset_in_block` to equal that length.
- `TRANSFER_*`: reject until supported.

**H2. A client heartbeat packet in the middle of a block kills the pipeline.**
`transfer.rs:189-196` requires `seqno == prev + 1`. `DFSOutputStream` sends heartbeat packets with `seqno = -1` (`DFSPacket.HEART_BEAT_SEQNO`) whenever a writer is idle for half of `dfs.client.socket-timeout`. Probe result: the xceiver drops the connection (EOF where the ack should be). Slow writers, hflush-style log writers, and paused jobs will see pipeline errors through chip010.

Fix: treat `seqno == -1` with empty data as a heartbeat. Skip the order check, forward it, and ack it with seqno `-1`.

**H3. `offsetInBlock` from the network is trusted; no block-size bound.**
`data_xceiver.rs:119-122` seeks to whatever offset the packet names. Probe result: one packet at offset 2^40 is acked SUCCESS and leaves a 1 TiB sparse file. `runtime.rs:292-306` then adds the apparent size `meta.len()` to `dfs_used`, so the heartbeat tells the NameNode chip010 uses 1 TiB. Nothing caps a block at `dfs.blocksize`, so the disk can be filled. The data port is unauthenticated (SIMPLE, no block tokens).

Fix:
- Require `offset_in_block == bytes_on_disk` (or an exact overlap of the last partial chunk, as Java's `BlockReceiver` allows).
- Reject `offset + len > dfs.blocksize`.
- Compute usage from `st_blocks * 512`.

**H4. A peer can exhaust memory on the 483 MB board.**
- `transfer.rs:231-243,277` accepts packets up to 16 MiB and holds three copies at once (`rest`, `wire`, `data.to_vec()`): about 48 MiB per connection.
- `runtime.rs:162-172` spawns one thread per connection with no limit.
- `data_xceiver.rs:201` sets no read or write timeout on the downstream socket. A stalled downstream pins the thread forever, even though upstream has 120 s.

About ten hostile connections, or a stuck downstream during a re-replication storm, is enough to OOM the board.

Fix:
- Cap packets at about 1 MiB plus header (the Java client sends 64 KiB by default).
- Decode in place: keep `wire` as the single buffer and slice it for data and checksums.
- Put a semaphore on xceivers (for example, 32) and send `ERROR` past it.
- Set read and write timeouts on the downstream socket (`dfs.client.socket-timeout`, 60 s).

**H5. The `/var/lib/hadoop-hdfs/data` guard is string equality and easy to bypass.**
`storage.rs:40-52` compares trimmed text, but `storage.rs:55-59` resolves the path differently (it calls `.trim()`). Probe results:

- `" /var/lib/hadoop-hdfs/data"` and `"/var/lib/hadoop-hdfs/data\n"` pass the guard, and `root()` resolves to the Java directory.
- `//data` and `/./data` pass.
- `/var/lib/hadoop-hdfs/data/current` passes. The process would create `blocks/` and `dnid` inside Java's storage directory.
- A symlink to the Java directory passes.

The planned deploy uses a safe path, so this does not block the swap. But the guard is the PR's stated safety net.

Fix:
- Parse the value the way Hadoop does: comma list, optional `[DISK]` prefix, `file://` URI.
- Canonicalize each path after creating it.
- Refuse if it equals, sits inside, or contains `canonicalize("/var/lib/hadoop-hdfs/data")`.
- Refuse any directory that holds `current/VERSION` or `in_use.lock`.
- Run the check in `serve()` before any `create_dir_all` (it already runs first).

**H6. `bench/datanode-perf.sh` is unsafe on the live board, and its Rust numbers are invalid.**
- `:168` runs `dd if=/dev/zero bs="$size" count=1`. For `256M`, `dd` allocates one 256 MiB buffer. `:160` puts the file under `mktemp -d`, which is `/tmp`, and `/tmp` is tmpfs (RAM) on Armbian by default. On a 483 MB board that already runs the 142 MB Java DataNode, this can trigger the OOM killer, and the largest process, the DataNode, is the likely victim. Or `set -e` aborts the run and leaves `$BENCH_DIR` in HDFS and the RSS sampler loop running.
- `:173,180` start `CONCURRENCY=3` `hdfs dfs` client JVMs at once on the same board. Each uses about 100 MB or more of RSS (the default `-Xmx` is a quarter of RAM). Together with the DataNode that goes over 483 MB.
- `:176,183` use a bare `wait`, which returns 0 even when a put or get failed. A fast failure reports as a high MB/s.
- `:66` matches the process with `ps | awk index($0, m)`. The awk process has the pattern in its own argv, so it can match itself (after pid wraparound, or when an admin is tailing the unit), and RSS is then sampled from awk.
- `:113` `--time-startup --impl java` restarts the production Java DataNode. It is only a restart, but it happens on a degraded cluster.
- With `--impl rust`, reads never touch Rust (C1), and orphan replicas stay on disk.

Fix:
- Stream the source instead of writing a file: `head -c "$size" /dev/zero | hdfs dfs -put -f - "$dst"`. If a file is needed, use `TMPDIR=/var/tmp` with a free-space check.
- Default to `CONCURRENCY=1` and set `HADOOP_CLIENT_OPTS=-Xmx64m`, or better, run the client JVMs from WayStation.
- Abort if `MemAvailable` drops below 100 MB.
- Wait on each job's pid and check its exit status and the resulting file length.
- Get the pid with `systemctl show -p MainPID --value "$unit"`.
- Clean up `$BENCH_DIR` in the `trap`.
- Do not offer a Java restart in the baseline step.

**H7. The HTTP server answers every path with 200 and Prometheus text, including WebHDFS.**
`runtime.rs:200-216` returns a 200 for any path, and the body is metrics text unless the path starts with `/jmx`. The NameNode redirects WebHDFS `CREATE` to a DataNode's HTTP port (`chooseTarget4WebHDFS`), and the NameNode UI's upload uses WebHDFS. A `curl -T` uploader that gets redirected to chip010 sees 200 and believes the upload worked, but the data is thrown away. Hadoop's `WebHdfsFileSystem` fails loudly because it expects 201. Same problem for `OPEN` if it is ever routed here.

Fix: return 404 for anything other than `/jmx`, `/prom`, and `/metrics`. Return 405 for methods other than GET.

### Medium

**M1. Downstream failures blame chip010.** At `data_xceiver.rs:95`, `connect_downstream(...)?` closes the upstream socket without sending a `BlockOpResponseProto`. At `:97-101`, a refusal sends `Status::Error` with no `first_bad_link`. The Java client treats an empty `firstBadLink` as node 0 being bad and excludes chip010. Fix: send `ERROR` with `first_bad_link = "<ip>:<xferPort>"` of the target, for connect errors and for refusals.

**M2. The forwarded `OpWriteBlockProto` shifts only `targets`.** At `data_xceiver.rs:203-205`, Java's `Sender.writeBlock` uses `convert(x, 1)` on every per-target array and promotes element 0 of each. Probe result: the downstream got `targets=[]` but `target_storage_types=[DISK]`, `storage_id="ds-self"`, `target_storage_ids=["ds-downstream"]`, and `target_pinnings=[false]`. A Java 3.5.0 downstream tolerates this today only because block tokens are off and the volume choosers ignore `storageId`. Fix: set `storage_type = target_storage_types[0]`, `storage_id = target_storage_ids[0]`, `pinning = target_pinnings[0]`, and drop element 0 from each array.

**M3. No stored checksums; the read path does not validate anything.**
- Reads recompute CRCs from the file (`data_xceiver.rs:157-183`), so bit rot, or the H1 zeros, reach clients with valid checksums.
- The generation stamp in the sidecar is never compared.
- Probe result: a read at offset 1,000,000 of a 10-byte replica, with a wrong generation stamp, returns `SUCCESS` and an empty last packet.
- A sidecar with `bpc=0` (copied from the client's `bytes_per_checksum`, `:351-355`) makes the block unreadable.

Fix:
- Persist per-chunk CRCs at write time (Java `.meta` format, or a sidecar) and verify them on read.
- Return `ERROR_INVALID` when `offset > len`, `offset + len > len`, or the generation stamp is older than requested.
- Store the effective `bpc` (`max(1)`), not the raw client value.

**M4. `syncBlock` (hsync) is not durable.** At `data_xceiver.rs:124-126`, `File::flush()` does nothing. Fix: call `sync_data()` when `sync_block` is set, and close (and optionally fsync) on the last packet, following `dfs.datanode.synconclose`.

**M5. Aborted writes stay as finalized-looking blocks.** A partial file in `blocks/` is counted by `count_blocks` and `dir_bytes`, and a future full report would include it. Fix: write into `rbw/<id>` and rename into `blocks/` after the last packet is acked and synced. Delete or quarantine `rbw/` on startup.

**M6. Startup order and coexistence with Java.** `runtime.rs:55-62` registers with both NameNodes before the data port (`:154`) or HTTP port (`:182`) is bound. A bind failure loops forever while the node heartbeats as live. The unit file has no `Conflicts=hdfs@datanode.service`. If both ever run, the two UUIDs at the same transfer address keep evicting each other (C2), and each eviction wipes the replica map. Fix: bind both listeners first and exit non-zero on failure. Add `Conflicts=hdfs@datanode.service` and leave the unit un-enabled, or drop `[Install]`.

**M7. HA role is tracked but never used, and commands are mishandled.** `heartbeat.rs:141-150` dispatches commands from either NameNode, whereas Java's `BPOfferService` acts only on commands from the active (highest-txid) NameNode. `Shutdown` and `RECOVERBLOCK` are noted and dropped. `ipc_port 9867` is advertised (`endpoints.rs:89`) but nothing listens on it, so `getReplicaVisibleLength`, `InterDatanodeProtocol` recovery, and `dfsadmin -getDatanodeInfo` all fail. Fix: keep one `BpOfferService` that holds the active actor, chosen by `haStatus` and txid, and filter commands by it. Either stop advertising 9867 or serve the minimum there, and do not be a write target until recovery works.

**M8. `MemHeapUsedM` reports RSS, and the JVM bean is misleading.** `metrics.rs:105-113` sets `MemHeapUsedM` and `MemHeapCommittedM` to RSS, `MemHeapMaxM` to machine RAM, and `ThreadsRunnable` to the total thread count. If `chip-runtime-metrics.py` is pointed at this endpoint, the "Hadoop JVM heap used" panel will compare Rust RSS with historical Java *heap*, not Java RSS (the 142 MB figure is RSS), and any heap-percentage view becomes RSS divided by RAM. Fix: publish `ResidentSetBytes`, `ProcessCpuTime`, and `ThreadCount` under a non-JVM bean (for example `Hadoop:service=DataNode,name=ProcessMetrics`), drop the fake `JvmMetrics` bean, and compare Rust VmRSS with Java VmRSS (the bench already does that correctly). `jmx_query` (`runtime.rs:220-240`) decodes only `%2A`, `%3A`, and `%2C`; use full percent-decoding, including `%3D` and `+`.

**M9. Deploy and rollback gaps in the PR body.**
- If the Java `hdfs-site.xml` marks `dfs.datanode.data.dir` `<final>`, the JSON override fails with `FinalOverride` (`hdfs-config/src/load.rs:295-301`). `Restart=on-failure`/`RestartSec=2` then turns that into a crash loop that is easy to miss as "not live". Check with `grep -A2 dfs.datanode.data.dir $HADOOP_CONF_DIR/hdfs-site.xml` first.
- `chown hdfs:hdfs /usr/local/bin/hdfs-datanode` makes the binary writable by the service account. Keep it `root:root 0755`.
- The rollback triggers do not include "Missing blocks > 0" (C2).
- Confirm that chip002 runs a NameNode RPC on 8020. The crusher inventory scrapes NameNode JMX only on chip001:9870 and lists chip002 as the checkpoint node (9868). If nn2 is not an HA NameNode, "live on both NameNodes" can never pass, and the nn2 actor reconnects every 3 s forever.

**M10. No interoperability test against a real Hadoop 3.5.0 process.** Every protocol test uses hand-built fixtures that the same author wrote. Fix: add an opt-in integration test against `apache/hadoop:3.5.0` containers (one NameNode, one Java DataNode). It should cover register, heartbeat, empty and non-empty full reports, IBR, a write pipeline with Rust first and Java downstream (and the reverse), a read, and a WebHDFS 404.

### Low

- **L1.** `messages.rs:85,97` sends the NameNode's layout version in the DataNode registration. Java sends `DataNodeLayoutVersion.CURRENT_LAYOUT_VERSION`. The NameNode does not check it today, but it is wrong.
- **L2.** Each actor applies its own `versionRequest` (`heartbeat.rs:77-78`). Nothing checks that nn1 and nn2 agree on `blockPoolId`, `namespaceId`, and `clusterId`, as Java's `verifyAndSetNamespaceInfo` does.
- **L3.** `endpoints.rs:90-94`: if `dfs.datanode.hostname` is unset and `dfs.datanode.address` is `0.0.0.0:9866`, the advertised hostname and the forwarded `source` IP become `0.0.0.0`, and the bean name becomes `DataNodeActivity-0.0.0.0-9866`. Resolve the real interface address instead.
- **L4.** Comments are wrong. `endpoints.rs:80` names `dfs.datanode.ip-hostname-check`; the real key is `dfs.namenode.datanode.registration.ip-hostname-check`, and the claimed value is unverified. `metrics.rs:22-24` says armv7 has no 64-bit atomics, but `armv7-unknown-linux-gnueabihf` does (`target_has_atomic="64"`). The `Mutex` is fine; the comment is not.
- **L5.** 32-bit: I found no `usize`/`u64` truncation bug. Offsets, lengths, `seek`, `take`, `df` parsing, and the varint shifts are `u64` or checked, and `checksum_bytes` cannot overflow because offset < len ≤ 16 MiB. But CI only *builds* armv7 and i686 and never runs tests there. Add `cargo test --target i686-unknown-linux-gnu` (multilib) and armv7 under qemu. Pin the zigbuild glibc (`armv7-unknown-linux-gnueabihf.2.28`, or whatever the board's glibc is).
- **L6.** `runtime.rs:180-217`: the HTTP server is a single thread with a 5 s read timeout and reads one 1 KiB chunk. One idle socket stalls `/jmx`, and the json-exporter timeout is 12 s. Use a small thread pool, or a 1 s timeout.
- **L7.** `runtime.rs:251-273` round-trips storage stats through Prometheus text parsing. `df -B1 --output` (`:275-290`) is GNU-only, and any failure silently reports capacity 0. Keep typed stats and log `df` failures.
- **L8.** The read path neither reads `ClientReadStatusProto` nor loops for another op, so clients reuse a dead cached peer once per read. That costs latency, not correctness.
- **L9.** Actor threads are not supervised. A panic would leave the process up while that NameNode stops getting heartbeats. I found no panic reachable from the network: the `unwrap`s in `transfer.rs:223-224` are infallible, and slicing is bounds-checked. Add `catch_unwind` with a restart, or exit the process.

## Wire compatibility checked and correct

- RPC v9 preamble `hrpc 09 00 00`.
- Connection context with call id -3 and retry -1, sent with no read for SIMPLE.
- Delimited `RpcRequestHeaderProto`, `RequestHeaderProto`, and body. The protocol name `org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol` is at version 1.
- Call ids are masked non-negative. Error statuses surface as errors.
- `blockReport` with `leaseId=0` bypasses the lease check. A full report before the first heartbeat is accepted because the NameNode calls `updateStorage`.
- DataTransfer version 28, `WRITE_BLOCK=80`, `READ_BLOCK=81`.
- Packet framing (payload length includes its own 4 bytes; 2-byte header length).
- Big-endian CRC32 and CRC32C words per chunk; the vectors check out.
- Empty last packet; `PipelineAckProto` with one reply per node (no `flag` field, which the Java client falls back from correctly).
- The `/jmx` bean name `DataNodeActivity-chip010.local-9866` and the json-exporter query `DataNodeActivity-*` match.

## Probes run

These were throwaway tests in a scratch worktree, not committed. All passed, meaning each bug reproduced:

- `probe_heartbeat_packet_mid_block_kills_pipeline` (H2)
- `probe_recovery_rewrite_truncates_existing_replica` (H1)
- `probe_huge_offset_creates_sparse_file` (H3)
- `probe_forwarded_header_does_not_shift_storage_fields` (M2)
- `probe_read_past_end_reports_success` (M3)
- `probe_guard_bypasses` (H5)

`cargo test -p hdfs-datanode` on the branch: 16 passed.
