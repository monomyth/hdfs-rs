# PR 3 adversarial review: adopt a Java DataNode directory in place

- Author: agent `bc-945c359e` (a different model family from the reviewer)
- Reviewer model: **Claude Opus 5.5**
- PR: https://cursor.com/codebase/monomyth/hdfs-rs/pull/3, branch `cursor/java-storage-adoption-12ce`, reviewed at `6e5727b`
- Scope: code and docs in the PR. No product code was changed. The live cluster was not contacted.
- Checks run here: `cargo test -p hdfs-datanode --lib --tests` (32 pass) and `cargo clippy -p hdfs-datanode --all-targets` (clean). Two throwaway probe tests confirmed H1 and M1. They were not committed.

## Verdict: HOLD the nodeb swap

**Java's existing blocks are safe.** I found no code path that deletes, truncates, renames, or rewrites a `blk_*` or `.meta` file that was present at startup. Every write and delete path checks the protected set built by the startup scan (`java_layout.rs:254`, `data_xceiver.rs:259,337`, `replica.rs:189`). `HDFS_RS_NEW_DATANODE` is not read when `current/VERSION` is found (`runtime.rs:372-385`).

**The rollback promise does not hold for blocks Rust writes.** The PR promises that Java, restarted on the same directory, sees every block, including ones Rust wrote. Two findings break that:

1. **H1.** After an append or a close recovery, a block Rust wrote keeps its old generation stamp in the `.meta` file name. After any restart, by Java or Rust, that replica is reported with the stale stamp. The NameNode then marks it corrupt. Reproduced below.
2. **H2.** A graceful Java stop writes a `replicas` cache file. If Java starts again within 5 minutes, it loads that cache and skips the disk scan, so it does not see blocks Rust wrote.

The cluster runs at replication 2 and loses boards regularly. If nodeb's copy is dropped and the partner node is down, the block is missing even though correct bytes are on nodeb's disk.

**What would unblock the swap:**

- Fix H1 and add a test that appends to a block Rust wrote, restarts, and checks the reported generation stamp.
- Add the H2 guard, or add this rollback step: do not start `hdfs@datanode` while `current/BP-*/current/replicas` is less than 5 minutes old.
- Take `in_use.lock` (M2), or confirm that nothing on nodeb can start a Java DataNode outside systemd.
- Before the swap, read the DataNode `hdfs-site.xml` and confirm that `dfs.datanode.data.dir` lists one directory (L3). Erasure-coding policies are open work in this tree: Java applies them, and this process fails closed on them. That is not a limit Java shares. Confirm none are set before a swap (M1).
- **Interim alternative:** swap with `WRITE_BLOCK` refused and `remaining=0` reported. Then Rust writes nothing, so H1, H2, and M1 cannot occur, and the swap only proves read, report, and checksum against the real Java blocks.

## Findings, by severity

### High

**H1. A generation-stamp bump on a block Rust wrote keeps the old stamp in the `.meta` name.**
`finalized_meta` returns the path already in the replica list when there is one (`java_layout.rs:233-241`). `finalize_replica` renames the new rbw meta onto that path (`data_xceiver.rs:344,351`). After `APPEND`, `APPEND_RECOVERY`, or `PIPELINE_CLOSE_RECOVERY` on a finalized block that Rust wrote, the file therefore holds the new stamp's checksums under the old stamp's name. `note_finalized` stores the new stamp in memory and the old path (`java_layout.rs:293-326`), so live reports are correct and the problem stays hidden until a restart.

Probe: Java sample volume, pipeline write of block 76290 at stamp 1001, then `APPEND` at stamp 1002.

```
PROBE live gen=1002 meta=.../finalized/subdir1/subdir10/blk_76290_1001.meta
PROBE live report gen=Some(1002)
PROBE restart report gen=Some(1001) protected=true
PROBE data=Ok("hello-block")
```

After a restart, Java or Rust reads stamp 1001 from the file name. `BlockManager.checkReplicaCorrupt` marks a finalized replica whose stamp differs from the NameNode's as corrupt and invalidates it. Java deletes the replica. Rust now treats the block as protected (it was on disk at startup) and keeps reporting the corrupt replica indefinitely.

Fix: always build the finalized meta name from the current stamp: `finalized_dir(id).join(meta_name(id, generation))`. Rename the rbw meta to that name. Only then remove the old-stamp meta, and only if the block is not protected. This is what Java's `bumpReplicaGS` does. Also move the finalized replica to `rbw/` with a rename (Java's `append`) instead of `fs::copy` (`data_xceiver.rs:294`). Otherwise a crash between the copy and the finalize leaves two copies of the block.

**H2. Java's replica cache can hide every block Rust wrote.**
On a graceful shutdown, Java's `BlockPoolSlice.saveReplicas` writes `current/BP-*/current/replicas`. On the next start, `readReplicasFromCache` uses that file and skips scanning `finalized/` and `rbw/` when the file is younger than `dfs.datanode.replica.cache.expiry.time` (default 5 minutes). So in a quick rollback (stop Java, run Rust for under 5 minutes, start Java again), Java does not see the blocks Rust wrote. Its full report omits them, and the NameNode drops nodeb from those blocks. Java's directory scanner finds them later (`dfs.datanode.directoryscan.interval`, 6 hours by default). `JavaVolume::open` (`java_layout.rs:109-147`) ignores the file.

Fix: this does not touch any block file. At adoption, if any `BP-*/current/replicas` is younger than 5 minutes, refuse `WRITE_BLOCK` until it ages out. Waiting out the cache is enough. Renaming the cache aside is also safe: it is a cache, and Java deletes it after reading it.

### Medium

**M1. Negative block ids: adopted ones are skipped, and new ones get names that Java cannot read.**
`parse_block_name` and `parse_meta_name` accept only digits (`java_layout.rs:703-725`), so `blk_-9223372036854775792` (an erasure-coded block) is protected but never reported. Going the other way, `block_name(u64)` writes the two's-complement value: an id of −16 becomes `blk_18446744073709551600` (probed). Java's `Block.filename2id` uses `Long.parseLong`, which throws on that name while loading the volume, so a rollback can fail to bring the volume up.

Fix: format and parse names as `i64` (`blk_{id as i64}`, and accept a leading `-`). Until erasure coding is supported, refuse `WRITE_BLOCK` for ids above `i64::MAX`.

**M2. `in_use.lock` is not taken, and the old refusal was removed.**
The PR deletes the `current/VERSION` / `in_use.lock` refusal from `prepare_data_root` (`storage.rs:228-248`) and does not take the lock. Today the only thing stopping Java and Rust from sharing the directory is `Conflicts=hdfs@datanode.service` in `deploy/hdfs-rs-datanode.service:5`. Running `hdfs --daemon start datanode` by hand, or using a different unit name, gets past it. Two processes with the same `datanodeUuid` and `storageID` writing the same tree would corrupt both views.

Fix: open `in_use.lock` and take a POSIX `fcntl` lock with `F_SETLK`, or better `F_OFD_SETLK`, for the life of the process. Java's `FileChannel.tryLock` uses `fcntl` locks on Linux. `flock(2)` locks do not conflict with them, so do not use `flock`. Do not delete the file on exit. Refuse to start if the lock is held.

**M3. Failing to stat `current/VERSION` silently selects the phase-1 layout.**
`storage.rs:51` (and the guard at `storage.rs:235,244`) uses `Path::is_file()`, which returns `false` on `EACCES` or an I/O error. On a Java root, native mode writes `dnid`, creates `blocks/` and `rbw/` in the root, and, with `HDFS_RS_DATANODE_UUID` set (as the nodea runbook does), registers storage `ds-<uuid>`. That differs from the Java `storageID`, so the NameNode drops every nodeb replica when it prunes the old storage. The Java-dir guard only matches `/var/lib/hadoop-hdfs/data`. The same directory can also be reached by a second path, and depending on which path is the symlink, the canonical-path check may not fire.

Fix: use `fs::metadata` and treat any error other than `NotFound` as fatal. In native mode, refuse a root that contains `current/` or `in_use.lock`, whatever its path.

**M4. Leftover Java `rbw` replicas are reported as `RBW` with the raw file length.**
`java_layout.rs:690` takes the file length, and `replica.rs:89` reports it as state 1. After a restart, Java reports these replicas as `RWR` (state 2), with the length checked against the last checksum in the meta. Rust also refuses recovery for protected ids (`data_xceiver.rs:259`) and does not handle `DNA_RECOVERBLOCK`. When Java stops, HBase's open WAL blocks are in `rbw/`. A NameNode that picks nodeb as recovery primary waits for the recovery timeout before trying another node, which slows lease recovery. A read of such a replica whose data runs past its last stored checksum fails `verify_block` (`data_xceiver.rs:398`). The client then reports nodeb's copy as bad.

Fix: report adopted rbw replicas as `RWR` (2), with the length capped at the bytes the meta covers (`(meta_len - 7) / 4 * bytesPerChecksum`, then the file length). Serve reads only up to that length.

### Low

**L1. Wrong subdir mask for layout −56, and a test that cannot catch it.** `subdir_indexes` uses `0x3f` (64×64) for −56 (`java_layout.rs:497-506`). HDFS-6482's −56 layout is 256×256 (`0xff`). The test id 76288 (`0x12A00`) gives `(1, 42)` under either mask (`java_layout.rs:1180`), so it does not catch the error. `<= -57` also treats any future layout as 32×32. Fix: use `0xff` for −56, refuse new writes for layouts below −57, and test an id such as `0x00FF_FF00`. The fixture's pool `layoutVersion=-58` (`java_layout.rs:941`) is not a value I know any Hadoop 3.x DataNode to write. Use −57.

**L2. The pool for a write ignores the op's `pool_id`.** `pool_for` falls back to the only pool (`java_layout.rs:369-395`). The test header sends `pool_id: "BP"`, and the write still succeeds. This is safe today because `ensure_adopted_volume` (`heartbeat.rs:135`) requires the NameNode's pool to be adopted. Fix: pass `op.header.base_header.block.pool_id` down and refuse a mismatch.

**L3. Only the first `dfs.datanode.data.dir` entry is adopted** (`storage.rs:239`). If nodeb lists more than one directory, the other storages stop heartbeating and the NameNode drops their replicas. Fix: refuse to start with more than one entry when the first one is a Java volume.

**L4. Invalidating an adopted block is never acknowledged.** `replica.rs:189` returns `false` without a `DELETED` event, so the NameNode re-sends the invalidate and the block stays in every full report. This is harmless on nodeb's data size, but it never converges. Fix: keep the file, drop the block from the served and reported set, send `DELETED`, and log the path.

**L5. `namespaceID` is not checked.** `ensure_adopted_volume` checks `clusterID` and the pool id, but not the BP `VERSION` `namespaceID` against `versionRequest` (`heartbeat.rs:135-157`).

**L6. The PR body says more than the code does.** It says new blocks are created with `create_new`. That is only `write_new_block`, which only tests call. The pipeline path opens rbw with `create(true).truncate(true)` (`data_xceiver.rs:283-288`) and finalizes with a replacing `fs::rename` (`data_xceiver.rs:350-351`). Java files are still safe because of the protected check, but the body should describe the real path.

## Checked and correct

- `current/VERSION`: `storageType=DATA_NODE`, `datanodeUuid`, `storageID`, `clusterID`, and `layoutVersion` are required. The block pool id comes from `BP-*/current/VERSION`. The `clusterID` and pool are checked against the NameNode before registration (`heartbeat.rs:135-157`).
- An adopted volume never mints a UUID, and `dnid` is not written (`runtime.rs:372-385`, test at `runtime.rs:435`).
- The `BlockMetadataHeader` v1 layout (short version, type byte, `int bytesPerChecksum`, big-endian CRCs) and the type ids `NULL 0`, `CRC32 1`, `CRC32C 2` match Hadoop. Reads verify the stored checksums.
- New finalized blocks use the Hadoop 3.x 32×32 `idToBlockDir` (`(id>>16)&0x1f`, `(id>>8)&0x1f`) on a −57 pool.
- The Java `rbw/` directory is no longer removed at startup (`replica.rs:36-42`). `previous/` and `trash/` are left alone.
