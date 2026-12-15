# PR 16 recovery crash points

Hadoop 3.5.0 sources: `Journal.java`, `JNStorage.java`, `FileJournalManager.java`, `FileUtil.replaceFile`, `AtomicFileOutputStream`, `EditLogFileOutputStream.create`. Rust behavior is the recovery port on this branch. A point where Rust does less than Java on Linux is a gap. A point where Rust syncs a directory Java leaves unsynced is stronger, and it is not a gap.

`FileUtil.replaceFile` deletes the destination and retries only when `renameTo` fails. On Linux `rename` replaces an existing file, so that delete does not run. Rust uses one `renameat` the same way.

## `Journal.persistPaxosData` / `AtomicFileOutputStream.close`

| Point | Java | Rust |
|---|---|---|
| Create `paxos/<txid>.tmp` | `FileOutputStream` creates or truncates the temp name | `write_new`, or `open_rw` when the temp name was left behind |
| fsync temp file | `FileChannel.force(true)` before the rename | `sync_all` on the temp file before the rename |
| fsync `paxos/` before the rename | not done | `sync_all` on the `paxos` directory. Stronger |
| rename temp over `paxos/<txid>` | `File.renameTo`. On Linux this replaces an existing decision. No directory fsync after | `renameat`, which replaces. Then `sync_all` on `paxos/`. Stronger |
| Failure before the rename | `abort` deletes the temp file. The published name is unchanged | The temp file can remain. The next attempt reopens it. The published name is unchanged |
| Crash after the rename | The decision is visible. `prepareRecovery` will roll a staged segment forward | Same, and the directory entry is fsynced |

## `Journal.acceptRecovery` rename / `FileUtil.replaceFile`

Called from `acceptRecovery` when a segment was downloaded, and from `completeHalfDoneAcceptRecovery` on the next `prepareRecovery`.

| Point | Java | Rust |
|---|---|---|
| Destination name | `JNStorage.getInProgressEditLog`: `edits_inprogress_` zero-padded to 19 digits | The same canonical name |
| Unlink the live name | not done on Linux | not done. One `renameat` of `edits_inprogress_<txid>.epoch=<epoch>` onto the canonical name |
| Crash before that rename | Live name still has the previous bytes. Staged bytes sit under `.epoch=N`, which segment discovery ignores | Same |
| Crash during the rename | `rename` is atomic on Linux. The directory has either the old file or the new file under the live name | Same |
| fsync the directory after the rename | not done | `sync_all` on the held `current` directory. Stronger |

## `Journal.syncLog` download

| Point | Java | Rust |
|---|---|---|
| Write the staged file | `TransferFsImage.doGetUrl` into `getSyncLogTemporaryFile` | `fetch_recovered` writes that same `.epoch=N` name |
| fsync the staged file | the download stream is closed; the recovery commit point is the Paxos rename, not this file | `sync_all` before the scan returns |
| Unlink the staged file on a failed download or a bad end txid | `tmpFile.delete` in the failure path | `unlink` of the staged name, then the error is returned |
| Crash before `persistPaxosData` | Staged name is not a segment name. The live segment is unchanged. The decision is absent, so `prepareRecovery` does not roll it forward | Same |

## `Journal.startLogSegment` restart of an accepted segment

Order is `Journal.java` 606-620, then `FileJournalManager.startLogSegment`, then `EditLogFileOutputStream.create`.

| Point | Java | Rust |
|---|---|---|
| fsync `last-writer-epoch` | `PersistentLongFile.set` writes the new epoch in place and syncs the file, before the Paxos file is removed | `write_atomic`: fsync a temp file, `renameat` over `last-writer-epoch`, fsync `current`. Stronger, and it still happens before the decision is deleted |
| Unlink `paxos/<txid>` | `purgePaxosDecision` (`Journal.java` 704-711), before the segment file is opened for replacement. No directory fsync | `purge_paxos_file` at the same point. No directory fsync |
| Crash after that unlink, before the header is replaced | The decision is gone. The old segment bytes are still under the live name | Same |
| Truncate the segment | `EditLogFileOutputStream.create` calls `FileChannel.truncate(0)` | `set_len(0)` on the existing in-progress file, or create it |
| fsync the replacement header | `flushAndSync` calls `FileChannel.force(false)` after the header and the 1MiB `OP_INVALID` tail | `sync_all` after the header and the same tail |
| Crash after truncate, before that fsync | A zero-length or headerless file can be left. `getSegmentInfo` and the startup scan move a header-only file to `.empty` | Same file shape. `getSegmentInfo` (`segment_state`) renames it to `.empty`. `newEpoch` does that scan through `retire_empty_logs` |
| Crash after the header fsync | The decision is already gone, so `prepareRecovery` cannot report an accepted end that the file no longer contains | Same |

## `Journal.getSegmentInfo` empty file

| Point | Java | Rust |
|---|---|---|
| Rename `edits_inprogress_N` to `.empty` | `EditLogFile.moveAsideEmptyFile` when the scan finds no transaction. An existing `.empty` destination is deleted first (`renameSelf`) | `segment_state` unlinks an existing `.empty` destination, then one `renameat`. No directory fsync, same as Java |

## `Journal.finalizeLogSegment` Paxos purge

| Point | Java | Rust |
|---|---|---|
| Unlink `paxos/<startTxId>` | `purgePaxosDecision` after the segment is finalized (`Journal.java` 680-684) | `purge_paxos_file` after the finalize rename. A missed finalize does not rename the in-progress file to `.stale` |

## Decided limits that are not gaps

- Manifest gaps are allowed. `checkState` rejects overlap and bad order only.
- `acceptRecovery` rejects a shorter proposal before download when the local committed txid would be discarded. Java uses the same range test.
- `AtomicFileOutputStream` and `FileUtil.replaceFile` both have a Windows delete-then-rename fallback. This port targets Linux, where the first rename replaces the destination.
- `prepareRecovery` uses a Java `assert`, not `alwaysAssert`, when comparing a stored decision with the on-disk end. With assertions disabled, Java still returns the decision if that comparison is skipped. The restart path no longer creates a decision for a truncated segment.
