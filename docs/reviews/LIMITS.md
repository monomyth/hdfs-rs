# Limits Java's JournalNode also has

These are not fixes. Rust is not weaker on these paths.

## Corrupt edit body after a valid header

`FSEditLogLoader.scanEditLog` throws `IOException` on a damaged frame after a header that parsed. `Journal.scanStorageForLatestEdits` does not catch that, so the journal constructor fails. Rust `scan_reader` also returns an error for a txid that does not follow or a corrupt tail when padding is not allowed. A missing header and a `-1` preallocation header are different: Java moves those aside. See the recovery crash-point table.

## Empty `committed-txid` and a missing one

`BestEffortLongFile.lazyOpen` creates a 0-byte file the first time the watermark is read. The bytes are never written until `set`. Rust leaves the file absent until a value is stored. Both reads are the unset watermark (`INVALID_TXID`, `-12345`). A stored `0` is still `0`.

## Paxos debug trailer

`Journal.persistPaxosData` writes a length-delimited protobuf, a newline, then `String.valueOf` of the protobuf for humans. That text is not parsed. Rust writes the same protobuf and newline, then `segment <txid> epoch <epoch>`. `PersistedRecoveryPaxosData.parseDelimitedFrom` stops at the protobuf.

## `Content-Length` on `Journal.syncLog`

`Util.doGetUrl` (`Util.java` 178-183) rejects a response that has no `Content-Length`, and `Util.receiveFile` (`Util.java` 307-314) rejects a body whose length does not match that header. Rust's recovery client reads until EOF and does not require the header. Java is stricter. Rust still accepts a segment larger than 1 GiB, which `Util.receiveFile` also accepts.

## `FileUtil.replaceFile` on Windows

`FileUtil.replaceFile` deletes the destination and retries only when `renameTo` fails. On Linux the first rename replaces the destination. This port targets Linux.

## Storage rollback when `previous/` was never created

`FileJournalManager.doRollback` calls `NNUpgradeUtil.doRollBack`. On a journal that was only formatted, that fails because there is no previous storage directory. Rust's `doRollback` RPC returns an error as well. The disk is unchanged in both cases. Rust does not implement the upgrade rename itself.

## Missed finalize is not renamed to `.stale`

`FileJournalManager.purgeLogsOlderThan` can rename an in-progress file that is not the active stream to `.stale`. The recovery rule already decided Rust must not do that. A missed finalize leaves `edits_inprogress_N` in place.
