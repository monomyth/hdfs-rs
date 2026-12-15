# Limits Java's JournalNode also has

These are not fixes. Rust is not weaker on these paths.

## Empty `committed-txid` and a missing one

`BestEffortLongFile.lazyOpen` creates a 0-byte file the first time the watermark is read. The bytes are never written until `set`. Rust leaves the file absent until a value is stored. Both reads are the unset watermark (`INVALID_TXID`, `-12345`). A stored `0` is still `0`.

## Paxos debug trailer

`Journal.persistPaxosData` writes a length-delimited protobuf, a newline, then `String.valueOf` of the protobuf for humans. That text is not parsed. Rust writes the same protobuf and newline, then `segment <txid> epoch <epoch>`. `PersistedRecoveryPaxosData.parseDelimitedFrom` stops at the protobuf.

## `Content-Length` on `Journal.syncLog`

`Util.doGetUrl` (`Util.java` 178-183) rejects a response that has no `Content-Length`, and `Util.receiveFile` (`Util.java` 307-314) rejects a body whose length does not match that header. Rust's recovery client reads until EOF and does not require the header. Java is stricter. Rust still accepts a segment larger than 1 GiB, which `Util.receiveFile` also accepts.

## `FileUtil.replaceFile` on Windows

`FileUtil.replaceFile` deletes the destination and retries only when `renameTo` fails. On Linux the first rename replaces the destination. This port targets Linux.

## Storage rollback when `previous/` was never created

`NNUpgradeUtil.doRollBack` on a journal that was only formatted has no `previous/` directory to restore. The 3.5.0 JournalNode RPC still returns success for that call and leaves `current/` in place. Rust does the same. When `previous/` exists, Java `NNUpgradeUtil.doRollBack` renames that directory back to `current/`. Rust does not implement that rollback. The RPC returns an error and leaves the disk unchanged. That is a missing feature, not a shared refusal.

## `.stale` rename

`FileJournalManager.isStaleInProgressLog` renames an in-progress file to `.stale` when its start txid is at least `minTxIdToKeep` and the file is not `currentInProgress`. Rust `purge_files` does the same. `currentInProgress` is the segment `startLogSegment` opened. Finalizing a different segment does not clear it, and aborting the stream does not clear it. A file this process is writing is not renamed. After a process restart Java's `currentInProgress` is null until the next `startLogSegment`, and Rust's is too.
