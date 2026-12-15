# Recovery method map

Hadoop 3.5.0 `rel/release-3.5.0`. A row marked **no Rust match** has no counterpart. Shared limits are in `LIMITS.md`. Gaps fixed with this map are the embedded `startLogSegment` purge, a missing header on open, and the recovery download cap.

## `Journal.java`

| Java | Rust |
|---|---|
| `Journal` constructor | `JournalCore::open` |
| `createCache` | **no Rust match** (no `JournaledEditsCache`) |
| `refreshCachedData` | epoch and commit files loaded in `JournalCore::open` |
| `scanStorageForLatestEdits` | `segment::retire_empty_logs` |
| `format` | `storage::format_directory`, `Journal::force_format`, `Node::format_journal` |
| `close` | `Drop for Journal` |
| `getJournalId` | `JournalState::journal_id` |
| `getLastPromisedEpoch` | `Journal::last_promised_epoch` |
| `getLastWriterEpoch` | `Journal::last_writer_epoch` |
| `getCommittedTxnId` | `Journal::stored_committed` |
| `getLastJournalTimestamp` | **no Rust match** |
| `getCurrentLagTxns` | **no Rust match** |
| `getHighestWrittenTxId` | `Journal::highest_txid` |
| `updateHighestWrittenTxId` | `Journal::note_highest` and `Journal::assign_highest` |
| `newEpoch` | `Journal::new_epoch` |
| `updateLastPromisedEpoch` | inside `Journal::new_epoch` |
| `abortCurSegment` | `Journal::abort_segment` |
| `journal` | `Journal::journal` |
| `heartbeat` | `Node::heartbeat` |
| `checkRequest` | `check_request` in `service.rs` |
| `checkWriteRequest` | `JournalCore::ensure_current_writer` |
| `isFormatted` | `Node::is_formatted` |
| `checkFormatted` | `Journal::open_existing` and the RPC `NotFormatted` error |
| `startLogSegment` | `Journal::start_segment_for_rpc` (RPC) and `Journal::start_segment` (`Quorum::start_segment`) |
| `finalizeLogSegment` | `Journal::finalize_segment` |
| `purgeLogsOlderThan` | `purge_files` |
| `purgePaxosDecision` | `purge_paxos_file` |
| `getEditLogManifest` | `list_logs` |
| `getJournaledEdits` | `segment::copy_journaled_edits_in` |
| `getSegmentInfo` | `segment_state` |
| `prepareRecovery` | `Node::prepare_recovery` |
| `acceptRecovery` | `Node::accept_recovery` |
| `txnRange` | the committed-txid range test in `accept_recovery` |
| `syncLog` | `fetch_recovered` / `http::fetch_segment_file` |
| `completeHalfDoneAcceptRecovery` | `complete_half_done` |
| `getPersistedPaxosData` | `load_paxos` |
| `persistPaxosData` | `persist_paxos` |
| `doPreUpgrade` | **no Rust match** (`refuse_open`) |
| `doUpgrade` | **no Rust match** (`refuse_open`) |
| `doFinalize` | **no Rust match** (`refuse_open`) |
| `canRollBack` | RPC returns `canRollBack: false` |
| `doRollback` | **no Rust match** (`refuse_open`). See `LIMITS.md` |
| `discardSegments` | `discard` / `discard_files` |
| `moveTmpSegmentToCurrent` | **no Rust match** (JournalNode syncer) |
| `getJournalCTime` | `Node::journal_ctime` |

## `JNStorage.java`

| Java | Rust |
|---|---|
| `JNStorage` constructor | `Journal::claim` and `storage::open_storage` |
| `isPreUpgradableLayout` | **no Rust match** |
| `findFinalizedEditsFile` | `segment::locate_segment` |
| `getInProgressEditLog` | `segment::in_progress_name` |
| `getSyncLogTemporaryFile` | `staged_recovery_name` |
| `getEditsSyncDir` | **no Rust match** |
| `getTemporaryEditsFile` | **no Rust match** |
| `getFinalizedEditsFile` | `segment::finalized_name` |
| `getPaxosFile` | `paxos/<txid>` in `persist_paxos` / `load_paxos` |
| `getOrCreatePaxosDir` | `JournalDir::mkdir("paxos")` |
| `purgeDataOlderThan` | `purge_files` |
| `purgeMatching` | `purge_paxos` |
| `format` | `storage::format_directory` and `Journal::force_format` |
| `analyzeStorage` | `Journal::open_existing` |
| `refreshStorage` | **no Rust match** |
| `setLayoutVersion` | `storage::version_from_text` (layout is stored, not rejected) |
| `analyzeAndRecoverStorage` | pending `previous/` names are refused in `refuse_pending` |
| `checkConsistentNamespace` | `ensure_same_namespace` |
| `close` | `Drop for Journal` |
| `isFormatted` | `VERSION` present |

## `FileJournalManager.java`

| Java | Rust |
|---|---|
| `startLogSegment` | `OpenSegment::create_in` |
| `finalizeLogSegment` | `OpenSegment::finalize_in` |
| `purgeLogsOlderThan` | `purge_files` (does not rename a missed finalize to `.stale`; see `LIMITS.md`) |
| `getRemoteEditLogs` | `list_logs` |
| `discardEditLogSegments` | `discard_files` |
| `matchEditLogs` | `segment::classify_segment_name` |
| `selectInputStreams` | `segment::copy_journaled_edits_in` |
| `recoverUnfinalizedSegments` | **no Rust match** (NameNode recovery is the QJM client, not the JournalNode) |
| `getLogFile` | `segment::locate_segment` |
| `EditLogFile.scanLog` | `segment::scan_file` |
| `moveAsideEmptyFile` | rename to `.empty` in `retire_empty_logs` and `segment_state` |
| `moveAsideCorruptFile` | **no Rust match** (a missing header is moved to `.empty`, matching `scanStorageForLatestEdits`) |
| `moveAsideTrashFile` | `discard_files` renames to `.trash` |
| `moveAsideStaleInprogressFile` | **no Rust match** (decided; see `LIMITS.md`) |
| `doPreUpgrade` / `doUpgrade` / `doFinalize` / `doRollback` | **no Rust match** |
| `canRollBack` | RPC returns false |
| `getJournalCTime` | `Node::journal_ctime` |

## `JournalNodeRpcServer.java` recovery and journal RPCs

| Java | Rust |
|---|---|
| `isFormatted` | `Node::is_formatted` |
| `getJournalState` | `Node::journal_state` |
| `newEpoch` | `Node::new_epoch` |
| `format` | `Node::format_journal` |
| `journal` | `Node::journal` |
| `heartbeat` | `Node::heartbeat` |
| `startLogSegment` | `Node::start_segment` |
| `finalizeLogSegment` | `Node::finalize_segment` |
| `purgeLogsOlderThan` | `Node::purge` |
| `getEditLogManifest` | `Node::manifest` |
| `getJournaledEdits` | `Node::journaled_edits` |
| `prepareRecovery` | `Node::prepare_recovery` |
| `acceptRecovery` | `Node::accept_recovery` |
| `discardSegments` | `Node::discard` |
| `doRollback` | `Node::refuse_open` |
| `doPreUpgrade` / `doUpgrade` / `doFinalize` | `Node::refuse_open` |
| `canRollBack` | response `can_roll_back: false` |
| `getJournalCTime` | `Node::journal_ctime` |
| `getStorageInfo` | **no Rust match** |
| `getEditLogManifestFromJournal` | **no Rust match** (the manifest RPC is `getEditLogManifest`) |
