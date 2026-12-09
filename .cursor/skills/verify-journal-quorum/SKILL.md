---
name: verify-journal-quorum
description: "Check the hdfs-rs JournalNode quorum and epoch fence. Use when changing Journal::new_epoch, Journal::start_segment, Journal::journal, Journal::note_committed, Journal::finalize_segment, Quorum::new_epoch, Quorum::journal, or crates/hdfs-journalnode/verify/JournalQuorum.tla."
---

# Verify the journal quorum

A write must not be acknowledged unless a majority of journals have stored it, and a journal must not accept an epoch that is not strictly above `last-promised-epoch`. Breaking either one lets a fenced writer commit, or lets one disk decide the namespace.

## When a change touches this

The check covers these functions:

- `Journal::new_epoch`, `Journal::start_segment`, `Journal::journal`, `Journal::note_committed`, `Journal::finalize_segment` in `crates/hdfs-journalnode/src/journal.rs`
- `Quorum::new_epoch`, `Quorum::start_segment`, `Quorum::journal`, `Quorum::finalize_segment` in `crates/hdfs-journalnode/src/quorum.rs`
- `Epoch::fences` in `crates/hdfs-journalnode/src/epoch.rs`

`set_accepting` exists only so a test can mark a journal down. It is not a second write path.

The edit-log bytes are not part of the model. `segment.rs` and `tests/read_edits/ReadEdits.java` cover the Hadoop 3.5.0 frame. A divergent tail is excluded by `a_divergent_tail_cannot_vote_again` in `quorum.rs`; the model has one transaction payload, so it cannot see two different edits with the same txid.

## Run the code check

```sh
cargo test -p hdfs-journalnode --lib -- quorum::tests::quorum_epoch_bounds
```

The test opens three journals and tries every pattern of which journals are up. A pass means both of these:

- `Quorum::new_epoch` returns success only when at least two journals stored a strictly higher epoch. An equal or lower epoch leaves `last-promised-epoch` unchanged.
- `Quorum::journal` returns success only when at least two journals stored the batch, and only those journals move `committed-txid`. One live journal stores the bytes and leaves `committed-txid` at 0.

A failure is a bug in the code when the assertion names a mask and a node. `mask 0b1 node 0` with committed `2` instead of `0` means one journal was treated as a quorum. `mask 0b11 epoch 1 successes 0` with the result `true` instead of `false` means an epoch that was not strictly higher was accepted.

This test does not explore every interleaving of two writers. That is the model below.

## Run the model

The model is `crates/hdfs-journalnode/verify/JournalQuorum.tla` with `JournalQuorum.cfg`. `view.mjs` beside it is the chart view. Read every result with `/statechart`.

TLC is the checker because the question is whether the steps can happen in a bad order. This repo has no Kani or Prusti setup, so the model is not a proof of the Rust syntax. The Rust test above is what fails when the functions change.

Use TLC 1.7.4 (`tla2tools.jar` sha256 `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`). A newer jar can make `/statechart` fail while parsing the spec.

Each action is one step in the code:

| Action | Code |
| --- | --- |
| `Promise` | `Journal::new_epoch` on one journal. The new promise is kept even when `Quorum::new_epoch` then returns an error. |
| `Start` | `Journal::start_segment` records `last-writer-epoch`. |
| `Append` | `Journal::journal` fsyncs the next txid and does not move `committed-txid`. |
| `NoteCommitted` | `Journal::note_committed` |
| `Acknowledge` | the success return of `Quorum::journal`, after the commit loop |
| `Rest` | the journals are idle. The chart drops this when the label does not change. |

## What a pass means

At the sync commit, TLC 1.7.4 checked 3,288 distinct states, depth 20. These rules held: `TypeOK`, `AckHasQuorum`, `CommitIsLocal`, `WriterBound`, `PromisedIsHighWater`, `StoredAtPromisedEpoch`, and no deadlock. `/statechart` wrote no chart because 3,288 is over its 500-state drawing budget. The pass is the state count, not a drawing.

Bounds: 3 journals, epochs 1 and 2, one transaction. Majority is `Cardinality(Nodes) \div 2 + 1`, which is 2. The same formula is `Quorum::majority`.

In plain words:

- An acknowledged transaction is stored on at least two journals, and `committed-txid` on at least two journals is at least that transaction.
- `committed-txid` on a journal is never past the transactions that journal has stored.
- `last-writer-epoch` is never above `last-promised-epoch`.
- `last-promised-epoch` never decreases.
- A stored transaction was written at an epoch that journal had promised.

## What a failure looks like

These were seen on broken copies of the model, not on the code at the sync commit. The copies were not kept.

- Acknowledge after one journal has stored and committed the transaction. `AckHasQuorum` fails. Shortest path: journal n1 promises epoch 1, records the writer epoch, stores the transaction, records the commit, and the writer acknowledges. n2 and n3 never saw it.
- `Promise` accepts any epoch, including a lower one. `PromisedIsHighWater` fails. Shortest path: n1 promises epoch 2, then promises epoch 1. The stored promise goes from 2 back to 1.

Replay a TLC path against the code before changing a rule. `Promise` is one `new_epoch` call on that journal. If the code cannot do the step, the model is wrong. Do not weaken a rule to make it pass.

The same two breaks fail `quorum_epoch_bounds` when made in the Rust functions: treating one stored journal as enough, or accepting an epoch that is not strictly higher.

## What this does not cover

- More than one transaction, or an epoch above 2, in the model. The Rust test does write txids 1 and 2.
- Paxos recovery, IPC serial numbers, and a torn write in the middle of a batch.
- The bytes of the edit log. A different test, `two_of_three_finalize_a_segment_java_can_parse`, checks those.
- A journal set whose size is not 3. The majority formula is shared. The test fixes the size at 3.

## Keeping it true

The sync commit is `f41f906e995412344513eaaf876989227abd2c8b`. A member is admitted for an epoch only after its history matches or prefixes the reconciled majority, including a promise that arrives after the first majority returns. Move it forward only after the model and this skill still describe the code at the new commit and both checks have been run there. Use `/maintain-formal-verification-skill` when the covered functions changed and this check was not re-run.
