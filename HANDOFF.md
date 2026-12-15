# Handoff

`cursor/journalnode-inode-lock-f365`. PR 19 stays `cursor/quorum-client-7d9a` at `2cd4ac6`, unrestacked, until PR 16 has a green journal-gate run.
Do not merge. Do not touch the cluster. Do not run Codex. Do not restack PR 19.

## Local proof, not a CI gate

`testCrashBetweenSyncLogAndPersistPaxosData` with `HDFS_RS_JN_FAILPOINT_MODE=off` failed: `Expected to fail recovery` at the second recovery. JUnit exited 1.

The same test with the failpoint armed (the default) passed. `acceptRecovery` returned `IOException: Injected` from the JournalNodes, then the last recovery completed.

`run-qjm-tests.sh` on the full class, failpoint armed: 32 successful, 0 failed, harness exit 0. The harness exits with JUnit's status.

## CI

Origin has no check runs. The repository is Origin-hosted, `mirrorStatus` is `no-mirror`, and no CI app is connected. `.github/workflows/ci.yml` is not executed. A LIMITS-only push selects no gates. The pre-review run is `workflow_dispatch` with `full` set. Connecting a runner is the owner's step. Paid CI was not used.

## What is left

A green journal-gate run on the final head: build, unit, portcheck, crash images (`kill -9`, no image cap), differential (100 MB+ download, restarts, corrupt tails, staged `.epoch`), and TestQuorumJournalManager 32/32. Then restack PR 19 once.
