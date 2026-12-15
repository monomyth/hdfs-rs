# Handoff

Commit `3729fd37f8e51cd078bbdf0931f4d710d8f1855c` on `cursor/journalnode-inode-lock-f365`.
PR 19's branch is `cursor/quorum-client-7d9a`. Its restack is not done. It waits until PR 16 is final.
Do not merge. Do not restack PR 19. Do not touch the cluster. Do not run Codex.

## Gates on 3729fd37f8e51cd078bbdf0931f4d710d8f1855c

Origin checks for this commit: `rollupStatus` empty, `runs` empty. No CI link. None of these gates ran in CI.

| Gate | State |
| --- | --- |
| fmt | not-run |
| clippy | not-run |
| build | not-run |
| unit | not-run |
| cross | not-run |
| portcheck | not-run |
| crash-images | not-run |
| differential | not-run |
| qjm | not-run |

No PASS and no FAIL. Local commands from before the push are not a gate result for this commit.

## What is left

- Nonzero harness. `run-qjm-tests.sh` in this commit exits with JUnit's status. That exit has not been run as a gate on this commit.
- Paxos failpoint. The daemon failpoint and the MiniJournalCluster shim are in this commit. They are inert unless `HDFS_RS_JN_FAILPOINT` is set. Off-fails and on-passes have not been run as a gate on this commit.
- Staged `.epoch` check. The differential check is in this commit. It has not been run as a gate on this commit.
- CI. journal-gate has not run on this commit. Origin still has no check runs and no URL.

## Stop

No further commits on this handoff. PR 16 stays `cursor/journalnode-inode-lock-f365`. PR 19 stays `cursor/quorum-client-7d9a`, unrestacked, until PR 16 is final.
