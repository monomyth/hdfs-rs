# JournalNode gates

PR 16 is the JournalNode service. PR 19 is the stacked Quorum client and stays held.
Nothing here merges either pull request.

## Gates

| Gate | What it runs |
| --- | --- |
| fmt | `cargo fmt --all -- --check` |
| clippy | `cargo clippy --workspace --all-targets -- -D warnings` |
| build | `cargo build --locked --workspace` |
| unit | `cargo nextest run --locked --workspace -E <filter>` |
| cross | `cargo zigbuild` for the four Linux targets |
| portcheck | `crates/hdfs-journalnode/verify/portcheck.py --check` |
| crash-images | `crates/hdfs-journalnode/verify/crash-images.py` |
| differential | `crates/hdfs-journalnode/harness/run-differential.sh` |
| qjm | `crates/hdfs-journalnode/harness/run-qjm-tests.sh` (TestQuorumJournalManager) |

`verify/affected.sh` chooses the rows for one push. Java and Hadoop gates are path rules, not jevtest.

- Docs, README, and LIMITS only: no gates.
- Harness only (`crates/hdfs-journalnode/harness/`, `crates/hdfs-journalnode/verify/`, `verify/`, `jevtest.toml`, `.github/workflows/ci.yml`): build plus crash-images, differential, and qjm. Portcheck also runs when a file under `verify/` changes.
- Rust in `crates/hdfs-journalnode`: build, unit, portcheck, and the three journal gates.
- Rust in another crate: build and that crate's reached tests. Journal gates stay off.
- `--all` (pre-review): every row, and the unit filter is `all()`.

## Unit-test filter

Keyless. `jevtest.toml` sets `without_jev = "reach"`. `verify/affected.sh` unsets `TYPESAFE_API_KEY` and `AI_GATEWAY_API_KEY` and passes `--no-jev`. There is no Jev account and no API key.

Crate reach is a nextest filter set: `rdeps(<changed package>)` (or the `or` of those sets). That is the changed package plus the crates that depend on it.

When a coverage map is usable, the filter is that reach set intersected with:

- tests whose covered lines meet the diff, and
- tests jevtest's syn evidence marks must-run (`changed`, `direct`, `helper` under `static_evidence = "must"`).

The map is `internal/test-map/<commit>.json`. `verify/run-on-crusher.sh --build-map` writes it by calling `verify/build-test-map.sh`: one `cargo llvm-cov nextest` run per test. The file is not committed.

The map is usable when its commit is the base or newer, and it is an ancestor of the head. A map at the head is compared to the new side of the diff. Any older usable map is compared to the old side of `map..head`. An uncommitted proof uses a map at `HEAD` and the old side of the worktree diff.

Otherwise the filter falls back to every test in the reached crates:

- the map is missing or stale (older than the base, or not an ancestor of the head)
- the diff touches `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, or `build.rs`
- jevtest cannot run
- the intersection and the must-run set are both empty

A workspace manifest or toolchain change uses `all()` instead of one package's `rdeps`.

Selection is per push. The pre-review run on the PR 16 head is `verify/run-on-crusher.sh --all <commit>` or a `workflow_dispatch` with `full` set. That run does not narrow tests.

CI without a map uses the reach fallback. The journal-gate job still runs crash-images, the differential, and TestQuorumJournalManager when `affected.sh` selects them.

## Floors

A gate prints how much work it did and fails when that count is zero or below the floor. `verify/gate-selftest.sh` plants one failure per gate (empty fmt set, zero crates, zero packages, zero tests, three cross targets, empty portcheck, a crash report with zero Rust images, a differential with no bytes, a QJM run of 31 tests) and must exit nonzero for each. `verify/run-on-crusher.sh --all` runs that selftest. It does not change the tree.

| Gate | Floor |
| --- | --- |
| fmt | fmt files 71 |
| clippy | clippy crates 7 |
| build | build packages 7 |
| unit | unit tests 200 when the filter is `all()` or the run is `--all`; a narrower filter fails at 0 |
| cross | cross targets 4 |
| portcheck | portcheck methods 199 and portcheck mutations 31 |
| crash-images | java images 36, rust images 42, and rust images must not be 0. kill-at-2 images 7, kill-at-5 images 13, kill-at-8 images 19, for Java and for Rust |
| differential | differential checks 7, differential bytes 104857600, and the staged `.epoch` file must be absent |
| qjm | qjm tests 32. Off: exit 1 and only `testCrashBetweenSyncLogAndPersistPaxosData` fails. Armed: exit 0 and 32 pass |

Rust and Java crash-image counts are allowed to differ only when the report contains `last-line-of-each-pause;strace-follows-threads;rust-fsyncs-directories`. Java's preload snapshots every stop in one process. Rust's strace follows every thread, images only the last parsed syscall of each pause, and also fsyncs the current directory and the paxos directory. A difference without that reason fails the gate.

## Crusher

`verify/run-on-crusher.sh <commit>` is for Eugene on crusher. This agent does not SSH there and does not contact the cluster.

The script checks out `~/hdfs-rs-gate/<commit>` from the local repository, strips any token from that checkout's `origin` URL, and runs a Temurin 17 image with Maven, Rust, nextest, llvm-cov, and jevtest. Named volumes hold the Maven repository, the cargo registry and git db, the cargo target, and the pinned Hadoop 3.5.0 tarball. Before any gate, the container rejects `192.168.1.41` through `192.168.1.50`. Build and unit tests run first. Crash images, the differential, and the QJM suite then run together. Logs go to `~/hdfs-rs-gate/<commit>/logs`. One summary line per gate. The process exits nonzero if any gate fails.

`--build-map --local --repo <checkout>` writes the map in a checkout that is already present. It does not start Docker. The proof below used that because crusher is not reachable from here.

## Rules

1. Finish only at a real milestone: a gate passes or fails, a blocker only Eugene can clear, or PR 16 ready for its one review. No progress-only reports.
2. CI is the checker. journal-gate runs portcheck, crash images, the differential, and TestQuorumJournalManager, fails on any failure, and uploads the full logs. Report pass or fail per gate with the CI link.
3. Only the PR 16 thread works until journal-gate is green. Then restack PR 19 once. Do not touch PR 19 before that.
4. Every push runs the build, unit tests, and portcheck that `verify/affected.sh` selects. Slow gates run when journal code or the harness changed, or on demand before review. The pre-review run on the exact PR 16 head still runs every PR 16 gate. A docs, README, or LIMITS-only push runs nothing.
5. Cache Hadoop 3.5.0, Maven, the Rust target, and the cargo registry, keyed on the PIN and `Cargo.lock`.
6. The harness exits nonzero on any failure. The paxos failpoint and the staged `.epoch` check stay. Do not run Codex.
7. Do not merge. Do not touch the cluster, the journals, or `192.168.1.41`–`192.168.1.50`. Do not SSH to crusher. PR 16 and PR 19 stay held.
8. `verify/affected.sh` plus keyless jevtest (crate reach and syn static must-runs) plus the cargo-llvm-cov map above. Selection is per push only.
9. `verify/run-on-crusher.sh`, as specified. Eugene runs it.
10. This file is the gate list, these rules, and the report format.

## Report format

- PR 16 head
- each gate PASS or FAIL, with the CI link
- test counts
- blockers
- next step

## Selection proof

Not committed. The bug was `crc.finish().wrapping_add(1)` in `crc32` (`crates/hdfs-journalnode/src/segment.rs`). The worktree was detached at `52ec7c7bde02028c4d99bfad5181b6241fe66bb4`, then the file was restored and the worktree removed.

The map was built with `verify/build-test-map.sh`, which `verify/run-on-crusher.sh --build-map --local` calls. Crusher was not contacted. One `cargo llvm-cov nextest` run per test, profraw deleted between runs, 200 tests, 0 errors, commit `52ec7c7bde02028c4d99bfad5181b6241fe66bb4`. `segment::tests::crc32_matches_java_util_zip` covers `segment.rs` line 1420. The map is gitignored.

With that map, `verify/affected.sh --uncommitted` reported `selection=precise`, `reason=coverage+static`, `test_count=32`. The filter was `rdeps(hdfs-journalnode) and (test(=...) or ...)`. Static must-runs were `segment::tests::crc32_matches_java_util_zip`, `segment::tests::an_edit_with_a_body_parses_as_one_op`, and `segment::tests::an_add_op_before_padding_is_kept`. `epoch::tests::only_a_higher_epoch_fences` was not selected. `cargo nextest list` matched 32 tests.

`cargo nextest run --locked --workspace --no-fail-fast -E <filter>` exited 100. 32 tests ran: 11 passed, 21 failed. `crc32_matches_java_util_zip` failed at `segment.rs:1723` (`left: 3421780263`, `right: 3421780262`, which is `0xcbf4_3926`).

The same uncommitted diff with no map reported `selection=reach`, `reason=map-missing-or-stale`, `filter=rdeps(hdfs-journalnode)`. A docs-only change reported `selection=none`. A `crates/hdfs-journalnode/Cargo.toml` change reported `selection=reach` and `rdeps(hdfs-journalnode)`. A `rust-toolchain.toml` change reported `selection=all` and `all()`. Those probes were reverted.
