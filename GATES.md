# JournalNode gates

These checks compare the Rust JournalNode with Hadoop 3.5.0. `verify/run-gates.sh` runs the set selected for one commit. `verify/gate-selftest.sh` plants one bad count per gate and requires a nonzero exit. `--all` runs the selftest and then every gate.

## What each gate checks

| Gate | Command | What a pass means |
| --- | --- | --- |
| fmt | `cargo fmt --all -- --check` | The workspace is formatted. |
| clippy | `cargo clippy --workspace --all-targets -- -D warnings` | Clippy is clean for every crate. |
| build | `cargo build --locked --workspace` | The locked workspace builds. |
| unit | `cargo nextest run --locked --workspace -E <filter>` | The selected tests pass. |
| cross | `cargo zigbuild --workspace --target …` | The workspace links for four Linux targets. |
| portcheck | `crates/hdfs-journalnode/verify/portcheck.py --check` | Every Java method is tagged or listed as not ported, and the crash table matches. |
| crash-images | `crates/hdfs-journalnode/verify/crash-images.py` | Java answers `getJournalState` for every stopped image, including `kill -9` images. There is no cap on how many stops are kept. |
| differential | `crates/hdfs-journalnode/harness/run-differential.sh` | Java and Rust agree on the scripted calls, restarts, corrupt tails, a download of at least 100 MB, and the staged `.epoch` file is gone afterward. |
| qjm | `crates/hdfs-journalnode/harness/run-qjm-tests.sh` | `TestQuorumJournalManager` is 32/32 with the paxos failpoint armed. With the failpoint off, that one crash test fails and the harness exits nonzero. |
| namespace | `crates/hdfs-namenode/harness/run-namespace-state.sh` | Java and Rust load the same edit log onto the same formatted image. The saved namespaces match field by field, and the Rust image matches again after save and load. |
| parity | `crates/hdfs-namenode/harness/run-wire-parity.sh` | Real Hadoop 3.5.0 clients and DataNodes run the same workload against a Java NameNode and the Rust NameNode. Client results, edit-log transactions, and the saved namespace match. |
| ui | `crates/hdfs-namenode/harness/run-ui-compare.sh` | Hadoop 3.5.0 and the Rust NameNode serve the same UI paths. JMX bean names and the fields the overview, datanode, snapshot, and browse pages read are present on both. `/prom` uses Hadoop metric names. |

The separate [file checksum differential](verify/file-checksum/README.md) compares the Java client, Rust command line, WebHDFS, and HttpFS against Hadoop 3.5.0. It is run by hand and is not one of the rows above.

The four cross targets are `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, `armv7-unknown-linux-gnueabihf`, and `i686-unknown-linux-gnu`.

Rust and Java crash-image counts may differ. Java's preload snapshots every stop in one process. Rust's `strace -f` follows every thread, images only the last parsed syscall of each pause, and also fsyncs the current directory and the paxos directory. A difference is accepted only when the report contains `last-line-of-each-pause;strace-follows-threads;rust-fsyncs-directories`.

## Floors

A passing gate prints its count and fails when the count is zero or below the floor.

| Gate | Floor |
| --- | --- |
| fmt | fmt files 71 |
| clippy | clippy crates 7 |
| build | build packages 7 |
| unit | unit tests 200 when the filter is `all()` or the run is `--all`. A narrower filter fails at 0. |
| cross | cross targets 4 |
| portcheck | portcheck methods 199 and portcheck mutations 31 |
| crash-images | java images 36, rust images 42, and rust images must not be 0. kill-at-2 images 7, kill-at-5 images 13, kill-at-8 images 19, for Java and for Rust |
| differential | differential checks 7, differential bytes 104857600, and the staged `.epoch` file is absent |
| qjm | qjm tests 32. Off: exit 1 and only `testCrashBetweenSyncLogAndPersistPaxosData` fails. Armed: exit 0 and 32 pass |
| namespace | namespace fields 282 |
| datanode | datanode lines 156, random steps 4320, coverage advance-before 20, coverage advance-inside 20, coverage advance-past 20, coverage fatal 20 |
| client | client lines 20, client steps 1027, client coverage create 20, client coverage create-overwrite 20, client coverage create-exists 20, client coverage addblock 20, client coverage complete 20, client coverage complete-early 20, client coverage abandon 20, client coverage renew 20, client coverage second-writer 20, client coverage recover 20, client coverage delete-open 20, client coverage rename-open 20, client coverage client-death 20, client coverage soft-before 20, client coverage soft-inside 20, client coverage soft-past 20, client coverage hard-before 20, client coverage hard-inside 20, client coverage hard-past 20 |
| ha | ha steps 860, ha coverage to-active 20, ha coverage to-standby 20, ha coverage to-observer 20, ha coverage fence 20, ha coverage tail 20, ha coverage checkpoint 20, ha coverage jmx 20, ha coverage health 20, ha coverage monitorHealth 20, ha coverage getServiceStatus 20, ha coverage safemode 20, ha coverage safemode-active 20, ha coverage mkdir 20, ha coverage observer-write 20, ha coverage lease-open 20, ha coverage lease-failover 20, ha coverage lease-observer 20, ha coverage lease-clock 20, ha coverage volume-short 20, ha coverage volume-recover 20, ha coverage superuser-owner 20, ha coverage superuser-member 20, ha coverage superuser-plain 20, ha coverage superuser-missing 20 |
| long | long steps 420, long coverage delete 20, long coverage failover 20, long coverage mkdir 20, long coverage quota-mkdir 20, long coverage quota-set 20, long coverage replay 20, long coverage repl-safemode 20, long coverage services-down 20, long coverage services-up 20, long coverage tail 20, long coverage to-active 20, long coverage to-standby 20 |
| standby | standby steps 140, standby coverage checkpoint 20, standby coverage delete 20, standby coverage in-progress 20, standby coverage mkdir 20, standby coverage roll 20, standby coverage tail 20 |
| duration | duration cases 37 |
| merge | merge steps 120, merge coverage epoch 20, merge coverage health 20, merge coverage status 20, merge coverage to-active 20, merge coverage to-standby 20, merge coverage zkfc 20 |
| process | proc steps 340, proc coverage addblock 20, proc coverage complete 20, proc coverage create 20, proc coverage heartbeat 20, proc coverage image 20, proc coverage jmx 20, proc coverage journal 20, proc coverage lease-monitor 20, proc coverage mkdir 20, proc coverage placement 20, proc coverage register 20, proc coverage report-applied 20, proc coverage report-full 20, proc coverage report-queued 20, proc coverage roll 20, proc coverage safemode 20, proc coverage standby-write 20, proc coverage to-active 20 |
| promotion | promo steps 20, promo coverage write 20, promo coverage catchup 20, promo coverage stale 20, promo coverage lease 20, promo coverage recover 20 |
| liveness | live steps 100, live coverage standby-report 20, live coverage standby-dead 20, live coverage stale-marked 20, live coverage stale-cleared 20, live coverage dead-stale 20 |
| parity | parity checks 20 |
| ui | ui checks 155 |

## Selftest

`verify/gate-selftest.sh` does not edit the tree. For each gate it plants a failure: an empty fmt set, zero crates, zero packages, zero tests, three cross targets, an empty portcheck, a crash report with zero Rust images, a differential with no bytes, a QJM run of 31 tests, a namespace comparison of 0 fields, a datanode comparison of 0 lines, and a datanode comparison at the line floor with 0 random steps, a client comparison of 0 lines, a client walk at the line floor with 0 steps, an HA walk of 0 steps, a long-running walk of 0 steps, a standby tail of 0 steps, a process walk of 0 steps, and a liveness walk of 0 steps. Each planted failure must exit nonzero. It also checks that `classify` accepts the strace pid prefixes, and that a crash report at the floor is accepted.

`verify/run-gates.sh --all <commit>` runs this selftest before the gates.

## How to run

Put the addresses that must be unreachable in `verify/local/blocked-hosts` (one per line, not committed) or in `HDFS_RS_BLOCKED_HOSTS` (comma or space separated). The script refuses to start when both are unset. An empty `verify/local/blocked-hosts` file is the way to run with no blocked addresses: the script prints a warning and does not reject any address.

Gate logs are copied to `HDFS_RS_GATE_ROOT` when that variable is set, and otherwise to `target/gate` under the checkout.

```sh
verify/run-gates.sh <commit>
verify/run-gates.sh --all <commit>
verify/run-gates.sh --build-map --local --repo <checkout>
```

`verify/run-on-crusher.sh` is a one-line wrapper that execs `verify/run-gates.sh`.

The script checks out `~/hdfs-rs-gate/<commit>`, strips any token from that checkout's `origin` URL, and runs a Temurin 17 image with Maven, Rust, nextest, llvm-cov, and jevtest. Named volumes hold the Maven repository, the cargo registry and git db, the cargo target, and the pinned Hadoop 3.5.0 tarball. Inside the container, the guard rejects each listed address before any gate. Build and unit tests run first. When cross is selected, the four zigbuild targets run next. Crash images and the differential then run with the QJM pair. The differential work directory is removed before that gate. Logs go to `~/hdfs-rs-gate/<commit>/logs`. One summary line per gate. The process exits nonzero if any gate fails.

`--build-map --local --repo <checkout>` writes `internal/test-map/<commit>.json` in a checkout that is already present. It does not start Docker. The map is gitignored.

## Which gates a change selects

`verify/affected.sh` chooses the rows. Java and Hadoop gates are path rules.

- Docs, README, and LIMITS only: no gates.
- Harness only (`crates/hdfs-journalnode/harness/`, `crates/hdfs-journalnode/verify/`, `verify/`): build plus crash-images, differential, and qjm. Portcheck also runs when a file under `crates/hdfs-journalnode/verify/` changes.
- `.github/` or `jevtest.toml` only: no journal gates. `jevtest.toml` still runs the unit suite.
- Rust in `crates/hdfs-journalnode`: build, unit, portcheck, and the three journal gates.
- Rust in another crate: build and that crate's reached tests. Journal gates stay off. A NameNode change also runs the UI comparison.
- `--all`: every row, and the unit filter is `all()`.

GitHub CI does not pass `--all` on the first push of a branch. It diffs that push against `origin/main`, so a NameNode or DataNode branch does not start `journal-gate`. `--all` is reserved for `workflow_dispatch` with `full=true`.

Unit selection is keyless. `jevtest.toml` sets `without_jev = "reach"`. `verify/affected.sh` unsets `TYPESAFE_API_KEY` and `AI_GATEWAY_API_KEY` and passes `--no-jev --without-jev evidence`. The `select` job installs `cargo-jevtest` and restores `internal/test-map` from the latest `test-map-` cache into `HDFS_RS_TEST_MAP_DIR`. `affected.sh` prints `selection=precise`, `reach`, `all`, `harness`, or `none` and the reason.

Crate reach is `rdeps(<changed package>)`, or the `or` of those sets. When `internal/test-map/<commit>.json` is usable, the filter is that reach set intersected with tests whose covered lines meet the diff and tests the static evidence marks must-run. The map is usable when its commit is the base or newer and an ancestor of the head. Otherwise the filter is every test in the reached crates. A workspace manifest or toolchain change uses `all()`. If a map is present and `cargo jevtest` fails, CI fails the `select` job instead of falling back in silence.

`verify/build-test-map.sh` writes the map: one `cargo llvm-cov nextest` run per test. The `test-map` job runs that script on `main` pushes and on `workflow_dispatch`, then saves `internal/test-map`.

On a normal pull request the cross matrix builds `x86_64-unknown-linux-gnu` and `armv7-unknown-linux-gnueabihf`. A push to `main`, `workflow_dispatch --full`, `selection=all`, or a `Cargo.toml` / `Cargo.lock` / toolchain change builds all four targets. `verify/run-gates.sh` still builds all four.
