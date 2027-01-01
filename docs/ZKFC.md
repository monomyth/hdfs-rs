# ZooKeeper failover controller

**The standalone NameNode HA service can take over the journals.** Without `--standby --follow`, the process starts in standby and tails the shared journals. `transitionToActive` may promise a new epoch, fence, and open a segment. That is the takeover path. A process that must stay read-only is `hdfs-namenode --standby --follow`: it tails and answers `monitorHealth`, `getServiceStatus`, and `transitionToStandby`, and `transitionToActive` fails with `ServiceFailedException` before any journal write.

`hdfs-zkfc` is the Hadoop 3.5.0 failover controller for one NameNode. Building this tree does not install it; an example systemd unit is in [deploy/README.md](../deploy/README.md). It does not format ZooKeeper, and it does not fail over unless the process is running.

Java `DFSZKFailoverController` from tag `rel/release-3.5.0` remains a working rollback. The only ZooKeeper records this process writes are the ones that controller already uses.

## Election records

Parent znode: `ha.zookeeper.parent-znode` (default `/hadoop-ha`) plus the nameservice, so chip-hdfs is `/hadoop-ha/chip-hdfs`.

| Znode | Mode | Bytes |
| --- | --- | --- |
| `ActiveStandbyElectorLock` | ephemeral | `ActiveNodeInfo` |
| `ActiveBreadCrumb` | persistent | `ActiveNodeInfo` |

`ActiveNodeInfo` is `HAZKInfo.proto` on that tag. All five fields are required, in this order:

1. `nameserviceId`
2. `namenodeId`
3. `hostname` — the host string from the service address
4. `port` — `dfs.namenode.servicerpc-address` when set, otherwise `dfs.namenode.rpc-address`
5. `zkfcPort` — `dfs.ha.zkfc.port`, default 8019

The hostname this process writes is the configured service-address string. Java writes `InetSocketAddress.getHostName()`, which can be a reverse-DNS name when the configuration uses an IP. Java compares the breadcrumb with the configured NameNode by resolving both addresses (`InetSocketAddress.equals`) and refuses the record when they differ. This process does the same: a hostname and an IP that resolve to the same host match, and a breadcrumb that names a different host is refused. Fencing still uses the configured address. A breadcrumb this process writes is one Java 3.5.0 can parse. This process does not create or delete the parent znode, and it does not run `-formatZK`.

An absent `ha.zookeeper.acl` is `world:anyone:rwcda`. An explicit empty ACL is creator-all, which is what Java uses, because a new znode does not inherit its parent's ACL. `ha.zookeeper.acl` and `ha.zookeeper.auth` follow the nameservice and NameNode overrides. If `hadoop.zk.ssl.enabled` or `dfs.ha.zkfc.client.ssl.enabled` is true, the process exits instead of opening a plaintext ZooKeeper session.

The lock is the election. One session holds it. The breadcrumb names the last NameNode that was allowed to become active, so the next winner knows whom to fence if this process dies.

## One active NameNode

After this session creates `ActiveStandbyElectorLock`, the order matches Hadoop 3.5.0 `ActiveStandbyElector`:

- read `ActiveBreadCrumb`
- if it names someone else, a configured fencing method has to succeed against that NameNode
- write this NameNode's breadcrumb
- promise a higher journal epoch on a majority of each shared edit stream
- call `transitionToActive`

`transitionToActive` uses `REQUEST_BY_ZKFC`. The session generation is sampled immediately before that call. A session-loss watcher bumps the generation. If it changed when the call returns, the local NameNode is asked to stand down and this process does not report active. The pause between that sample and the call is the same one Java's ZKFC accepts. Fencing and the journal epoch keep it from committing edits: a writer on an older epoch is refused by the JournalNode. If the fence fails, the lock is released and this process does not become active. A health failure quits the election but leaves the breadcrumb, so the next winner still fences this host.

`dfs.ha.fencing.methods` is read for the NameNode named by the breadcrumb. The process refuses to start unless each other NameNode has a hard fence: `sshfence` (process kill over ssh) or `shell`. The configured methods are logged at startup. A graceful `transitionToStandby` is attempted first, matching Hadoop 3.5.0 `FailoverController.tryGracefulFence`. If that RPC succeeds, the fence is done. If the peer NameNode is unreachable, the graceful attempt fails and the hard method runs. `sshfence` runs `fuser -v -k -n tcp <rpc-port>` over SSH, with `BatchMode=yes` and `StrictHostKeyChecking=no`, matching Hadoop 3.5.0's JSch settings. Exit 0 means a process was killed. Exit 1 is success only when `ss -ltn` lists sockets and the NameNode port is absent. A missing or failed listing is not a fence. If the peer host itself is unreachable, SSH fails and this process does not become active. `shell` runs `bash -e -c` and succeeds only when that command exits 0. The command sees the Hadoop configuration with `.` and `-` replaced by `_`, then `target_host`, `target_port`, `target_address`, `target_nameserviceid`, and `target_namenodeid`. One command is used for both targets. Two comma-separated commands are parsed and then rejected: `ZKFailoverController.doFence` does not set the HA target state, and `ShellCommandFencer` throws in that case rather than running the first command. More than two commands is rejected at startup. The target host and port have to name the configured service address for the breadcrumb's ids, after resolving both hosts. This process will not SSH an address that is not in the local configuration.

Before `transitionToActive`, the controller reads `getJournalState` from `dfs.namenode.shared.edits.dir` and calls `newEpoch` with one plus the highest promised epoch. A write quorum has to store it. `Journal.checkRequest` then rejects a `journal` call from the previous epoch, so a demoted NameNode cannot append even if its process is still alive. A promise stored by fewer than a majority is not a fence, and this process does not become active. The namespace in that `newEpoch` comes from `current/VERSION` under `dfs.namenode.name.dir`. The process exits at startup when that file is missing.

Immediately before `transitionToActive`, the controller writes a promotion token (session generation and session id) to `dfs.ha.zkfc.promotion-token`, or to a file under the temporary directory when that key is unset. The bytes in `ActiveBreadCrumb` stay `ActiveNodeInfo`. A Rust NameNode calls back through the controller before `recoverUnclosedStreams` and before a new journal epoch, and refuses when that session no longer holds the lock. A Java NameNode has no such callback; the hard fence has to have killed it.

An observer does not join the election and is not asked to become active or standby. After a promotion, a lost lock or an expired session stands the local NameNode down before this process reports success.

The controller listens on `dfs.ha.zkfc.port` and serves Hadoop 3.5.0 `ZKFCProtocol`: `cedeActive` and `gracefulFailover`. Before either call, the server applies the same check as `DFSZKFailoverController.checkRpcAdminAccess`: the caller must be listed in `dfs.cluster.administrators` (`DFSConfigKeys.DFS_ADMIN`) or be the ZKFC login user. Anyone else is refused with `AccessControlException`. A graceful failover asks the other controllers to cede, waits until this node holds the lock and is active, then tells the old controller it may rejoin. Health checks call `getServiceStatus` and then `monitorHealth`. `HealthCheckFailedException` is unhealthy. Any other failure is not responding. Either one quits the election and leaves the breadcrumb. The parent znode must already exist. This process does not run `-formatZK`. `hdfs haadmin -failover <from> <to>` asks the target's ZKFC for a graceful failover when `dfs.ha.automatic-failover.enabled` is true. Otherwise it performs manual standby and active transitions.

Health identity follows Hadoop SIMPLE: `HADOOP_USER_NAME` if set, otherwise `USER`. The NameNode accepts HA RPCs from its own process user.

`two_actives_cannot_both_win` searches join, expiry, poll, quit, and a fence that fails for two electors on one lock. No reachable state has two active NameNodes.

## Boot, later

Do not install this unit, do not reload systemd, and do not enable it as part of landing the code. The unit file, the per-board `--namenode-id` environment file, and the rollback steps are in [deploy/README.md](../deploy/README.md).
