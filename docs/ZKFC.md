# ZooKeeper failover controller

`hdfs-zkfc` is the Hadoop 3.5.0 failover controller for one NameNode. It is not installed by this tree. Starting it is a later change. It does not format ZooKeeper, and it does not fail over unless the process is running.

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
3. `hostname` — the host string from `dfs.namenode.rpc-address.<ns>.<id>`
4. `port` — the NameNode RPC port
5. `zkfcPort` — `dfs.ha.zkfc.port`, default 8019

The hostname is the configured string, not a reverse-DNS name. Java compares that address with the NameNode it has configured for the same ids and refuses the record when they differ. A breadcrumb this process writes is one Java 3.5.0 can parse. This process does not create or delete the parent znode, and it does not run `-formatZK`.

The lock is the election. One session holds it. The breadcrumb names the last NameNode that was allowed to become active, so the next winner knows whom to fence if this process dies.

## One active NameNode

A contender may call `transitionToActive` on the local NameNode only when all of the following are true:

- this session owns `ActiveStandbyElectorLock`
- if the breadcrumb names someone else, a configured fencing method has succeeded against that NameNode
- the breadcrumb has been updated to this NameNode
- this session still owns the lock after the fence

`transitionToActive` uses `REQUEST_BY_ZKFC`. If the lock is lost during that call, the local NameNode is asked to stand down. If the fence fails, the lock is released and this process does not become active. A health failure quits the election but leaves the breadcrumb, so the next winner still fences this host.

`dfs.ha.fencing.methods` is required. A graceful `transitionToStandby` is attempted and is not treated as success by itself: the old process can still apply a later transition. `sshfence` runs `fuser -v -k -n tcp <rpc-port>` over SSH, with `BatchMode=yes` and `StrictHostKeyChecking=no`, matching Hadoop 3.5.0's JSch settings. Exit 0 means a process was killed. Exit 1 is success only when `ss` or `nc` on the target then shows the port is closed. `shell` runs `bash -e -c` and succeeds only when that command exits 0. The target host and port have to match the configured NameNode for the breadcrumb's ids. This process will not SSH an address that is not in the local configuration.

The ZKFC RPC port is written into the breadcrumb so Java can read it. This process does not serve that RPC. Automatic failover fences through `HAServiceProtocol` and the configured fence method. `hdfs haadmin -failover` stays refused in this client.

`two_actives_cannot_both_win` searches join, expiry, poll, quit, and a fence that fails for two electors on one lock. No reachable state has two active NameNodes.

## Boot, later

Do not install this unit, do not reload systemd, and do not enable it as part of landing the code. The unit file and the rollback steps are in [deploy/README.md](../deploy/README.md).
