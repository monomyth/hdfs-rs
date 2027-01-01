# Limits

This file is what hdfs-rs does not do. Java HDFS does most of these.
Where this tree refuses them, that is open work here, not a limit Java shares.

## NameNode

Without flags or configured shared edits, `hdfs-namenode` loads
configuration and exits. It does not listen, and it does not serve client
RPC.

`hdfs-namenode --standby` reads a journal quorum, or local `--journal`
directories, and writes one `fsimage_<txid>`. `--standby --follow` keeps
tailing the journals. Neither checkpoint mode takes the journal lock, rolls a
segment, or becomes active.

Without `--standby`, the NameNode serves high availability when
`dfs.namenode.shared.edits.dir` is a `qjournal://` address or when
`--journal` directories are given. It starts as standby and follows the
journals. On `transitionToActive` it recovers unclosed journal segments,
takes a new journal epoch, and serves client and DataNode RPC.

The checkpoint fails closed. If an edit or an image carries something it
cannot rebuild, it writes no new image. Replay applies storage-type quotas,
cache pools, ACLs, extended attributes, snapshots, delegation tokens,
storage policies, erasure-coding policy edits, and erasure-coded files with
striped blocks. It refuses any other opcode it does not apply.

Checkpoints read only uncompressed images. Loading an image refuses the
`INODE_SUB`, `INODE_DIR_SUB`, `INODE_REFERENCE_SUB`, and `EXTENDED_ACL`
sections, as well as unknown sections. A partial image is not published over
a Java checkpoint.

Appending to a file whose last block is in a snapshot starts a new block.
Hadoop `FSDirAppendOp.prepareFileForAppend` reuses the last block unless
`NEW_BLOCK` is set or the block is full, and the DataNode copies that replica
before changing it, so the snapshot keeps the old bytes. Here the DataNode
cannot yet keep the snapshot's copy of a reused block across an append: reusing
it made the snapshot unreadable. The appended file's content is correct either
way; only the block layout differs. With `NEW_BLOCK` both behave the same.

## DataNode

The DataNode reserves disk space for each replica being written. Hadoop's round-robin volume chooser additionally requires 1 GiB of free space by default. Here that extra margin is zero unless dfs.datanode.round-robin-volume-choosing-policy.additional-available-space is set, so DataNodes on 512 MB boards can accept writes. Unlike Hadoop 3.5.0, a write that grows past its reserved block length extends the reservation or fails, and checksum metadata must also fit on disk.

Registering a new DataNode UUID at a transfer address the NameNode already
knows makes the NameNode drop that node's replicas. The process reuses an
identifier already stored in its data directory. Without one, it refuses to
mint a UUID unless `HDFS_RS_DATANODE_UUID` is set to the existing
`datanodeUuid`, or `HDFS_RS_NEW_DATANODE=1` is set for an address that is
not already a DataNode.

Fresh data directories format in the Hadoop 3.5.0 Java layout by default. Existing legacy native directories (`dnid` / `blocks/` without `current/VERSION`) remain on the legacy native layout without automatic live-data migration.

Authentication defaults to Hadoop `SIMPLE`; PQE is optional. Kerberos is not implemented.

Under simple authentication with block tokens enabled, `getReplicaVisibleLength`
verifies a block token when the caller presents one and rejects an invalid token
or a token for another block. It allows a call without a token, unlike Java
Hadoop, because stock Java clients send that token only through DIGEST-MD5 SASL,
which is not supported. Under PQE with block tokens enabled, a client must
present a valid READ block token. With block tokens disabled (the default), the
call requires no token.

## JournalNode

`hdfs-journalnode` serves Hadoop 3.5.0 `QJournalProtocol`, and
`hdfs dfsadmin -rollEdits` can ask a NameNode to roll.

Remote `format` with `force=true` (`hdfs namenode -format -force`) behaves like
Hadoop 3.5.0 in SIMPLE mode. Under PQE the JournalNode refuses a remote force
format; format the journal storage locally instead. The background syncer
installs a missing finalized segment that keeps its `0xff` preallocation
padding, as Java `JournalNodeSyncer` does.

## ZKFC

`hdfs-zkfc` monitors health, joins the ZooKeeper election, serves
`ZKFCProtocol` to `dfs.cluster.administrators` and the ZKFC login user, and
fences with a graceful standby transition or with `sshfence` / `shell`, then
promises a higher journal epoch, so a demoted NameNode cannot keep appending.
`hdfs haadmin -failover` asks the target's ZKFC for a graceful failover when
`dfs.ha.automatic-failover.enabled` is true, and performs manual standby and
active transitions otherwise. Each peer must have a hard fencing method
configured. It does not format ZooKeeper and needs an existing parent
ZooKeeper path. Kerberos and ZooKeeper TLS are not implemented.

## Client

`hdfs dfs` implements the Hadoop 3.5.0 verbs and flags that current
ClientProtocol and DataTransfer RPCs can serve, including path globbing,
`-df`, `-getmerge`, `-find`, `-text` for plain and gzip files, `-checksum`
via DataNode `OP_BLOCK_CHECKSUM`, `-truncate`, `-concat`, `-setrep`, `-touch`, `-expunge`, snapshots, ACLs, and extended attributes.

Storage policies are managed with `hdfs storagepolicies`. When `fs.trash.interval`
is positive (in minutes), `hdfs dfs -rm` moves files to trash unless
`-skipTrash` is given. `hdfs dfs -expunge [-immediate]` is implemented.

Still not implemented in the Rust command line:

- `-ls -e`, `-count -e`: the Rust client rejects these flags. `hdfs ec -listPolicies` lists erasure-coding policies, and `hdfs ec -getPolicy -path <path>` shows the policy of a path.
- `-count -t` storage-type quotas: the NameNode stores these quotas and `getContentSummary` returns type quota infos, but the Rust client rejects `-t`
- `-find -L` / `-H` symlink follow, and other find expressions (`-print`, `-name`, `-iname`, `-print0` are implemented)
- `-text` SequenceFile and Avro decoding
- `-put -l` lazy persist: the flag is accepted and ignored, and no lazy-persist storage policy is applied
- `-appendToFile` of a directory source
- `-moveToLocal` is implemented as get plus remote delete; Java 3.5.0 itself still prints "Not implemented yet"

`hdfs fsck` talks to the active NameNode HTTP `/fsck` endpoint. `-files`, `-blocks`, `-locations`, `-racks`, `-replicaDetails`, `-maintenance`, `-includeSnapshots`, `-openforwrite`, `-list-corruptfileblocks`, `-showprogress`, `-blockId`, `-delete` (closed corrupt files only), and `-move` (closed corrupt files to `/lost+found`) are implemented. The `-storagepolicies`, `-ec`, `-upgradedomains`, and `-replicate` flags stay unimplemented, although storage policies and erasure coding themselves are implemented.

`hdfs dfsadmin` implements `-report` (with `-live`, `-dead`, `-decommissioning`, `-enteringmaintenance`, `-inmaintenance` filters), `-safemode` (`get|enter|leave|wait|forceExit`), `-saveNamespace`, `-refreshNodes`, `-printTopology`, `-rollEdits`, `-setQuota`, `-clrQuota`, `-setSpaceQuota`, `-clrSpaceQuota`, `-setBalancerBandwidth`, `-getBalancerBandwidth`, `-refreshNamenodes`, `-deleteBlockPool`, `-shutdownDatanode`, `-evictWriters`, `-getDatanodeInfo`, `-triggerBlockReport`, `-reconfig datanode|namenode`, `-refreshServiceAcl`, `-refreshUserToGroupsMappings`, `-refreshSuperUserGroupsConfiguration`, `-refreshCallQueue`, `-refresh`, `-listOpenFiles`, `-metasave`, `-fetchImage`, `-allowSnapshot`, and `-disallowSnapshot`. `-refreshUserToGroupsMappings` clears the NameNode user-to-groups cache and `-refreshSuperUserGroupsConfiguration` reloads `dfs.permissions.superusergroup` from the configured site files (and clears the group cache); `-refreshServiceAcl` returns Hadoop's `IOException: Service Level Authorization not enabled!` because `hadoop-policy.xml` service-level authorization is not implemented, and `-refreshCallQueue` returns `UnsupportedOperationException` because a reloadable Hadoop FairCallQueue is not implemented.

## WebHDFS

NameNode and DataNode serve `/webhdfs/v1/` with Hadoop 3.5.0 `RemoteException`
JSON (including `javaClassName` and `ExceptionHandler` status codes), 307
Temporary Redirects (and `noredirect=true`) to DataNodes for `CREATE`,
`APPEND`, `OPEN`, and `GETFILECHECKSUM`, and `hdfs dfs` `webhdfs://` URI
dispatch.

The following counts are for the NameNode WebHDFS endpoint.

Supported WebHDFS operations (58 of 65 Hadoop 3.5.0 ops match Hadoop):
- GET (27 of 30): `OPEN`, `GETFILESTATUS`, `GETFILELINKSTATUS`, `LISTSTATUS`,
  `LISTSTATUS_BATCH`, `GETCONTENTSUMMARY`, `GETQUOTAUSAGE`,
  `GETFILECHECKSUM`, `GETHOMEDIRECTORY`, `GETDELEGATIONTOKEN`,
  `GET_BLOCK_LOCATIONS`, `GETFILEBLOCKLOCATIONS`, `GETACLSTATUS`,
  `CHECKACCESS`, `GETXATTRS`, `LISTXATTRS`, `GETTRASHROOT`,
  `GETTRASHROOTS`, `GETALLSTORAGEPOLICY`, `GETSTORAGEPOLICY`,
  `GETSERVERDEFAULTS`, `GETLINKTARGET`, `GETSTATUS`,
  `GETSNAPSHOTDIFF`, `GETSNAPSHOTDIFFLISTING`,
  `GETSNAPSHOTTABLEDIRECTORYLIST`, `GETSNAPSHOTLIST`.
- PUT (25 of 28): `CREATE`, `MKDIRS`, `CREATESYMLINK`, `RENAME` (with
  `renameoptions`), `SETREPLICATION`, `SETOWNER`, `SETPERMISSION`,
  `SETTIMES`, `RENEWDELEGATIONTOKEN`, `CANCELDELEGATIONTOKEN`, `SETACL`,
  `MODIFYACLENTRIES`, `REMOVEACLENTRIES`, `REMOVEDEFAULTACL`, `REMOVEACL`,
  `SETXATTR`, `REMOVEXATTR`, `SETQUOTA`, `SETQUOTABYSTORAGETYPE`,
  `ALLOWSNAPSHOT`, `DISALLOWSNAPSHOT`, `CREATESNAPSHOT`, `RENAMESNAPSHOT`,
  `SETSTORAGEPOLICY`, `SATISFYSTORAGEPOLICY`.
- POST (4 of 5): `APPEND`, `CONCAT`, `TRUNCATE`, `UNSETSTORAGEPOLICY`.
- DELETE (2 of 2): `DELETE`, `DELETESNAPSHOT`.

`GETFILESTATUS`, `LISTSTATUS`, `OPEN`, and `GETFILECHECKSUM` resolve
Hadoop `.snapshot` paths the same way the RPC `getFileInfo` and
`getListing` calls do. `GETCONTENTSUMMARY` reports the snapshot counts
from the same `snapshot_content_summary` used by RPC.

Answered, but not matching a default Hadoop 3.5.0 cluster (3 of 65, not counted):
- `GETECPOLICIES` returns `{"ErasureCodingPolicies":{"ErasureCodingPolicyInfo":null}}`.
  A default cluster lists the built-in policies (`RS-6-3-1024k`, `RS-3-2-1024k`,
  `RS-LEGACY-6-3-1024k`, `XOR-2-1-1024k`, `RS-10-4-1024k`).
- `GETECCODECS` returns `{"ErasureCodingCodecs":{}}`. A default cluster lists
  the registered codecs and their coders.
- `GETECPOLICY` returns `{"ErasureCodingPolicy":null}` for every existing
  path. That is what a default cluster returns for a replicated file or
  directory, but not for a path with an erasure-coding policy. The RPC
  `getErasureCodingPolicy` and `hdfs ec -getPolicy` return the actual policy.

`GETSTORAGEPOLICY` returns the stored policy, `HOT` when none is set, and
`GETALLSTORAGEPOLICY` lists the eight built-in policies.

Every WebHDFS write goes through `run_write_op`: it is refused on a standby
NameNode and in safe mode, and its edits are appended to the edit log or the
journal quorum and synced, the same as the RPC path. `CREATE` and `APPEND`
are redirected to a DataNode, which performs them through NameNode RPC.

Remaining WebHDFS operations (4 of 65) return 400 `UnsupportedOperationException`.
The NameNode serves these changes through RPC and `hdfs ec`, but not through
WebHDFS:
- Erasure coding writes: `ENABLEECPOLICY`, `DISABLEECPOLICY`, `SETECPOLICY`,
  `UNSETECPOLICY`.

## HttpFS

`hdfs-httpfs` refuses the erasure-coding operations `GETECPOLICY`,
`GETECPOLICIES`, `GETECCODECS`, `SETECPOLICY`, and `UNSETECPOLICY`.

## What this repository is not

It is not a full Hadoop distribution. There is no YARN, no router-based
federation, and no claim that every Hadoop feature has a Rust path.
Rollback of a DataNode is the Java unit, described in the README.

## Erasure coding

Appending to an erasure-coded file returns `UnsupportedOperationException`.
