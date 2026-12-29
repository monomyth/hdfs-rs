# Limits

This file is what hdfs-rs does not do. Java HDFS does most of these.
Where this tree refuses them, that is open work here, not a limit Java shares.

## NameNode

`hdfs-namenode` with no extra flags loads configuration and exits. It does
not listen, and it does not serve client RPC.

`hdfs-namenode --standby` can read a journal quorum and write one
`fsimage_<txid>`. It does not take the journal lock, roll a segment, or
become active. It has not been started. PR 13, which recovers unclosed
edits and takes over, is unmerged and has not been started.

The checkpoint fails closed. If an edit or an image carries something it
cannot rebuild, it writes no new image. Java stores all of the following.
They are open work in this tree:

- ACLs
- extended attributes (xattrs)
- snapshots
- erasure-coding policies

The same fail-closed path also refuses storage-type quotas, cache pools,
striped block ids, and copy-on-truncate. An opcode the standby does not
apply is an error. A partial image is not published over a Java checkpoint.

## DataNode

The DataNode at commit `23a675b` was deployed on the boards that answered.
One board never answered.

Registering a new DataNode UUID at a transfer address the NameNode already
knows makes the NameNode drop that node's replicas. The process refuses to
mint a UUID unless `HDFS_RS_DATANODE_UUID` is set to the Java id, or
`HDFS_RS_NEW_DATANODE=1` is set for an address that is not already a
DataNode.

Authentication is Hadoop `SIMPLE`. Kerberos is not implemented.

## JournalNode

Main includes a JournalNode that serves Hadoop 3.5.0 `QJournalProtocol`,
and `hdfs dfsadmin -rollEdits` can ask a NameNode to roll. The journals
that are actually serving were rolled back to Java. Rust is not running
them. PR 16 is open and is not deployed. Do not read this repository as
"the journals are on Rust."

## ZKFC

`hdfs-zkfc` is in this tree and is not installed. Java ZKFC stays in charge
of failover until that process is started. When it runs, it monitors health,
joins the ZooKeeper election, serves `ZKFCProtocol` to `dfs.cluster.administrators`
and the ZKFC login user, and fences with a
graceful standby transition or with `sshfence` / `shell`, then promises a
higher journal epoch, so a demoted NameNode cannot keep appending.
`hdfs haadmin -failover` is still refused. Kerberos and ZooKeeper TLS are
not implemented.

## Client

`hdfs dfs` implements the Hadoop 3.5.0 verbs and flags that current
ClientProtocol and DataTransfer RPCs can serve, including path globbing,
`-df`, `-getmerge`, `-find`, `-text` for plain and gzip files, `-checksum`
via DataNode `OP_BLOCK_CHECKSUM`, `-truncate`, and `-concat`.

Still not implemented, because the NameNode or DataNode does not serve the
needed RPC or feature:

- `-touch -a`, `-touch -m`, `-touch -t`: NameNode `setTimes`
- `-setrep` wait already works; snapshot-aware `-du -x` / `-count -x` are accepted as no-ops
- `-expunge`: trash is not enabled (`dfs.namenode.trash` / trash interval)
- `-createSnapshot`, `-deleteSnapshot`, `-renameSnapshot`, `-lsSnapshottableDir`: snapshot RPCs
- `-getfacl`, `-setfacl`: ACL RPCs
- `-getfattr`, `-setfattr`: xattr RPCs
- `-setStoragePolicy`, `-getStoragePolicy`, `-unsetStoragePolicy`: storage-policy RPCs
- `-ls -e`, `-count -e`, erasure-coding policy listing: EC policy RPCs
- `-count -t` storage-type quotas: type quota infos
- `-count -s` snapshot counts
- `-find -L` / `-H` symlink follow, and other find expressions (`-print`, `-name`, `-iname`, `-print0` are implemented)
- `-text` SequenceFile and Avro decoding
- `-put -l` lazy persist
- `-cp -p` timestamps (permission and owner are preserved; `setTimes` is missing)
- `-appendToFile` of a directory source
- `-moveToLocal` is implemented as get plus remote delete; Java 3.5.0 itself still prints "Not implemented yet"

`hdfs fsck` talks to the active NameNode HTTP `/fsck` endpoint. `-files`, `-blocks`, `-locations`, `-racks`, `-replicaDetails`, `-maintenance`, `-openforwrite`, `-list-corruptfileblocks`, `-showprogress`, `-blockId`, `-delete` (closed corrupt files only), and `-move` (to `/lost+found`) are implemented. Snapshot, storage-policy, erasure-coding, upgrade-domain, and `-replicate` flags stay unimplemented.

`hdfs dfsadmin` implements `-report` (with `-live`, `-dead`, `-decommissioning`, `-enteringmaintenance`, `-inmaintenance` filters), `-safemode` (`get|enter|leave|wait|forceExit`), `-saveNamespace`, `-refreshNodes`, `-printTopology`, `-rollEdits`, `-setQuota`, `-clrQuota`, `-setSpaceQuota`, `-clrSpaceQuota`, `-setBalancerBandwidth`, `-getBalancerBandwidth`, `-refreshNamenodes`, `-deleteBlockPool`, `-shutdownDatanode`, `-evictWriters`, `-getDatanodeInfo`, `-triggerBlockReport`, `-reconfig datanode|namenode`, `-refreshServiceAcl`, `-refreshUserToGroupsMappings`, `-refreshSuperUserGroupsConfiguration`, `-refreshCallQueue`, `-refresh`, `-listOpenFiles`, `-metasave`, and `-fetchImage`.

## WebHDFS

NameNode and DataNode serve `/webhdfs/v1/` with Hadoop 3.5.0 `RemoteException`
JSON (including `javaClassName` and `ExceptionHandler` status codes), 307
Temporary Redirects (and `noredirect=true`) to DataNodes for `CREATE`,
`APPEND`, `OPEN`, and `GETFILECHECKSUM`, and `hdfs dfs` `webhdfs://` URI
dispatch.

Implemented WebHDFS operations (49 of 65 Hadoop 3.5.0 ops):
- GET (26 of 30): `OPEN`, `GETFILESTATUS`, `GETFILELINKSTATUS`, `LISTSTATUS`,
  `LISTSTATUS_BATCH`, `GETCONTENTSUMMARY`, `GETQUOTAUSAGE`,
  `GETFILECHECKSUM`, `GETHOMEDIRECTORY`, `GETDELEGATIONTOKEN`,
  `GET_BLOCK_LOCATIONS`, `GETFILEBLOCKLOCATIONS`, `GETACLSTATUS`,
  `CHECKACCESS`, `GETXATTRS`, `LISTXATTRS`, `GETTRASHROOT`,
  `GETTRASHROOTS`, `GETALLSTORAGEPOLICY`, `GETSTORAGEPOLICY`,
  `GETECPOLICY`, `GETECPOLICIES`, `GETECCODECS`, `GETSERVERDEFAULTS`,
  `GETLINKTARGET`, `GETSTATUS`.
- PUT (19 of 28): `CREATE`, `MKDIRS`, `CREATESYMLINK`, `RENAME` (with
  `renameoptions`), `SETREPLICATION`, `SETOWNER`, `SETPERMISSION`,
  `SETTIMES`, `RENEWDELEGATIONTOKEN`, `CANCELDELEGATIONTOKEN`, `SETACL`,
  `MODIFYACLENTRIES`, `REMOVEACLENTRIES`, `REMOVEDEFAULTACL`, `REMOVEACL`,
  `SETXATTR`, `REMOVEXATTR`, `SETQUOTA`, `SETQUOTABYSTORAGETYPE`.
- POST (3 of 5): `APPEND`, `CONCAT`, `TRUNCATE`.
- DELETE (1 of 2): `DELETE`.

Remaining WebHDFS operations (16 of 65) return 400 `UnsupportedOperationException`
until their NameNode server-side features land:
- Snapshots: `ALLOWSNAPSHOT`, `DISALLOWSNAPSHOT`, `CREATESNAPSHOT`,
  `RENAMESNAPSHOT`, `DELETESNAPSHOT`, `GETSNAPSHOTDIFF`,
  `GETSNAPSHOTDIFFLISTING`, `GETSNAPSHOTTABLEDIRECTORYLIST`,
  `GETSNAPSHOTLIST`.
- Storage policy writes: `SETSTORAGEPOLICY`, `UNSETSTORAGEPOLICY`,
  `SATISFYSTORAGEPOLICY`.
- Erasure coding writes: `ENABLEECPOLICY`, `DISABLEECPOLICY`, `SETECPOLICY`,
  `UNSETECPOLICY`.

## What this repository is not

It is not a full Hadoop distribution. There is no YARN, no router-based
federation, and no claim that every Hadoop feature has a Rust path.
Rollback of a DataNode is the Java unit, described in the README.
