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

`hdfs dfs` implements `-ls`, `-put`, `-get`, `-mkdir`, `-rm`, `-cat`,
`-setrep`, `-mv`, `-cp`, `-chmod`, `-chown`, `-chgrp`, `-du`, `-count`,
`-stat`, `-test`, `-touchz`, `-touch`, `-rmdir`, `-tail`, `-head`, and
`-appendToFile`. `-touch` cannot update timestamps because the NameNode
does not serve `setTimes`.

`hdfs fsck` talks to the active NameNode HTTP `/fsck` endpoint. `-delete` removes only closed corrupt files. `-move` relocates those files under `/lost+found`. Snapshot, storage-policy, maintenance, erasure-coding, upgrade-domain, and `-replicate` flags stay unimplemented.

`hdfs dfsadmin` implements `-report`, `-safemode`, `-rollEdits`, `-setQuota`, `-clrQuota`, `-setSpaceQuota`, and `-clrSpaceQuota`.

## What this repository is not

It is not a full Hadoop distribution. There is no YARN, no router-based
federation, and no claim that every Hadoop feature has a Rust path.
Rollback of a DataNode is the Java unit, described in the README.
