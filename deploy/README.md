# DataNode systemd unit

`hdfs-rs-datanode.service` is the shared unit. A host adds
`hdfs-rs-datanode.service.d/boot.conf`. On the machine those paths are
`/etc/systemd/system/hdfs-rs-datanode.service` and
`/etc/systemd/system/hdfs-rs-datanode.service.d/boot.conf`.

The drop-in sets:

- `RequiresMountsFor` to that host's data directory
- `Conflicts=hdfs@datanode.service`
- `Wants=network-online.target` and `After=network-online.target`
- `Restart=on-failure`
- `RestartSec=10`

`systemctl enable hdfs-rs-datanode` uses `WantedBy=multi-user.target`.
A converted node boots into the Rust unit when `hdfs-rs-datanode` is
enabled and `hdfs@datanode` is disabled. Leave the Java JournalNode,
NameNode, and ZKFC units alone.

## Example drop-ins

These are examples. Change `RequiresMountsFor` to the directory on the
host. They are not a record of any particular machine.

| Example | `RequiresMountsFor` | Directory |
| --- | --- | --- |
| [example-inplace](example-inplace/hdfs-rs-datanode.service.d/boot.conf) | `/var/lib/hadoop-hdfs/data` | an existing Java directory |
| [example-empty](example-empty/hdfs-rs-datanode.service.d/boot.conf) | `/srv/hdfs-rs/data` | an empty directory |

## Install

Copy the unit before the drop-in. Enable Rust before disabling Java.

```sh
install -m 0644 deploy/hdfs-rs-datanode.service /etc/systemd/system/hdfs-rs-datanode.service
install -D -m 0644 deploy/example-inplace/hdfs-rs-datanode.service.d/boot.conf /etc/systemd/system/hdfs-rs-datanode.service.d/boot.conf
systemctl daemon-reload
systemctl enable hdfs-rs-datanode
systemctl disable hdfs@datanode
systemctl is-enabled hdfs-rs-datanode hdfs@datanode
```

Use `deploy/example-empty/...` instead when the data directory is empty. Fresh directories are formatted in the Hadoop 3.5.0 Java layout (`current/VERSION` and `current/BP-*/current/VERSION`) on the first NameNode handshake, so rollback to `hdfs@datanode` works on both adopted and freshly formatted directories.
After `daemon-reload`, `systemctl is-enabled` should print `enabled` and
then `disabled`.

Set `HDFS_RS_DATANODE_UUID` to the Java `datanodeUuid` when the transfer
address is already a DataNode. A new UUID at that address makes the
NameNode drop the old replicas.

## Rollback

Disable the Rust unit and re-enable the Java unit:

```sh
systemctl disable hdfs-rs-datanode
systemctl enable hdfs@datanode
```

Those two commands change which DataNode unit is enabled for the next boot.
Leave the Java JournalNode, NameNode, and ZKFC units alone.

## ZKFC

Not installed. Do not copy the unit, do not reload systemd, and do not enable it. Nothing here fails over.

`deploy/hdfs-rs-zkfc.service` is what a later reboot would start. The Java unit stays `hdfs@zkfc.service`. Leave that unit installed. Rollback, after a later install, disables Rust and re-enables Java:

```sh
systemctl disable hdfs-rs-zkfc
systemctl enable hdfs@zkfc
```

The unit sets `Conflicts=hdfs@zkfc.service`, `Wants=network-online.target`, `After=network-online.target`, `Restart=on-failure`, and `RestartSec=10`. It loads Hadoop XML from `HADOOP_CONF_DIR=/etc/hadoop-chip-ha`, which is the HA configuration on the chip boards. `/opt/hadoop/etc/hadoop` leaves automatic failover off.

The boards do not set `dfs.ha.namenode.id`. Each board needs `/etc/default/hdfs-rs-zkfc` with `HDFS_RS_NAMENODE_ID=nn1` on chip001 or `HDFS_RS_NAMENODE_ID=nn2` on chip002. The unit passes that value as `--namenode-id`. `deploy/hdfs-rs-zkfc.default` is the example file. ZKFC has no data directory. The election records stay in ZooKeeper. See `docs/ZKFC.md`.
