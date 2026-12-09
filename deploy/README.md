# DataNode systemd unit

`hdfs-rs-datanode.service` is the shared unit. Each host adds `hdfs-rs-datanode.service.d/boot.conf`. On a node those paths are `/etc/systemd/system/hdfs-rs-datanode.service` and `/etc/systemd/system/hdfs-rs-datanode.service.d/boot.conf`.

The drop-in sets:

- `RequiresMountsFor` to that host's data directory
- `Conflicts=hdfs@datanode.service`
- `Wants=network-online.target` and `After=network-online.target`
- `Restart=on-failure`
- `RestartSec=10`

`systemctl enable hdfs-rs-datanode` uses `WantedBy=multi-user.target`. A converted node boots into the Rust unit when `hdfs-rs-datanode` is enabled and `hdfs@datanode` is disabled.

## Data directory

| Host | `RequiresMountsFor` | Directory |
| --- | --- | --- |
| chip009 | `/var/lib/hadoop-hdfs/data` | in-place Java directory |
| chip010 | `/data/hdfs-rs` | empty directory |

chip009's drop-in is `deploy/chip009/hdfs-rs-datanode.service.d/boot.conf`. chip010's drop-in is `deploy/chip010/hdfs-rs-datanode.service.d/boot.conf`.

Copy the matching drop-in to `/etc/systemd/system/hdfs-rs-datanode.service.d/boot.conf`, then:

```sh
systemctl daemon-reload
systemctl disable hdfs@datanode
systemctl enable hdfs-rs-datanode
```

## Rollback

Disable the Rust unit and re-enable the Java unit:

```sh
systemctl disable hdfs-rs-datanode
systemctl enable hdfs@datanode
```

Those two commands change which unit is enabled for the next boot.
