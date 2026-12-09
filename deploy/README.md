# DataNode systemd unit

`hdfs-rs-datanode.service` is the shared unit. Each host adds `hdfs-rs-datanode.service.d/boot.conf`. On a node those paths are `/etc/systemd/system/hdfs-rs-datanode.service` and `/etc/systemd/system/hdfs-rs-datanode.service.d/boot.conf`.

The drop-in sets:

- `RequiresMountsFor` to that host's data directory
- `Conflicts=hdfs@datanode.service`
- `Wants=network-online.target` and `After=network-online.target`
- `Restart=on-failure`
- `RestartSec=10`

`systemctl enable hdfs-rs-datanode` uses `WantedBy=multi-user.target`. A converted node boots into the Rust unit when `hdfs-rs-datanode` is enabled and `hdfs@datanode` is disabled. Leave `hdfs@journalnode` alone.

## Data directory

| Host | `RequiresMountsFor` | Directory |
| --- | --- | --- |
| chip009 | `/var/lib/hadoop-hdfs/data` | in-place Java directory |
| chip010 | `/data/hdfs-rs` | empty directory |

chip009's drop-in is `deploy/chip009/hdfs-rs-datanode.service.d/boot.conf`. chip010's drop-in is `deploy/chip010/hdfs-rs-datanode.service.d/boot.conf`. On chip009, `/var/lib/hadoop-hdfs/data` is a bind mount of `/data/hdfs` on `/dev/sda1`, not a symlink.

## Install

Copy `deploy/hdfs-rs-datanode.service` into `/etc/systemd/system/` before the drop-in. The unit in git has no `[Install]` until this PR, so `systemctl enable hdfs-rs-datanode` on the old unit exits 0 and enables nothing, and a reboot starts neither DataNode.

Enable `hdfs-rs-datanode` before disabling `hdfs@datanode`. On chip009:

```sh
install -m 0644 deploy/hdfs-rs-datanode.service /etc/systemd/system/hdfs-rs-datanode.service
install -D -m 0644 deploy/chip009/hdfs-rs-datanode.service.d/boot.conf /etc/systemd/system/hdfs-rs-datanode.service.d/boot.conf
systemctl daemon-reload
systemctl enable hdfs-rs-datanode
systemctl disable hdfs@datanode
systemctl is-enabled hdfs-rs-datanode hdfs@datanode
```

On chip010, the second `install` uses `deploy/chip010/hdfs-rs-datanode.service.d/boot.conf`. After `daemon-reload`, `systemctl is-enabled hdfs-rs-datanode hdfs@datanode` must print `enabled` and then `disabled`. Leave `hdfs@journalnode` alone.

## Rollback

Disable the Rust unit and re-enable the Java unit:

```sh
systemctl disable hdfs-rs-datanode
systemctl enable hdfs@datanode
```

Those two commands change which DataNode unit is enabled for the next boot. Leave `hdfs@journalnode` alone.
