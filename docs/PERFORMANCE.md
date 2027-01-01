# DataNode performance

`bench/datanode-perf.sh` compares a Java DataNode and `hdfs-rs` on one
host. It writes a temporary HDFS directory and deletes it. It does not edit
unit files or the data directory.

The script refuses to start unless `--confirm` is passed, and it refuses a
non-armv7 host unless `ALLOW_NON_ARM=1`.

Do not point a new DataNode UUID at an address the NameNode already knows.
That registration makes the NameNode drop the old node's replicas. See
[LIMITS.md](../LIMITS.md).

## What is recorded

The script writes one `key=value` file.

- Idle RSS (max `VmRSS` over `IDLE_SECONDS`, default 20 s) and CPU percent from `/proc/<pid>/stat` utime+stime.
- Max RSS while `hdfs dfs -put` and `-get` run.
- CPU frequency from `/sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq` when the sysfs node exists.
- Optional `RUNTIME_METRICS_URL`. When set, the script saves that scrape next to the numbers. It does not require the URL.
- Write and read MB/s. Single stream: 8 MiB, 128 MiB (one block), 256 MiB (two blocks). Three streams: 8 MiB and 32 MiB. Override with `SINGLE_SIZES`, `CONC_SIZES`, and `CONCURRENCY`.
- Startup, only with `--time-startup`. That restarts the unit under test and times journal lines from the restart:
  - Java: `successfully registered with NN`, `After receiving heartbeat response`, `Successfully sent block report`
  - Rust: `datanode registered`, `first heartbeat sent`, `block report sent`

On a 32-bit ARM board with about 483 MB of RAM and a USB data disk, the
Java DataNode RSS to beat was about 142 MB. That number is from one board.
It is not a general claim about either implementation.

```sh
sudo sh bench/datanode-perf.sh --confirm --impl java --time-startup \
  --out /var/tmp/hdfs-rs-perf-java.txt
```

```sh
sudo sh bench/datanode-perf.sh --confirm --impl rust --time-startup \
  --out /var/tmp/hdfs-rs-perf-rust.txt
```

Diff the two files. Idle RSS and the MB/s lines are the comparison.

## Metrics the Rust process exposes

The HTTP server speaks the Hadoop pages a browser and a scraper already
expect: `/`, `/datanode.html`, `/prom`, `/metrics`, and `/jmx`
(`DataNodeInfo`, `DataNodeActivity`, `FSDatasetState`, `JvmMetrics`). It
does not open an extra port.

`JvmMetrics.MemHeapUsedM` is resident set in megabytes, not a JVM heap.
`GcCount` and `GcTimeMillis` are 0. There is no garbage collector.

## Local microbenchmarks

Packet codec and CRC32C, no cluster:

```sh
cargo bench -p hdfs-datanode
```

`cargo check -p hdfs-datanode --benches --target armv7-unknown-linux-gnueabihf`
typechecks the same bench for 32-bit ARM. It does not produce a number.
