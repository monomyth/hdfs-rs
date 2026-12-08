# DataNode performance

The chip010 swap is held. Do not run the bench against the live cluster and do not start `hdfs-rs-datanode` on 192.168.1.50. A new DataNode UUID at the Java transfer address makes the NameNode wipe chip010's replicas. A throwaway Hadoop 3.5.0 NameNode on WayStation accepted register, heartbeat, an empty block report, checksum, and a CRC32C put/get. A non-empty full `blockReport` still has to pass a rerun before the swap is considered. The report uses Hadoop's buffer encoding (`numberOfBlocks` and `blocksBuffers` only).



Two runs on chip010, same method, so the numbers compare. chip010 is armv7, about 483 MB RAM, USB data disk. The Java DataNode RSS to beat is about 142 MB.

Do the Java run before stopping `hdfs@datanode`. Do the Rust run after that unit is stopped and `hdfs-rs-datanode` is up. Both runs write a temporary HDFS directory and delete it. Neither run edits the Java unit file or `/var/lib/hadoop-hdfs/data`.

The script refuses to start unless `--confirm-chip010` is passed, and it refuses a non-armv7 host unless `ALLOW_NON_ARM=1`.

## What is recorded

`bench/datanode-perf.sh` writes one `key=value` file.

- Idle RSS (max `VmRSS` over `IDLE_SECONDS`, default 20) and CPU percent from `/proc/<pid>/stat` utime+stime.
- Max RSS while `hdfs dfs -put` and `-get` run.
- CPU frequency from `/sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq` when the sysfs node exists.
- Optional `CHIP_RUNTIME_METRICS_URL`. crusher.local already graphs the boards. Set the URL if you want that scrape saved next to these numbers. The script does not require it.
- Write and read MB/s. Single stream: 8 MiB, 128 MiB (one block), 256 MiB (two blocks). Three streams: 8 MiB and 32 MiB. Override with `SINGLE_SIZES`, `CONC_SIZES`, and `CONCURRENCY`.
- Startup, only with `--time-startup`. That restarts the unit under test and times journal lines from the restart:
  - Java: `successfully registered with NN`, `After receiving heartbeat response`, `Successfully sent block report`
  - Rust: `datanode registered`, `first heartbeat sent`, `block report sent`

Replication is 2, and chip005 and chip008 are offline. These puts create a second replica on some other live node and then delete it. Keep the sizes modest.

## Commands

On chip010, Java baseline first:

```sh
sudo sh bench/datanode-perf.sh --confirm-chip010 --impl java --time-startup \
  --out /var/tmp/hdfs-rs-perf-java.txt
```

Rust, after the swap in the PR deploy steps:

```sh
sudo sh bench/datanode-perf.sh --confirm-chip010 --impl rust --time-startup \
  --out /var/tmp/hdfs-rs-perf-rust.txt
```

Diff the two files. Idle RSS and the MB/s lines are the comparison.

## Metrics the Rust process exposes

Prometheus on crusher does not use jmx_exporter. chip010 is scraped on the existing ports only. This process does not open another one.

- json-exporter job `hdfs-datanode` reads Hadoop `/jmx` on port 9864. The activity bean is `Hadoop:service=DataNode,name=DataNodeActivity-<hostname>-<xferPort>`. With `dfs.datanode.hostname=chip010.local` and port 9866 that is `DataNodeActivity-chip010.local-9866`. The attributes the overview panels use are `RamDiskBlocksEvictedWithoutRead`, `BlocksRemoved`, and `VolumeFailures` (json-exporter lowercases them to `hadoop_datanode_*`).
- The same bean also has `BlockReportsNumOps`, `IncrementalBlockReportsNumOps`, and `BlockReportsForchip-hdfs-nn1NumOps` / `IncrementalBlockReportsForchip-hdfs-nn2NumOps` (and the other way around). Those counters are not graphed today. `?qry=Hadoop:service=DataNode,name=DataNodeActivity*` still returns this bean.
- JVM panels (`chip_hadoop_jvm_*`) are written by `chip-runtime-metrics.py` into the node_exporter textfile. That script is unchanged and still reads the Java process, so those panels stay empty for a Rust DataNode until the script is pointed at this `/jmx`. The attributes it would need are already there: `JvmMetrics.MemHeapUsedM` is resident set in megabytes (`× 1048576` is `chip_hadoop_jvm_heap_used_bytes`), and `java.lang:type=OperatingSystem` `ProcessCpuTime` is CPU time in nanoseconds (`/ 1e9` is `chip_hadoop_jvm_cpu_seconds_total`). `GcCount` and `GcTimeMillis` are 0. This process does not write `/var/lib/node_exporter/chip_runtime_metrics.prom`.

## Local microbenchmarks

Packet codec and CRC32C, no cluster:

```sh
cargo bench -p hdfs-datanode
```

`cargo check -p hdfs-datanode --benches --target armv7-unknown-linux-gnueabihf` typechecks the same bench for the board. It does not produce a number.
