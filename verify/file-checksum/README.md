# File checksum differential

Build the binaries, then run both checks against Hadoop 3.5.0:

```sh
cargo build -p hdfs-cli -p hdfs-namenode -p hdfs-datanode -p hdfs-httpfs
bash verify/file-checksum/run.sh "$PWD/target/debug"
python3 verify/file-checksum/striped.py "$PWD/target/debug"
```

Set `HADOOP_HOME` to the Hadoop 3.5.0 installation (default `/tmp/hdp/hadoop-3.5.0`).
Both scripts start isolated local clusters. `run.sh` compares replicated files,
including encrypted files, in MD5MD5CRC and COMPOSITE_CRC modes across the Java
client, Rust CLI, NameNode WebHDFS, and HttpFS. WebHDFS always uses MD5MD5CRC in
Hadoop, so that interface is compared with Java's MD5MD5CRC result.
`striped.py` checks striped files served by Java and the Rust DataNode's striped
checksum response.

Java HttpFS and the Java client use the configured combine mode. An unknown
`dfs.checksum.combine.mode` falls back to MD5MD5CRC, as in Hadoop.
