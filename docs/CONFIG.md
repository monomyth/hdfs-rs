# Configuration

One typed model, two loaders. Property names are Hadoop's (`fs.defaultFS`, `dfs.replication`, `dfs.blocksize`, `dfs.datanode.address`, and the rest listed on `HdfsSettings`).

JSON is the native format. Hadoop XML (`core-site.xml`, `hdfs-site.xml`) stays for drop-in use. The schema is `schemas/hdfs-config.schema.json`, generated from the Rust struct. `examples/hdfs.json` is a sample that validates against it.

## Precedence

Later sources win, except a property marked `<final>true</final>` is frozen. A later source that sets a different value for a final key is an error. The same value is allowed.

1. Built-in defaults, from Hadoop 3.5.0 `core-default.xml` / `hdfs-default.xml` for the keys we model. `dfs.namenode.rpc-address` defaults to empty; the NameNode description in that file says the default RPC port is 8020.
2. `core-site.xml`, in file order.
3. `hdfs-site.xml`.
4. Extra `--xml` files, in the order given.
5. The JSON file (`--config`). Only keys present in the object override earlier values. Numbers are JSON numbers (`dfs.replication`, `dfs.blocksize`, `dfs.heartbeat.interval`). Everything else is a string. XML size and duration suffixes (`128m`, `2m`) are accepted on the way in and stored as numbers.

`${property}` and `${user.name}` expand after the merge, in both XML and JSON strings. `user.name` comes from the property if one was set, otherwise from the `USER` environment variable. A cycle is an error. An unknown `${name}` is left as written.

Unknown keys are kept. They are strings in the JSON output. That includes HA keys such as `dfs.namenode.rpc-address.<nameservice>.<nnid>` until phase 1 resolves them.

If no XML path is passed and `HADOOP_CONF_DIR` is set, `core-site.xml` and `hdfs-site.xml` in that directory are loaded when the files exist. An explicit path that is missing is an error.

## JSON Schema

`hdfs_config::config_schema()` renders the schema from `HdfsSettings` (schemars). A unit test checks that `schemas/hdfs-config.schema.json` matches that output, and that `examples/hdfs.json` validates. Additional properties must be strings.

JSON numbers are bytes or seconds, not the suffixed strings XML allows. `dfs.blocksize` in JSON is an integer byte count. `dfs.bytes-per-checksum` is the Hadoop checksum chunk size and defaults to 512.

`hadoop.security.authentication` is `simple` (default) or `pqe`. `kerberos` and every other value are rejected. `pqe` requires `dfs.pqe.key.file` and `dfs.pqe.truststore.file`. `dfs.pqe.cipher` defaults to `AES-256-GCM` and also accepts `CHACHA20-POLY1305`.

`dfs.block.access.token.enable` defaults to `false`. `dfs.encrypt.data.transfer` defaults to `false`. `dfs.encrypt.data.transfer.cipher.suites` accepts only `AES-256-GCM` or `CHACHA20-POLY1305`. `AES/CTR/NoPadding`, `AES-128`, `3DES`, `RC4`, and other classical suites are rejected. `dfs.block.access.key.update.interval` and `dfs.block.access.token.lifetime` default to 600 minutes.

## `hdfs config convert`

```
hdfs config convert --core-site core-site.xml --hdfs-site hdfs-site.xml --out hdfs.json
```

Writes the resolved configuration as JSON, including defaults and unknown keys. Warnings go to stderr. A final-property conflict writes nothing and exits non-zero.

## XML deprecation

XML keeps working in drop-in mode. The path is:

1. **Now.** Policy is `XmlPolicy::Warn`. Every XML file logs a deprecation warning. No flag is required. `--no-drop-in` is accepted and does not reject XML while the policy is warn.
2. **Later.** The default policy can become `XmlPolicy::RequireOptIn`. XML then loads only with `--allow-xml`, or with drop-in mode. `--no-drop-in` without `--allow-xml` rejects XML.
3. **Drop-in stays.** The `hdfs` command defaults to drop-in. That mode keeps accepting XML even if the policy is opt-in. XML does not disappear from drop-in mode without a flag the operator sets (`--no-drop-in`).

The DataNode on an existing cluster should keep reading that cluster's XML. JSON is how we want new configuration to be written (`hdfs config convert`), not a requirement for joining the cluster.
