use std::env;
use std::fs;
use std::path::{Path, PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Host `protoc` for prost. Cross builds still run this on the host.
    std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    println!("cargo:rerun-if-changed=vendor/VERSION");
    println!("cargo:rerun-if-env-changed=HDFS_HADOOP_VERSION");

    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let version = selected_version(&manifest)?;
    let vendor_dir = manifest.join("vendor/hadoop").join(&version);
    let vendored = version != "unset" && vendor_dir.is_dir();

    let bundle = manifest.join("proto/bundle.proto");
    let bundle_dir = manifest.join("proto");
    prost_build::compile_protos(&[bundle.as_path()], &[bundle_dir.as_path()])?;

    let out = PathBuf::from(env::var("OUT_DIR")?);
    // Hadoop files go in a subdirectory so their include tree does not replace
    // the native bundle module at OUT_DIR/hdfs_rs.rs.
    if vendored {
        println!("cargo:rerun-if-changed={}", vendor_dir.display());
        let mut hadoop_protos = Vec::new();
        for entry in fs::read_dir(&vendor_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|ext| ext.to_str()) == Some("proto") {
                hadoop_protos.push(path);
            }
        }
        hadoop_protos.sort();
        let gen = out.join("hadoop_gen");
        fs::create_dir_all(&gen)?;
        let mut config = prost_build::Config::new();
        config.out_dir(&gen);
        config.include_file("mod.rs");
        config.btree_map(["."]);
        let proto_refs: Vec<&Path> = hadoop_protos.iter().map(PathBuf::as_path).collect();
        config.compile_protos(&proto_refs, &[vendor_dir.as_path()])?;
    }
    fs::write(
        out.join("hadoop_bundle_meta.rs"),
        format!(
            "pub const HADOOP_PROTO_VERSION: &str = \"{version}\";\n\
             pub const HADOOP_PROTOS_VENDORED: bool = {vendored};\n"
        ),
    )?;
    let vendor_mod = if vendored {
        "#[allow(clippy::all, dead_code, deprecated)]\n\
         pub mod vendor {\n    \
         include!(\"hadoop_gen/mod.rs\");\n}\n"
    } else {
        "pub mod vendor {}\n"
    };
    fs::write(out.join("hadoop_vendor_mod.rs"), vendor_mod)?;
    Ok(())
}

fn selected_version(manifest: &Path) -> Result<String, Box<dyn std::error::Error>> {
    if let Ok(from_env) = env::var("HDFS_HADOOP_VERSION") {
        let from_env = from_env.trim();
        if !from_env.is_empty() {
            return validate(from_env);
        }
    }
    let path = manifest.join("vendor/VERSION");
    let text = fs::read_to_string(&path).unwrap_or_default();
    let line = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with('#'))
        .unwrap_or("unset");
    validate(line)
}

fn validate(version: &str) -> Result<String, Box<dyn std::error::Error>> {
    let ok = !version.is_empty()
        && version
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '.' || ch == '_' || ch == '-');
    if ok {
        Ok(version.to_string())
    } else {
        Err(format!("invalid Hadoop proto version {version:?}").into())
    }
}
