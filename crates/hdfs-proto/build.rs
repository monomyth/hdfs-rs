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

    let mut protos = vec![manifest.join("proto/bundle.proto")];
    let mut includes = vec![manifest.join("proto")];
    if vendored {
        println!("cargo:rerun-if-changed={}", vendor_dir.display());
        includes.push(vendor_dir.clone());
        for entry in fs::read_dir(&vendor_dir)? {
            let path = entry?.path();
            if path.extension().and_then(|ext| ext.to_str()) == Some("proto") {
                protos.push(path);
            }
        }
    }

    let proto_refs: Vec<&Path> = protos.iter().map(PathBuf::as_path).collect();
    let include_refs: Vec<&Path> = includes.iter().map(PathBuf::as_path).collect();
    prost_build::compile_protos(&proto_refs, &include_refs)?;

    let out = PathBuf::from(env::var("OUT_DIR")?);
    fs::write(
        out.join("hadoop_bundle_meta.rs"),
        format!(
            "pub const HADOOP_PROTO_VERSION: &str = \"{version}\";\n\
             pub const HADOOP_PROTOS_VENDORED: bool = {vendored};\n"
        ),
    )?;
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
