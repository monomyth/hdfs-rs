use std::env;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-env-changed=HDFS_RS_GIT_HASH");
    let hash = env::var("HDFS_RS_GIT_HASH")
        .ok()
        .filter(|value| !value.is_empty())
        .or_else(|| {
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .output()
                .ok()
                .and_then(|output| {
                    if output.status.success() {
                        String::from_utf8(output.stdout)
                            .ok()
                            .map(|text| text.trim().to_string())
                    } else {
                        None
                    }
                })
        });
    println!(
        "cargo:rustc-env=HDFS_RS_GIT_HASH={}",
        hash.unwrap_or_else(|| "Unknown".into())
    );
    let rustc = Command::new(env::var("RUSTC").unwrap_or_else(|_| "rustc".into()))
        .arg("--version")
        .output()
        .ok()
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|text| text.trim().to_string())
        .unwrap_or_else(|| "Unknown".into());
    println!("cargo:rustc-env=HDFS_RS_RUSTC={rustc}");
    println!(
        "cargo:rustc-env=HDFS_RS_TARGET={}",
        env::var("TARGET").unwrap_or_else(|_| "Unknown".into())
    );
}
