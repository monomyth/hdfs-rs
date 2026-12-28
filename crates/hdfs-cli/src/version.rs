//! `hdfs version` — package version, git revision, and rustc target.

/// Java `VersionInfo.main` prints one field per line. This command uses the
/// same shape with the Rust crate version and the embedded git hash.
#[must_use]
pub fn version_text() -> String {
    format!(
        "\
hdfs-rs {version}
Source code repository hdfs-rs -r {revision}
Compiled on platform {target}
Compiled with {rustc}
Compatible with Apache Hadoop 3.5.0
",
        version = env!("CARGO_PKG_VERSION"),
        revision = env!("HDFS_RS_GIT_HASH"),
        target = env!("HDFS_RS_TARGET"),
        rustc = env!("HDFS_RS_RUSTC"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_text_lists_package_revision_and_toolchain() {
        let text = version_text();
        assert!(text.starts_with("hdfs-rs "), "{text}");
        assert!(text.contains(env!("CARGO_PKG_VERSION")), "{text}");
        assert!(
            text.contains("Source code repository hdfs-rs -r "),
            "{text}"
        );
        assert!(text.contains("Compiled on platform "), "{text}");
        assert!(text.contains("Compiled with "), "{text}");
        assert!(
            text.contains("Compatible with Apache Hadoop 3.5.0"),
            "{text}"
        );
    }
}
