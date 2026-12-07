#![forbid(unsafe_code)]

//! One typed configuration model, loaded from Hadoop XML or JSON.
//!
//! Precedence, the JSON Schema, and the XML deprecation path are described in
//! `docs/CONFIG.md`.

mod error;
mod keys;
mod load;
mod model;
mod xml;

pub use error::{ConfigError, ConfigWarning, XmlPolicy};
pub use load::{
    current_user_name, hadoop_conf_dir, load, load_from_flags, load_paths, resolve_xml_files,
    to_json_pretty, ConfigFlags, JsonSource, LoadOptions, LoadPaths, LoadedConfig, XmlSource,
};
pub use model::{config_schema, HdfsSettings};

pub fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

pub fn report_warnings(warnings: &[ConfigWarning]) {
    for warning in warnings {
        eprintln!("warning: {warning}");
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;

    fn workspace_file(relative: &str) -> std::path::PathBuf {
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(relative)
    }

    #[test]
    fn checked_in_schema_matches_the_rust_types() {
        let path = workspace_file("schemas/hdfs-config.schema.json");
        let text = std::fs::read_to_string(&path).unwrap();
        let checked_in: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(checked_in, config_schema());
    }

    #[test]
    fn sample_json_matches_the_schema() {
        let schema = config_schema();
        let sample: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(workspace_file("examples/hdfs.json")).unwrap(),
        )
        .unwrap();
        let validator = jsonschema::JSONSchema::compile(&schema).expect("schema compiles");
        if let Err(errors) = validator.validate(&sample) {
            let messages: Vec<String> = errors.map(|err| err.to_string()).collect();
            panic!("{messages:?}");
        }

        let mut extra = sample.clone();
        extra
            .as_object_mut()
            .unwrap()
            .insert("dfs.nameservices".into(), serde_json::json!("ns1"));
        assert!(validator.is_valid(&extra));
        extra
            .as_object_mut()
            .unwrap()
            .insert("not-a-string".into(), serde_json::json!(1));
        assert!(!validator.is_valid(&extra));
    }
}
