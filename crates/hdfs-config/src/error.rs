/// Configuration load failures.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read {path}: {message}")]
    Read { path: String, message: String },
    #[error("xml parse error in {origin}: {message}")]
    Xml { origin: String, message: String },
    #[error("json parse error in {origin}: {message}")]
    Json { origin: String, message: String },
    #[error("property {key} from {attempted} cannot override the final value set by {previous}")]
    FinalOverride {
        key: String,
        previous: String,
        attempted: String,
    },
    #[error("invalid value for {key}: {message}")]
    InvalidValue { key: String, message: String },
    #[error("missing property {key}")]
    Missing { key: String },
    #[error("XML configuration is disabled unless --allow-xml is set or drop-in mode is on")]
    XmlNotAllowed,
    #[error("cyclic or unclosed reference while expanding {key}")]
    BadReference { key: String },
}

/// How XML is treated. Drop-in mode still accepts XML under either policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XmlPolicy {
    /// Accept XML and record [`ConfigWarning::XmlDeprecated`]. This is the
    /// current process default.
    Warn,
    /// Reject XML unless drop-in mode is on or the caller opts in.
    /// Not the default. See `docs/CONFIG.md`.
    RequireOptIn,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigWarning {
    XmlDeprecated { source: String },
}

impl std::fmt::Display for ConfigWarning {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::XmlDeprecated { source } => write!(
                formatter,
                "XML configuration from {source} is deprecated; prefer JSON. \
                 Drop-in mode still accepts XML. See docs/CONFIG.md"
            ),
        }
    }
}
