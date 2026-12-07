//! Hadoop RPC authentication. Phase 1 is SIMPLE only.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuthMode {
    #[default]
    Simple,
}

impl AuthMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Simple => "simple",
        }
    }
}
