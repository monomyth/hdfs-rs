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

    /// Hadoop `AuthProtocol` byte. SIMPLE with security off is `NONE` (0).
    /// The effective user travels in the connection context, not in SASL.
    pub const fn wire_byte(self) -> u8 {
        match self {
            Self::Simple => 0,
        }
    }
}
