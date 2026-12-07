//! Commands the NameNode returns on heartbeat (`DNA_*`).
//!
//! TODO(phase 1): dispatch at least the commands a freshly registered node
//! is sent. Transfer and invalidate can no-op while the disk is empty.

#[derive(Debug, Default)]
pub struct CommandHandler;

impl CommandHandler {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    pub const fn note() -> &'static str {
        "NameNode commands are not dispatched yet"
    }
}
