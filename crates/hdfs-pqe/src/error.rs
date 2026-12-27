/// Failures from PQE identity, policy, handshake, or AEAD framing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PqeError {
    #[error("{0}")]
    Policy(String),
    #[error("{0}")]
    Identity(String),
    #[error("{0}")]
    Trust(String),
    #[error("{0}")]
    Handshake(String),
    #[error("{0}")]
    Channel(String),
    #[error("{0}")]
    Io(String),
    #[error("{0}")]
    Config(String),
}

impl PqeError {
    #[must_use]
    pub fn policy(message: impl Into<String>) -> Self {
        Self::Policy(message.into())
    }

    #[must_use]
    pub fn identity(message: impl Into<String>) -> Self {
        Self::Identity(message.into())
    }

    #[must_use]
    pub fn trust(message: impl Into<String>) -> Self {
        Self::Trust(message.into())
    }

    #[must_use]
    pub fn handshake(message: impl Into<String>) -> Self {
        Self::Handshake(message.into())
    }

    #[must_use]
    pub fn channel(message: impl Into<String>) -> Self {
        Self::Channel(message.into())
    }

    #[must_use]
    pub fn io(message: impl Into<String>) -> Self {
        Self::Io(message.into())
    }

    #[must_use]
    pub fn config(message: impl Into<String>) -> Self {
        Self::Config(message.into())
    }
}
