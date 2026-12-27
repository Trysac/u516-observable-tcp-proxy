//! The crate error type.

use std::fmt;

/// Longest rendered error message, in characters.
const MAX_MESSAGE: usize = 200;

/// Why a proxy or metrics server could not be created.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProxyError {
    /// A configuration value is not usable.
    InvalidConfig(String),
    /// The listening address could not be bound.
    Bind(String),
    /// Another operating-system level failure.
    Io(String),
}

impl ProxyError {
    /// Stable machine-readable code of the error.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidConfig(_) => "invalid_config",
            Self::Bind(_) => "bind_failed",
            Self::Io(_) => "io_error",
        }
    }

    fn detail(&self) -> &str {
        match self {
            Self::InvalidConfig(d) | Self::Bind(d) | Self::Io(d) => d,
        }
    }
}

impl fmt::Display for ProxyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = format!("{}: {}", self.code(), self.detail());
        let short: String = text.chars().take(MAX_MESSAGE).collect();
        f.write_str(&short)
    }
}

impl std::error::Error for ProxyError {}

pub(crate) fn io_err(e: &std::io::Error) -> ProxyError {
    ProxyError::Io(e.to_string())
}
