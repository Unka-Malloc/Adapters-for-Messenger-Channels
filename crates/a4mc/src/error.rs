//! The bounded error type that crosses every contract boundary.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Stable error code returned when a channel does not support a requested
/// message primitive. Hosts can branch on this code without parsing the
/// human summary.
pub const UNSUPPORTED_CAPABILITY_CODE: &str = "a4mc_capability_unsupported";

/// One bounded, sanitized failure.
///
/// `code` is a stable `snake_case` identifier a host can branch on.
/// `message` is a short human summary. Error construction is a
/// sanitization point: neither field may carry secret material, response
/// bodies, credentials or runtime evidence beyond the bounded summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChannelError {
    pub code: String,
    pub message: String,
}

impl ChannelError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }

    /// Construct the deterministic unsupported-capability failure for one
    /// channel and primitive. The error remains bounded and carries no
    /// platform response material.
    pub fn unsupported_capability(channel: impl AsRef<str>, capability: impl AsRef<str>) -> Self {
        Self::new(
            UNSUPPORTED_CAPABILITY_CODE,
            format!(
                "{} does not support {}",
                channel.as_ref(),
                capability.as_ref()
            ),
        )
    }

    pub fn is_unsupported_capability(&self) -> bool {
        self.code == UNSUPPORTED_CAPABILITY_CODE
    }
}

impl fmt::Display for ChannelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ChannelError {}
