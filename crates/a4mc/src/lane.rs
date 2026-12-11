//! Conversation lane port.
//!
//! A channel answers turns by asking the composing host for lane work.
//! The adapter never links host internals; the host passes its four
//! answers explicitly to each channel instance. There is no process-wide
//! lane registry, so two channels in one process may use different lane
//! configurations without interfering with each other.
//!
//! Answer payloads are normalized JSON. `scan_targets` returns the
//! channel-admissible agent candidates the host verified (`candidates`
//! array); `conversation_list` returns a bound agent's sessions;
//! `open_or_resume` opens one conversation; `dispatch` runs a named lane
//! operation such as `send`.

use crate::error::ChannelError;
use serde_json::Value;
use std::sync::Arc;

/// Verified agent discovery for channel admission.
pub type ScanTargets = Arc<dyn Fn() -> Result<Value, ChannelError> + Send + Sync>;
/// A lane operation parameterized by one normalized JSON value.
pub type LaneOperation = Arc<dyn Fn(&Value) -> Result<Value, ChannelError> + Send + Sync>;
/// A named lane operation parameterized by one normalized JSON value.
pub type LaneDispatch = Arc<dyn Fn(&str, &Value) -> Result<Value, ChannelError> + Send + Sync>;

/// Host answers for the conversation lane operations a channel needs.
///
/// The port is cheap to clone: clones share the same explicitly supplied
/// answers. Closures may capture instance-scoped host state, but the
/// contract itself installs and owns no global state.
#[derive(Clone)]
pub struct LanePort {
    /// Verified agent discovery for channel admission.
    pub scan_targets: ScanTargets,
    /// Conversation list for a bound agent.
    pub conversation_list: LaneOperation,
    /// Open or resume one conversation session.
    pub open_or_resume: LaneOperation,
    /// Dispatch a named lane operation (send, cancel, cleanup, ...).
    pub dispatch: LaneDispatch,
}

impl LanePort {
    pub fn new(
        scan_targets: impl Fn() -> Result<Value, ChannelError> + Send + Sync + 'static,
        conversation_list: impl Fn(&Value) -> Result<Value, ChannelError> + Send + Sync + 'static,
        open_or_resume: impl Fn(&Value) -> Result<Value, ChannelError> + Send + Sync + 'static,
        dispatch: impl Fn(&str, &Value) -> Result<Value, ChannelError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            scan_targets: Arc::new(scan_targets),
            conversation_list: Arc::new(conversation_list),
            open_or_resume: Arc::new(open_or_resume),
            dispatch: Arc::new(dispatch),
        }
    }
}
