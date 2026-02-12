//! FSM error types and recovery actions.

use std::fmt;

/// Errors that can occur in the FSM.
#[derive(Debug, Clone)]
pub enum FsmError {
    /// Initialization failed (endpoint creation, binding, etc.)
    InitFailed(String),

    /// Relay discovery timed out (can proceed degraded)
    RelayTimeout,

    /// Connection to peer failed
    ConnectionFailed(String),

    /// Stream opening failed
    StreamFailed(String),

    /// Handshake failed (invalid magic bytes, timeout, etc.)
    HandshakeFailed(String),

    /// Send operation failed
    SendFailed(String),

    /// Receive operation failed
    ReceiveFailed(String),

    /// Stream was reset by peer (`RESET_STREAM` frame)
    StreamReset,

    /// Endpoint is shutting down (`accept()` returned None)
    EndpointShutdown,

    /// Operation timed out
    Timeout {
        /// Name of the operation that timed out
        operation: &'static str,
        /// Time elapsed in milliseconds
        elapsed_ms: u64,
    },

    /// Heartbeat timeout (no activity for too long)
    HeartbeatTimeout {
        /// Last activity in milliseconds ago
        last_activity_ms: u64,
    },

    /// Invalid state transition attempted
    InvalidTransition {
        /// State we were in
        from: &'static str,
        /// Event that was attempted
        event: &'static str,
    },

    /// Guard condition not met for transition
    GuardFailed {
        /// Transition that was attempted
        transition: &'static str,
        /// Reason the guard failed
        reason: String,
    },

    /// Protocol error (invalid message format, etc.)
    ProtocolError(String),
}

impl fmt::Display for FsmError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InitFailed(msg) => write!(f, "initialization failed: {msg}"),
            Self::RelayTimeout => write!(f, "relay discovery timed out"),
            Self::ConnectionFailed(msg) => write!(f, "connection failed: {msg}"),
            Self::StreamFailed(msg) => write!(f, "stream failed: {msg}"),
            Self::HandshakeFailed(msg) => write!(f, "handshake failed: {msg}"),
            Self::SendFailed(msg) => write!(f, "send failed: {msg}"),
            Self::ReceiveFailed(msg) => write!(f, "receive failed: {msg}"),
            Self::StreamReset => write!(f, "stream reset by peer"),
            Self::EndpointShutdown => write!(f, "endpoint is shutting down"),
            Self::Timeout {
                operation,
                elapsed_ms,
            } => {
                write!(f, "{operation} timed out after {elapsed_ms}ms")
            }
            Self::HeartbeatTimeout { last_activity_ms } => {
                write!(
                    f,
                    "heartbeat timeout, last activity {last_activity_ms}ms ago"
                )
            }
            Self::InvalidTransition { from, event } => {
                write!(f, "invalid transition: {event} not allowed in state {from}")
            }
            Self::GuardFailed { transition, reason } => {
                write!(f, "guard failed for {transition}: {reason}")
            }
            Self::ProtocolError(msg) => write!(f, "protocol error: {msg}"),
        }
    }
}

impl std::error::Error for FsmError {}

impl FsmError {
    /// Check if this error is recoverable without full reinitialization.
    #[must_use]
    #[allow(clippy::match_same_arms)]
    pub fn is_recoverable(&self) -> bool {
        match self {
            // These can recover to Ready state
            Self::RelayTimeout
            | Self::ConnectionFailed(_)
            | Self::StreamFailed(_)
            | Self::HandshakeFailed(_)
            | Self::SendFailed(_)
            | Self::ReceiveFailed(_)
            | Self::StreamReset
            | Self::HeartbeatTimeout { .. }
            | Self::ProtocolError(_) => true,

            // These require full reinitialization
            Self::InitFailed(_)
            | Self::EndpointShutdown
            | Self::InvalidTransition { .. }
            | Self::GuardFailed { .. } => false,

            // Timeouts depend on the operation
            Self::Timeout { operation, .. } => !matches!(*operation, "init" | "binding"),
        }
    }

    /// Get the recommended recovery action for this error.
    #[must_use]
    pub fn recovery_action(&self) -> RecoveryAction {
        match self {
            Self::RelayTimeout => RecoveryAction::ContinueDegraded,

            Self::ConnectionFailed(_)
            | Self::StreamFailed(_)
            | Self::HandshakeFailed(_)
            | Self::StreamReset => RecoveryAction::RetryFromReady,

            Self::SendFailed(_)
            | Self::ReceiveFailed(_)
            | Self::HeartbeatTimeout { .. }
            | Self::ProtocolError(_) => RecoveryAction::Disconnect,

            Self::InitFailed(_) | Self::EndpointShutdown => RecoveryAction::Reinitialize,

            Self::Timeout { operation, .. } => {
                if matches!(*operation, "init" | "binding") {
                    RecoveryAction::Reinitialize
                } else {
                    RecoveryAction::RetryFromReady
                }
            }

            Self::InvalidTransition { .. } | Self::GuardFailed { .. } => {
                RecoveryAction::Reinitialize
            }
        }
    }
}

/// Recommended action to recover from an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryAction {
    /// Full restart required (go to Uninitialized)
    Reinitialize,

    /// Proceed without relay (degraded mode)
    ContinueDegraded,

    /// Close streams and return to Ready
    Disconnect,

    /// Return to Ready for retry
    RetryFromReady,
}

impl fmt::Display for RecoveryAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reinitialize => write!(f, "reinitialize"),
            Self::ContinueDegraded => write!(f, "continue degraded"),
            Self::Disconnect => write!(f, "disconnect"),
            Self::RetryFromReady => write!(f, "retry from ready"),
        }
    }
}
