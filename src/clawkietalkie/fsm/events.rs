//! FSM events that trigger state transitions.

use super::FsmError;

/// Events that trigger state transitions in the P2P FSM.
#[derive(Debug)]
pub enum P2PEvent {
    // === Initialization Events ===
    /// Start initialization (create endpoint)
    Initialize,

    /// Endpoint successfully bound
    EndpointBound,

    /// Endpoint is online (ready to discover relay)
    Online,

    /// Relay URL discovered
    RelayFound { urls: Vec<String> },

    /// Initialization failed
    InitFailed { error: String },

    // === Connection Events (Initiator) ===
    /// Start connecting to a peer
    Connect { target_addr: String },

    /// QUIC connection established
    QuicConnected,

    /// Bidirectional stream opened
    StreamOpened,

    /// Connection attempt failed
    ConnectionFailed { error: String },

    /// Stream opening failed
    StreamOpenFailed { error: String },

    // === Connection Events (Acceptor) ===
    /// Start listening for connections
    Listen,

    /// Incoming connection accepted
    IncomingAccepted,

    /// Bidirectional stream received from peer
    StreamReceived,

    /// Accept operation failed
    AcceptFailed { error: String },

    /// Endpoint is shutting down (accept returned None)
    EndpointShutdown,

    /// Stream error while waiting
    StreamError { error: String },

    // === Handshake Events ===
    /// Handshake message sent (initiator)
    HandshakeSent,

    /// Handshake verified (acceptor)
    HandshakeVerified,

    /// Handshake was invalid
    HandshakeInvalid,

    /// Handshake send failed
    SendFailed { error: String },

    /// Handshake read failed
    ReadFailed { error: String },

    /// Stream was reset during handshake
    StreamReset,

    // === Connected State Events ===
    /// Data sent successfully
    DataSent { bytes: usize },

    /// Data received successfully
    DataReceived { bytes: usize },

    /// Send operation failed while connected
    SendError { error: String },

    /// Received EOF (peer closed their send side)
    ReceiveEof,

    /// User requested disconnect
    Disconnect,

    /// Heartbeat timeout (no activity)
    HeartbeatTimeout,

    // === Closing Events ===
    /// Cleanup complete, ready for new connection
    CleanupComplete,

    // === Error Recovery Events ===
    /// Reset to initial state
    Reset,

    /// Recover to Ready state (if possible)
    Recover,

    // === Timeout Events ===
    /// Operation timed out
    Timeout {
        operation: &'static str,
        elapsed_ms: u64,
    },
}

impl P2PEvent {
    /// Get the name of this event for logging.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Initialize => "Initialize",
            Self::EndpointBound => "EndpointBound",
            Self::Online => "Online",
            Self::RelayFound { .. } => "RelayFound",
            Self::InitFailed { .. } => "InitFailed",
            Self::Connect { .. } => "Connect",
            Self::QuicConnected => "QuicConnected",
            Self::StreamOpened => "StreamOpened",
            Self::ConnectionFailed { .. } => "ConnectionFailed",
            Self::StreamOpenFailed { .. } => "StreamOpenFailed",
            Self::Listen => "Listen",
            Self::IncomingAccepted => "IncomingAccepted",
            Self::StreamReceived => "StreamReceived",
            Self::AcceptFailed { .. } => "AcceptFailed",
            Self::EndpointShutdown => "EndpointShutdown",
            Self::StreamError { .. } => "StreamError",
            Self::HandshakeSent => "HandshakeSent",
            Self::HandshakeVerified => "HandshakeVerified",
            Self::HandshakeInvalid => "HandshakeInvalid",
            Self::SendFailed { .. } => "SendFailed",
            Self::ReadFailed { .. } => "ReadFailed",
            Self::StreamReset => "StreamReset",
            Self::DataSent { .. } => "DataSent",
            Self::DataReceived { .. } => "DataReceived",
            Self::SendError { .. } => "SendError",
            Self::ReceiveEof => "ReceiveEof",
            Self::Disconnect => "Disconnect",
            Self::HeartbeatTimeout => "HeartbeatTimeout",
            Self::CleanupComplete => "CleanupComplete",
            Self::Reset => "Reset",
            Self::Recover => "Recover",
            Self::Timeout { .. } => "Timeout",
        }
    }

    /// Check if this is an error event.
    #[must_use]
    pub const fn is_error(&self) -> bool {
        matches!(
            self,
            Self::InitFailed { .. }
                | Self::ConnectionFailed { .. }
                | Self::StreamOpenFailed { .. }
                | Self::AcceptFailed { .. }
                | Self::StreamError { .. }
                | Self::HandshakeInvalid
                | Self::SendFailed { .. }
                | Self::ReadFailed { .. }
                | Self::StreamReset
                | Self::SendError { .. }
                | Self::HeartbeatTimeout
                | Self::Timeout { .. }
        )
    }

    /// Convert an error event to an `FsmError`.
    #[must_use]
    #[allow(clippy::match_same_arms)]
    pub fn to_fsm_error(&self) -> Option<FsmError> {
        match self {
            Self::InitFailed { error } => Some(FsmError::InitFailed(error.clone())),
            Self::ConnectionFailed { error } | Self::AcceptFailed { error } => {
                Some(FsmError::ConnectionFailed(error.clone()))
            }
            Self::StreamOpenFailed { error } | Self::StreamError { error } => {
                Some(FsmError::StreamFailed(error.clone()))
            }
            Self::HandshakeInvalid => Some(FsmError::HandshakeFailed("invalid magic".to_string())),
            Self::SendFailed { error } | Self::SendError { error } => {
                Some(FsmError::SendFailed(error.clone()))
            }
            Self::ReadFailed { error } => Some(FsmError::ReceiveFailed(error.clone())),
            Self::StreamReset => Some(FsmError::StreamReset),
            Self::HeartbeatTimeout => Some(FsmError::HeartbeatTimeout {
                last_activity_ms: 0,
            }),
            Self::Timeout {
                operation,
                elapsed_ms,
            } => Some(FsmError::Timeout {
                operation,
                elapsed_ms: *elapsed_ms,
            }),
            _ => None,
        }
    }
}

impl std::fmt::Display for P2PEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect { target_addr } => {
                write!(f, "Connect({})", &target_addr[..16.min(target_addr.len())])
            }
            Self::RelayFound { urls } => write!(f, "RelayFound({} urls)", urls.len()),
            Self::DataSent { bytes } => write!(f, "DataSent({bytes} bytes)"),
            Self::DataReceived { bytes } => write!(f, "DataReceived({bytes} bytes)"),
            Self::Timeout {
                operation,
                elapsed_ms,
            } => {
                write!(f, "Timeout({operation}, {elapsed_ms}ms)")
            }
            Self::InitFailed { error }
            | Self::ConnectionFailed { error }
            | Self::StreamOpenFailed { error }
            | Self::AcceptFailed { error }
            | Self::StreamError { error }
            | Self::SendFailed { error }
            | Self::ReadFailed { error }
            | Self::SendError { error } => {
                write!(f, "{}({})", self.name(), &error[..50.min(error.len())])
            }
            _ => write!(f, "{}", self.name()),
        }
    }
}
