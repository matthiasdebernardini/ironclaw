//! P2P state machine states and associated types.

use super::FsmError;
use super::nickname::{node_country, session_name};
use std::time::Instant;

/// Role in connection establishment.
///
/// - `Initiator`: Scans QR code, calls `connect()` to reach the acceptor
/// - `Acceptor`: Shows QR code, calls `accept()` to wait for initiator
///
/// Note: Once connected, data flow is bidirectional regardless of role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    /// Scans QR, initiates connection
    Initiator,
    /// Shows QR, accepts connection
    Acceptor,
}

impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Initiator => write!(f, "initiator"),
            Self::Acceptor => write!(f, "acceptor"),
        }
    }
}

/// Connection path - direct UDP or through relay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConnectionPath {
    /// Direct UDP connection
    Direct,
    /// Connection through relay server
    Relay,
    /// Path not yet determined
    #[default]
    Unknown,
}

impl std::fmt::Display for ConnectionPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Direct => write!(f, "direct"),
            Self::Relay => write!(f, "relay"),
            Self::Unknown => write!(f, "unknown"),
        }
    }
}

/// Node identity (stable per device).
#[derive(Debug, Clone)]
pub struct NodeIdentity {
    /// Full iroh node ID (hex string)
    pub node_id: String,
    /// Location name derived from node ID (e.g., "Italy")
    pub country: &'static str,
    /// Authentication token for this session
    pub auth_token: String,
}

impl NodeIdentity {
    /// Create a new node identity.
    #[must_use]
    pub fn new(node_id: String, auth_token: String) -> Self {
        let country = node_country(&node_id);
        Self {
            node_id,
            country,
            auth_token,
        }
    }

    /// Get a short display name.
    #[must_use]
    pub fn short_id(&self) -> String {
        if self.node_id.len() >= 8 {
            self.node_id[..8].to_string()
        } else {
            self.node_id.clone()
        }
    }
}

impl std::fmt::Display for NodeIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.country)
    }
}

/// Peer identity (remote node).
#[derive(Debug, Clone)]
pub struct PeerInfo {
    /// Full iroh node ID (hex string)
    pub node_id: String,
    /// Location name derived from node ID (e.g., "Japan")
    pub country: &'static str,
}

impl PeerInfo {
    /// Create a new peer info.
    #[must_use]
    pub fn new(node_id: String) -> Self {
        let country = node_country(&node_id);
        Self { node_id, country }
    }

    /// Get a short display name.
    #[must_use]
    pub fn short_id(&self) -> String {
        if self.node_id.len() >= 8 {
            self.node_id[..8].to_string()
        } else {
            self.node_id.clone()
        }
    }
}

impl std::fmt::Display for PeerInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.country)
    }
}

/// Session identity (unique per connection between two nodes).
#[derive(Debug, Clone)]
pub struct SessionInfo {
    /// Cloud/sky name (e.g., "Stratus Horizon")
    pub name: String,
    /// Full display format (e.g., "Italy <Stratus Horizon> Japan")
    pub display: String,
}

impl SessionInfo {
    /// Create a new session info from local and peer identities.
    #[must_use]
    pub fn new(local: &NodeIdentity, peer: &PeerInfo) -> Self {
        let name = session_name(&local.node_id, &peer.node_id);
        let display = format!("{} <{}> {}", local.country, name, peer.country);
        Self { name, display }
    }
}

impl std::fmt::Display for SessionInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.display)
    }
}

/// Information about an established connection.
#[derive(Debug, Clone)]
pub struct ConnectionInfo {
    /// When the connection was established
    pub connected_at: Instant,
    /// Our identity
    pub local: NodeIdentity,
    /// Peer identity
    pub peer: PeerInfo,
    /// Session identity
    pub session: SessionInfo,
    /// Peer's endpoint address (if known)
    pub peer_addr: Option<String>,
    /// Our role in connection establishment
    pub role: Role,
    /// Connection path (direct or relay)
    pub path: ConnectionPath,
    /// Total bytes sent
    pub bytes_sent: u64,
    /// Total bytes received
    pub bytes_received: u64,
    /// Last activity timestamp
    pub last_activity: Instant,
}

impl ConnectionInfo {
    /// Create new connection info.
    #[must_use]
    pub fn new(local: NodeIdentity, peer: PeerInfo, role: Role) -> Self {
        let session = SessionInfo::new(&local, &peer);
        let now = Instant::now();
        Self {
            connected_at: now,
            local,
            peer,
            session,
            peer_addr: None,
            role,
            path: ConnectionPath::Unknown,
            bytes_sent: 0,
            bytes_received: 0,
            last_activity: now,
        }
    }

    /// Get connection duration.
    #[must_use]
    pub fn duration(&self) -> std::time::Duration {
        self.connected_at.elapsed()
    }

    /// Get time since last activity.
    #[must_use]
    pub fn idle_time(&self) -> std::time::Duration {
        self.last_activity.elapsed()
    }

    /// Update last activity to now.
    pub fn touch(&mut self) {
        self.last_activity = Instant::now();
    }

    /// Record bytes sent.
    pub fn record_sent(&mut self, bytes: u64) {
        self.bytes_sent += bytes;
        self.touch();
    }

    /// Record bytes received.
    pub fn record_received(&mut self, bytes: u64) {
        self.bytes_received += bytes;
        self.touch();
    }
}

impl std::fmt::Display for ConnectionInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.session)
    }
}

/// Reason for disconnection.
#[derive(Debug, Clone)]
pub enum DisconnectReason {
    /// User requested disconnect
    UserRequested,
    /// Peer closed connection
    PeerClosed,
    /// Stream error occurred
    StreamError(String),
    /// Peer sent `RESET_STREAM`
    StreamReset,
    /// Heartbeat timeout
    HeartbeatTimeout,
    /// Protocol error
    ProtocolError(String),
    /// Endpoint shutting down
    EndpointShutdown,
}

impl std::fmt::Display for DisconnectReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UserRequested => write!(f, "user requested"),
            Self::PeerClosed => write!(f, "peer closed"),
            Self::StreamError(e) => write!(f, "stream error: {e}"),
            Self::StreamReset => write!(f, "stream reset"),
            Self::HeartbeatTimeout => write!(f, "heartbeat timeout"),
            Self::ProtocolError(e) => write!(f, "protocol error: {e}"),
            Self::EndpointShutdown => write!(f, "endpoint shutdown"),
        }
    }
}

/// Relay discovery information.
#[derive(Debug, Clone, Default)]
pub struct RelayInfo {
    /// Number of discovery attempts made
    pub attempts: u32,
    /// Discovered relay URLs
    pub urls: Vec<String>,
    /// Whether relay is available
    pub has_relay: bool,
}

/// P2P connection state (15 states).
///
/// This enum represents all possible states of the P2P connection state machine.
/// States are designed to be explicit - no hidden state via Option fields.
#[derive(Debug)]
pub enum P2PState {
    /// Initial state - no endpoint exists
    Uninitialized,

    /// Endpoint is being created (async bind in progress)
    Initializing {
        /// When initialization started
        started_at: Instant,
    },

    /// Endpoint created, waiting for online status
    Binding {
        /// When binding started
        started_at: Instant,
    },

    /// Waiting for relay URL discovery
    RelayDiscovery {
        /// Relay discovery progress
        relay_info: RelayInfo,
    },

    /// Ready to connect or accept connections
    Ready {
        /// Authentication token for connections
        auth_token: String,
        /// Discovered relay URLs
        relay_urls: Vec<String>,
        /// Whether relay is available (false = degraded mode)
        has_relay: bool,
    },

    /// Initiator: QUIC connection in progress
    Connecting {
        /// Authentication token
        auth_token: String,
        /// Target endpoint address
        target_addr: String,
        /// When connection attempt started
        started_at: Instant,
    },

    /// Acceptor: Waiting for incoming connections
    Listening {
        /// Authentication token
        auth_token: String,
        /// When listening started
        started_at: Instant,
    },

    /// Initiator: Opening bidirectional stream
    StreamOpening {
        /// Authentication token
        auth_token: String,
        /// When stream opening started
        started_at: Instant,
    },

    /// Acceptor: Waiting for peer to open stream
    StreamWaiting {
        /// Authentication token
        auth_token: String,
        /// When stream waiting started
        started_at: Instant,
    },

    /// Initiator: Sending handshake magic bytes
    HandshakingInitiator {
        /// Authentication token
        auth_token: String,
        /// When handshake started
        started_at: Instant,
    },

    /// Acceptor: Reading and verifying handshake magic bytes
    HandshakingAcceptor {
        /// Authentication token
        auth_token: String,
        /// When handshake started
        started_at: Instant,
    },

    /// Fully connected, bidirectional messaging active
    Connected {
        /// Connection information
        info: ConnectionInfo,
    },

    /// Peer initiated close (received FIN/EOF)
    PeerClosing {
        /// Authentication token
        auth_token: String,
        /// Reason for closing
        reason: String,
    },

    /// We initiated close (user disconnect)
    LocallyClosing {
        /// Authentication token
        auth_token: String,
        /// Reason for disconnection
        reason: DisconnectReason,
    },

    /// Error state - requires reset or recovery
    Error {
        /// The error that occurred
        error: FsmError,
        /// Name of the previous state
        previous_state: &'static str,
        /// Authentication token (if available)
        auth_token: Option<String>,
    },
}

impl P2PState {
    /// Get the name of this state for logging.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Uninitialized => "UNINITIALIZED",
            Self::Initializing { .. } => "INITIALIZING",
            Self::Binding { .. } => "BINDING",
            Self::RelayDiscovery { .. } => "RELAY_DISCOVERY",
            Self::Ready { .. } => "READY",
            Self::Connecting { .. } => "CONNECTING",
            Self::Listening { .. } => "LISTENING",
            Self::StreamOpening { .. } => "STREAM_OPENING",
            Self::StreamWaiting { .. } => "STREAM_WAITING",
            Self::HandshakingInitiator { .. } => "HANDSHAKING_INITIATOR",
            Self::HandshakingAcceptor { .. } => "HANDSHAKING_ACCEPTOR",
            Self::Connected { .. } => "CONNECTED",
            Self::PeerClosing { .. } => "PEER_CLOSING",
            Self::LocallyClosing { .. } => "LOCALLY_CLOSING",
            Self::Error { .. } => "ERROR",
        }
    }

    /// Check if we can send data in this state.
    #[must_use]
    pub const fn can_send(&self) -> bool {
        matches!(self, Self::Connected { .. })
    }

    /// Check if we can receive data in this state.
    #[must_use]
    pub const fn can_receive(&self) -> bool {
        matches!(self, Self::Connected { .. })
    }

    /// Check if we can initiate a connection in this state.
    #[must_use]
    pub const fn can_connect(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }

    /// Check if we can accept connections in this state.
    #[must_use]
    pub const fn can_accept(&self) -> bool {
        matches!(self, Self::Ready { .. })
    }

    /// Check if we are connected.
    #[must_use]
    pub const fn is_connected(&self) -> bool {
        matches!(self, Self::Connected { .. })
    }

    /// Check if this is an error state.
    #[must_use]
    pub const fn is_error(&self) -> bool {
        matches!(self, Self::Error { .. })
    }

    /// Check if we are in a closing state.
    #[must_use]
    pub const fn is_closing(&self) -> bool {
        matches!(self, Self::PeerClosing { .. } | Self::LocallyClosing { .. })
    }

    /// Get the authentication token if available.
    #[must_use]
    pub fn auth_token(&self) -> Option<&str> {
        match self {
            Self::Ready { auth_token, .. }
            | Self::Connecting { auth_token, .. }
            | Self::Listening { auth_token, .. }
            | Self::StreamOpening { auth_token, .. }
            | Self::StreamWaiting { auth_token, .. }
            | Self::HandshakingInitiator { auth_token, .. }
            | Self::HandshakingAcceptor { auth_token, .. }
            | Self::PeerClosing { auth_token, .. }
            | Self::LocallyClosing { auth_token, .. } => Some(auth_token),
            Self::Connected { info } => Some(&info.local.auth_token),
            Self::Error { auth_token, .. } => auth_token.as_deref(),
            Self::Uninitialized
            | Self::Initializing { .. }
            | Self::Binding { .. }
            | Self::RelayDiscovery { .. } => None,
        }
    }

    /// Get connection info if connected.
    #[must_use]
    pub const fn connection_info(&self) -> Option<&ConnectionInfo> {
        match self {
            Self::Connected { info } => Some(info),
            _ => None,
        }
    }

    /// Get mutable connection info if connected.
    #[must_use]
    pub fn connection_info_mut(&mut self) -> Option<&mut ConnectionInfo> {
        match self {
            Self::Connected { info } => Some(info),
            _ => None,
        }
    }
}

impl std::fmt::Display for P2PState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connected { info } => write!(f, "{} | {}", info.session, self.name()),
            Self::Error { error, .. } => write!(f, "{}: {error}", self.name()),
            _ => write!(f, "{}", self.name()),
        }
    }
}

impl Default for P2PState {
    fn default() -> Self {
        Self::Uninitialized
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_state_names() {
        assert_eq!(P2PState::Uninitialized.name(), "UNINITIALIZED");
        assert_eq!(
            P2PState::Initializing {
                started_at: Instant::now()
            }
            .name(),
            "INITIALIZING"
        );
    }

    #[test]
    fn test_state_predicates() {
        let ready = P2PState::Ready {
            auth_token: "test".to_string(),
            relay_urls: vec![],
            has_relay: false,
        };
        assert!(ready.can_connect());
        assert!(ready.can_accept());
        assert!(!ready.can_send());
        assert!(!ready.is_connected());
    }

    #[test]
    fn test_node_identity() {
        let identity = NodeIdentity::new("abc123".to_string(), "token".to_string());
        assert!(!identity.country.is_empty());
        assert_eq!(identity.auth_token, "token");
    }

    #[test]
    fn test_session_info() {
        let local = NodeIdentity::new("node_a".to_string(), "token".to_string());
        let peer = PeerInfo::new("node_b".to_string());
        let session = SessionInfo::new(&local, &peer);
        assert!(session.display.contains('<'));
        assert!(session.display.contains('>'));
    }

    #[test]
    fn test_connection_info_tracking() {
        let local = NodeIdentity::new("node_a".to_string(), "token".to_string());
        let peer = PeerInfo::new("node_b".to_string());
        let mut info = ConnectionInfo::new(local, peer, Role::Initiator);

        assert_eq!(info.bytes_sent, 0);
        assert_eq!(info.bytes_received, 0);

        info.record_sent(100);
        assert_eq!(info.bytes_sent, 100);

        info.record_received(50);
        assert_eq!(info.bytes_received, 50);
    }
}
