//! P2P State Machine implementation.
//!
//! Handles state transitions with validation and tracing.

use super::FsmError;
use super::events::P2PEvent;
use super::state::{
    ConnectionInfo, DisconnectReason, NodeIdentity, P2PState, PeerInfo, RelayInfo, Role,
};
use std::collections::VecDeque;
use std::time::Instant;
use tracing::{debug, error, info, instrument, warn};

/// Maximum number of transition log entries to keep.
const MAX_TRANSITION_LOG: usize = 100;

/// A single transition log entry.
#[derive(Debug, Clone)]
pub struct TransitionEntry {
    /// When the transition occurred
    pub timestamp: Instant,
    /// State before transition
    pub from_state: &'static str,
    /// State after transition
    pub to_state: &'static str,
    /// Event that triggered the transition
    pub event: String,
    /// Duration of transition in microseconds
    pub duration_us: u64,
    /// Whether transition succeeded
    pub success: bool,
    /// Error message if failed
    pub error: Option<String>,
}

/// P2P State Machine.
///
/// Manages the lifecycle of P2P connections with explicit state tracking
/// and validated transitions.
pub struct P2PStateMachine {
    /// Current state
    state: P2PState,
    /// Our node identity (set after initialization)
    identity: Option<NodeIdentity>,
    /// Transition history for debugging
    transition_log: VecDeque<TransitionEntry>,
    /// Role in current/last connection
    role: Option<Role>,
}

impl P2PStateMachine {
    /// Create a new state machine in uninitialized state.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: P2PState::Uninitialized,
            identity: None,
            transition_log: VecDeque::with_capacity(MAX_TRANSITION_LOG),
            role: None,
        }
    }

    /// Get the current state.
    #[must_use]
    pub const fn state(&self) -> &P2PState {
        &self.state
    }

    /// Get the current state name.
    #[must_use]
    pub fn state_name(&self) -> &'static str {
        self.state.name()
    }

    /// Get our identity if known.
    #[must_use]
    pub const fn identity(&self) -> Option<&NodeIdentity> {
        self.identity.as_ref()
    }

    /// Get our role in the connection.
    #[must_use]
    pub const fn role(&self) -> Option<Role> {
        self.role
    }

    /// Check if we're connected.
    #[must_use]
    pub const fn is_connected(&self) -> bool {
        self.state.is_connected()
    }

    /// Get connection info if connected.
    #[must_use]
    pub const fn connection_info(&self) -> Option<&ConnectionInfo> {
        self.state.connection_info()
    }

    /// Get recent transitions for debugging.
    #[must_use]
    pub fn recent_transitions(&self, n: usize) -> Vec<TransitionEntry> {
        self.transition_log.iter().rev().take(n).cloned().collect()
    }

    /// Get the session display string for logging.
    #[must_use]
    pub fn session_display(&self) -> String {
        if let Some(info) = self.state.connection_info() {
            info.session.display.clone()
        } else if let Some(ref identity) = self.identity {
            identity.country.to_string()
        } else {
            "unknown".to_string()
        }
    }

    /// Dump full state for debugging.
    #[must_use]
    pub fn debug_dump(&self) -> String {
        use std::fmt::Write;

        let mut out = String::new();
        let _ = writeln!(out, "State: {}", self.state.name());
        let _ = writeln!(
            out,
            "Identity: {:?}",
            self.identity.as_ref().map(|i| i.country)
        );
        let _ = writeln!(out, "Role: {:?}", self.role);
        let _ = writeln!(out, "Connected: {}", self.is_connected());
        let _ = writeln!(out, "Transitions: {}", self.transition_log.len());

        if !self.transition_log.is_empty() {
            out.push_str("\nRecent transitions:\n");
            for entry in self.transition_log.iter().rev().take(10) {
                let _ = writeln!(
                    out,
                    "  {} -> {} via {} ({})",
                    entry.from_state,
                    entry.to_state,
                    entry.event,
                    if entry.success { "ok" } else { "failed" }
                );
            }
        }

        out
    }

    /// Validate that a transition is allowed from the current state.
    #[allow(clippy::match_same_arms)] // Intentional for readability - shows valid transitions
    fn validate_transition(&self, event: &P2PEvent) -> Result<(), FsmError> {
        let allowed = match (&self.state, event) {
            // From Uninitialized
            (P2PState::Uninitialized, P2PEvent::Initialize) => true,

            // From Initializing
            (P2PState::Initializing { .. }, P2PEvent::EndpointBound) => true,
            (P2PState::Initializing { .. }, P2PEvent::InitFailed { .. }) => true,
            (P2PState::Initializing { .. }, P2PEvent::Timeout { .. }) => true,

            // From Binding
            (P2PState::Binding { .. }, P2PEvent::Online) => true,
            (P2PState::Binding { .. }, P2PEvent::Timeout { .. }) => true,

            // From RelayDiscovery
            (P2PState::RelayDiscovery { .. }, P2PEvent::RelayFound { .. }) => true,
            (P2PState::RelayDiscovery { .. }, P2PEvent::Timeout { .. }) => true,

            // From Ready
            (P2PState::Ready { .. }, P2PEvent::Connect { .. }) => true,
            (P2PState::Ready { .. }, P2PEvent::Listen) => true,

            // From Connecting
            (P2PState::Connecting { .. }, P2PEvent::QuicConnected) => true,
            (P2PState::Connecting { .. }, P2PEvent::ConnectionFailed { .. }) => true,
            (P2PState::Connecting { .. }, P2PEvent::Timeout { .. }) => true,

            // From StreamOpening
            (P2PState::StreamOpening { .. }, P2PEvent::StreamOpened) => true,
            (P2PState::StreamOpening { .. }, P2PEvent::StreamOpenFailed { .. }) => true,
            (P2PState::StreamOpening { .. }, P2PEvent::Timeout { .. }) => true,

            // From Listening
            (P2PState::Listening { .. }, P2PEvent::IncomingAccepted) => true,
            (P2PState::Listening { .. }, P2PEvent::EndpointShutdown) => true,
            (P2PState::Listening { .. }, P2PEvent::AcceptFailed { .. }) => true,

            // From StreamWaiting
            (P2PState::StreamWaiting { .. }, P2PEvent::StreamReceived) => true,
            (P2PState::StreamWaiting { .. }, P2PEvent::Timeout { .. }) => true,
            (P2PState::StreamWaiting { .. }, P2PEvent::StreamError { .. }) => true,

            // From HandshakingInitiator
            (P2PState::HandshakingInitiator { .. }, P2PEvent::HandshakeSent) => true,
            (P2PState::HandshakingInitiator { .. }, P2PEvent::SendFailed { .. }) => true,
            (P2PState::HandshakingInitiator { .. }, P2PEvent::Timeout { .. }) => true,

            // From HandshakingAcceptor
            (P2PState::HandshakingAcceptor { .. }, P2PEvent::HandshakeVerified) => true,
            (P2PState::HandshakingAcceptor { .. }, P2PEvent::HandshakeInvalid) => true,
            (P2PState::HandshakingAcceptor { .. }, P2PEvent::ReadFailed { .. }) => true,
            (P2PState::HandshakingAcceptor { .. }, P2PEvent::StreamReset) => true,
            (P2PState::HandshakingAcceptor { .. }, P2PEvent::Timeout { .. }) => true,

            // From Connected
            (P2PState::Connected { .. }, P2PEvent::DataSent { .. }) => true,
            (P2PState::Connected { .. }, P2PEvent::DataReceived { .. }) => true,
            (P2PState::Connected { .. }, P2PEvent::SendError { .. }) => true,
            (P2PState::Connected { .. }, P2PEvent::ReceiveEof) => true,
            (P2PState::Connected { .. }, P2PEvent::StreamReset) => true,
            (P2PState::Connected { .. }, P2PEvent::Disconnect) => true,
            (P2PState::Connected { .. }, P2PEvent::HeartbeatTimeout) => true,

            // From PeerClosing
            (P2PState::PeerClosing { .. }, P2PEvent::CleanupComplete) => true,

            // From LocallyClosing
            (P2PState::LocallyClosing { .. }, P2PEvent::CleanupComplete) => true,

            // From Error
            (P2PState::Error { .. }, P2PEvent::Reset) => true,
            (P2PState::Error { .. }, P2PEvent::Recover) => true,

            // Everything else is invalid
            _ => false,
        };

        if allowed {
            Ok(())
        } else {
            Err(FsmError::InvalidTransition {
                from: self.state.name(),
                event: event.name(),
            })
        }
    }

    /// Process an event and transition to the next state.
    ///
    /// # Errors
    ///
    /// Returns `FsmError::InvalidTransition` if the event is not valid for the current state.
    #[instrument(skip(self), fields(
        from_state = %self.state.name(),
        event = %event.name(),
        session = %self.session_display(),
    ))]
    pub fn process(&mut self, event: P2PEvent) -> Result<(), FsmError> {
        let start = Instant::now();
        let from_state = self.state.name();
        let event_name = event.to_string();

        // Validate the transition
        if let Err(e) = self.validate_transition(&event) {
            error!(
                from = from_state,
                event = event.name(),
                "Invalid transition"
            );
            self.log_transition(from_state, from_state, &event_name, start, false, Some(&e));
            return Err(e);
        }

        // Execute the transition
        let result = self.execute_transition(event);

        let to_state = self.state.name();
        let success = result.is_ok();
        let error_ref = result.as_ref().err();

        self.log_transition(from_state, to_state, &event_name, start, success, error_ref);

        if success {
            info!(from = from_state, to = to_state, "State transition");
        } else {
            warn!(from = from_state, to = to_state, error = ?error_ref, "State transition failed");
        }

        result
    }

    /// Execute a validated transition.
    #[allow(clippy::too_many_lines)] // FSM transition table is inherently large
    #[allow(clippy::unnecessary_wraps)] // Result for future error handling
    fn execute_transition(&mut self, event: P2PEvent) -> Result<(), FsmError> {
        // Take ownership of current state
        let current = std::mem::take(&mut self.state);

        // Compute next state
        self.state = match (current, event) {
            // === Initialization Transitions ===
            (P2PState::Uninitialized, P2PEvent::Initialize) => {
                debug!("Starting initialization");
                P2PState::Initializing {
                    started_at: Instant::now(),
                }
            }

            (P2PState::Initializing { .. }, P2PEvent::EndpointBound) => {
                debug!("Endpoint bound, waiting for online");
                P2PState::Binding {
                    started_at: Instant::now(),
                }
            }

            (P2PState::Initializing { .. }, P2PEvent::InitFailed { error }) => {
                error!(error = %error, "Initialization failed");
                P2PState::Error {
                    error: FsmError::InitFailed(error),
                    previous_state: "INITIALIZING",
                    auth_token: None,
                }
            }

            (
                P2PState::Initializing { started_at: _ },
                P2PEvent::Timeout {
                    operation,
                    elapsed_ms,
                },
            ) => {
                error!(operation, elapsed_ms, "Initialization timeout");
                P2PState::Error {
                    error: FsmError::Timeout {
                        operation,
                        elapsed_ms,
                    },
                    previous_state: "INITIALIZING",
                    auth_token: None,
                }
            }

            (P2PState::Binding { .. }, P2PEvent::Online) => {
                debug!("Online, starting relay discovery");
                P2PState::RelayDiscovery {
                    relay_info: RelayInfo::default(),
                }
            }

            (
                P2PState::Binding { started_at: _ },
                P2PEvent::Timeout {
                    operation,
                    elapsed_ms,
                },
            ) => {
                error!(operation, elapsed_ms, "Binding timeout");
                P2PState::Error {
                    error: FsmError::Timeout {
                        operation,
                        elapsed_ms,
                    },
                    previous_state: "BINDING",
                    auth_token: None,
                }
            }

            (P2PState::RelayDiscovery { mut relay_info }, P2PEvent::RelayFound { urls }) => {
                relay_info.urls.clone_from(&urls);
                relay_info.has_relay = !urls.is_empty();
                info!(relay_count = urls.len(), "Relay discovery complete");

                // Generate auth token
                let auth_token = generate_auth_token();

                P2PState::Ready {
                    auth_token,
                    relay_urls: urls,
                    has_relay: relay_info.has_relay,
                }
            }

            (P2PState::RelayDiscovery { mut relay_info }, P2PEvent::Timeout { .. }) => {
                relay_info.attempts += 1;
                if relay_info.attempts >= super::MAX_RELAY_ATTEMPTS {
                    warn!(
                        attempts = relay_info.attempts,
                        "Relay discovery timeout, proceeding degraded"
                    );
                    let auth_token = generate_auth_token();
                    P2PState::Ready {
                        auth_token,
                        relay_urls: vec![],
                        has_relay: false,
                    }
                } else {
                    // Stay in RelayDiscovery for retry
                    P2PState::RelayDiscovery { relay_info }
                }
            }

            // === Connection Initiation (Initiator) ===
            (
                P2PState::Ready {
                    auth_token,
                    relay_urls: _,
                    has_relay: _,
                },
                P2PEvent::Connect { target_addr },
            ) => {
                self.role = Some(Role::Initiator);
                debug!(target = %target_addr, "Connecting to peer");
                P2PState::Connecting {
                    auth_token,
                    target_addr,
                    started_at: Instant::now(),
                }
            }

            (P2PState::Connecting { auth_token, .. }, P2PEvent::QuicConnected) => {
                debug!("QUIC connection established, opening stream");
                P2PState::StreamOpening {
                    auth_token,
                    started_at: Instant::now(),
                }
            }

            (P2PState::Connecting { auth_token, .. }, P2PEvent::ConnectionFailed { error }) => {
                warn!(error = %error, "Connection failed");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (
                P2PState::Connecting { auth_token, .. },
                P2PEvent::Timeout {
                    operation,
                    elapsed_ms,
                },
            ) => {
                warn!(operation, elapsed_ms, "Connection timeout");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (P2PState::StreamOpening { auth_token, .. }, P2PEvent::StreamOpened) => {
                debug!("Stream opened, sending handshake");
                P2PState::HandshakingInitiator {
                    auth_token,
                    started_at: Instant::now(),
                }
            }

            (P2PState::StreamOpening { auth_token, .. }, P2PEvent::StreamOpenFailed { error }) => {
                warn!(error = %error, "Stream open failed");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (
                P2PState::StreamOpening { auth_token, .. },
                P2PEvent::Timeout {
                    operation,
                    elapsed_ms,
                },
            ) => {
                warn!(operation, elapsed_ms, "Stream open timeout");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            // === Connection Acceptance (Acceptor) ===
            (
                P2PState::Ready {
                    auth_token,
                    relay_urls: _,
                    has_relay: _,
                },
                P2PEvent::Listen,
            ) => {
                self.role = Some(Role::Acceptor);
                debug!("Listening for connections");
                P2PState::Listening {
                    auth_token,
                    started_at: Instant::now(),
                }
            }

            (P2PState::Listening { auth_token, .. }, P2PEvent::IncomingAccepted) => {
                debug!("Incoming connection accepted, waiting for stream");
                P2PState::StreamWaiting {
                    auth_token,
                    started_at: Instant::now(),
                }
            }

            (P2PState::Listening { auth_token, .. }, P2PEvent::EndpointShutdown) => {
                warn!("Endpoint shutdown while listening");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (P2PState::Listening { auth_token, .. }, P2PEvent::AcceptFailed { error }) => {
                warn!(error = %error, "Accept failed");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (P2PState::StreamWaiting { auth_token, .. }, P2PEvent::StreamReceived) => {
                debug!("Stream received, verifying handshake");
                P2PState::HandshakingAcceptor {
                    auth_token,
                    started_at: Instant::now(),
                }
            }

            (
                P2PState::StreamWaiting { auth_token, .. },
                P2PEvent::Timeout {
                    operation,
                    elapsed_ms,
                },
            ) => {
                warn!(operation, elapsed_ms, "Stream wait timeout");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (P2PState::StreamWaiting { auth_token, .. }, P2PEvent::StreamError { error }) => {
                warn!(error = %error, "Stream error while waiting");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            // === Handshake Transitions ===
            (P2PState::HandshakingInitiator { auth_token, .. }, P2PEvent::HandshakeSent) => {
                info!("Handshake sent, connected!");
                let local = self.identity.clone().unwrap_or_else(|| {
                    NodeIdentity::new("unknown".to_string(), auth_token.clone())
                });
                let peer = PeerInfo::new("unknown".to_string());
                let info = ConnectionInfo::new(local, peer, Role::Initiator);
                P2PState::Connected { info }
            }

            (P2PState::HandshakingInitiator { auth_token, .. }, P2PEvent::SendFailed { error }) => {
                warn!(error = %error, "Handshake send failed");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (
                P2PState::HandshakingInitiator { auth_token, .. },
                P2PEvent::Timeout {
                    operation,
                    elapsed_ms,
                },
            ) => {
                warn!(operation, elapsed_ms, "Handshake timeout");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (P2PState::HandshakingAcceptor { auth_token, .. }, P2PEvent::HandshakeVerified) => {
                info!("Handshake verified, connected!");
                let local = self.identity.clone().unwrap_or_else(|| {
                    NodeIdentity::new("unknown".to_string(), auth_token.clone())
                });
                let peer = PeerInfo::new("unknown".to_string());
                let info = ConnectionInfo::new(local, peer, Role::Acceptor);
                P2PState::Connected { info }
            }

            (P2PState::HandshakingAcceptor { auth_token, .. }, P2PEvent::HandshakeInvalid) => {
                warn!("Invalid handshake received");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (P2PState::HandshakingAcceptor { auth_token, .. }, P2PEvent::ReadFailed { error }) => {
                warn!(error = %error, "Handshake read failed");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (P2PState::HandshakingAcceptor { auth_token, .. }, P2PEvent::StreamReset) => {
                warn!("Stream reset during handshake");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (
                P2PState::HandshakingAcceptor { auth_token, .. },
                P2PEvent::Timeout {
                    operation,
                    elapsed_ms,
                },
            ) => {
                warn!(operation, elapsed_ms, "Handshake timeout");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            // === Connected State Transitions ===
            (P2PState::Connected { mut info }, P2PEvent::DataSent { bytes }) => {
                info.record_sent(bytes as u64);
                debug!(bytes, total = info.bytes_sent, "Data sent");
                P2PState::Connected { info }
            }

            (P2PState::Connected { mut info }, P2PEvent::DataReceived { bytes }) => {
                info.record_received(bytes as u64);
                debug!(bytes, total = info.bytes_received, "Data received");
                P2PState::Connected { info }
            }

            (P2PState::Connected { info }, P2PEvent::SendError { error }) => {
                warn!(error = %error, "Send error, closing");
                P2PState::LocallyClosing {
                    auth_token: info.local.auth_token.clone(),
                    reason: DisconnectReason::StreamError(error),
                }
            }

            (P2PState::Connected { info }, P2PEvent::ReceiveEof) => {
                info!("Peer closed connection (EOF)");
                P2PState::PeerClosing {
                    auth_token: info.local.auth_token.clone(),
                    reason: "peer sent EOF".to_string(),
                }
            }

            (P2PState::Connected { info }, P2PEvent::StreamReset) => {
                info!("Peer reset stream");
                P2PState::PeerClosing {
                    auth_token: info.local.auth_token.clone(),
                    reason: "stream reset".to_string(),
                }
            }

            (P2PState::Connected { info }, P2PEvent::Disconnect) => {
                info!("User requested disconnect");
                P2PState::LocallyClosing {
                    auth_token: info.local.auth_token.clone(),
                    reason: DisconnectReason::UserRequested,
                }
            }

            (P2PState::Connected { info }, P2PEvent::HeartbeatTimeout) => {
                warn!(idle_ms = ?info.idle_time().as_millis(), "Heartbeat timeout");
                P2PState::LocallyClosing {
                    auth_token: info.local.auth_token.clone(),
                    reason: DisconnectReason::HeartbeatTimeout,
                }
            }

            // === Closing Transitions ===
            (P2PState::PeerClosing { auth_token, .. }, P2PEvent::CleanupComplete) => {
                info!("Cleanup complete, returning to ready");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            (P2PState::LocallyClosing { auth_token, .. }, P2PEvent::CleanupComplete) => {
                info!("Cleanup complete, returning to ready");
                P2PState::Ready {
                    auth_token,
                    relay_urls: vec![],
                    has_relay: true,
                }
            }

            // === Error Recovery Transitions ===
            (P2PState::Error { .. }, P2PEvent::Reset) => {
                info!("Resetting to uninitialized");
                self.identity = None;
                self.role = None;
                P2PState::Uninitialized
            }

            (P2PState::Error { auth_token, .. }, P2PEvent::Recover) => {
                if let Some(token) = auth_token {
                    info!("Recovering to ready state");
                    P2PState::Ready {
                        auth_token: token,
                        relay_urls: vec![],
                        has_relay: true,
                    }
                } else {
                    warn!("Cannot recover without auth token, resetting");
                    self.identity = None;
                    self.role = None;
                    P2PState::Uninitialized
                }
            }

            // Should not reach here due to validation
            (state, event) => {
                error!(
                    from = state.name(),
                    event = event.name(),
                    "Unhandled transition (should be caught by validation)"
                );
                P2PState::Error {
                    error: FsmError::InvalidTransition {
                        from: state.name(),
                        event: event.name(),
                    },
                    previous_state: state.name(),
                    auth_token: state.auth_token().map(String::from),
                }
            }
        };

        Ok(())
    }

    /// Set the node identity (called after endpoint creation).
    pub fn set_identity(&mut self, node_id: String, auth_token: String) {
        let identity = NodeIdentity::new(node_id, auth_token);
        info!(country = %identity.country, "Identity set");
        self.identity = Some(identity);
    }

    /// Update peer info in connected state.
    pub fn set_peer_info(&mut self, peer_node_id: String) {
        if let P2PState::Connected { ref mut info } = self.state {
            let peer = PeerInfo::new(peer_node_id);
            info!(peer_country = %peer.country, "Peer info updated");

            // Update session info with new peer
            let session = super::state::SessionInfo::new(&info.local, &peer);
            info.peer = peer;
            info.session = session;
        }
    }

    /// Log a transition entry.
    #[allow(clippy::cast_possible_truncation)] // Duration in microseconds fits in u64
    fn log_transition(
        &mut self,
        from: &'static str,
        to: &'static str,
        event: &str,
        start: Instant,
        success: bool,
        error: Option<&FsmError>,
    ) {
        let entry = TransitionEntry {
            timestamp: start,
            from_state: from,
            to_state: to,
            event: event.to_string(),
            duration_us: start.elapsed().as_micros() as u64,
            success,
            error: error.map(std::string::ToString::to_string),
        };

        if self.transition_log.len() >= MAX_TRANSITION_LOG {
            self.transition_log.pop_front();
        }
        self.transition_log.push_back(entry);
    }
}

impl Default for P2PStateMachine {
    fn default() -> Self {
        Self::new()
    }
}

/// Generate a random authentication token.
fn generate_auth_token() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("auth_{timestamp:x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_initial_state() {
        let fsm = P2PStateMachine::new();
        assert_eq!(fsm.state_name(), "UNINITIALIZED");
        assert!(!fsm.is_connected());
    }

    #[test]
    fn test_initialization_flow() {
        let mut fsm = P2PStateMachine::new();

        fsm.process(P2PEvent::Initialize).unwrap();
        assert_eq!(fsm.state_name(), "INITIALIZING");

        fsm.process(P2PEvent::EndpointBound).unwrap();
        assert_eq!(fsm.state_name(), "BINDING");

        fsm.process(P2PEvent::Online).unwrap();
        assert_eq!(fsm.state_name(), "RELAY_DISCOVERY");

        fsm.process(P2PEvent::RelayFound {
            urls: vec!["relay.example.com".to_string()],
        })
        .unwrap();
        assert_eq!(fsm.state_name(), "READY");
    }

    #[test]
    fn test_invalid_transition() {
        let mut fsm = P2PStateMachine::new();

        let result = fsm.process(P2PEvent::Connect {
            target_addr: "test".to_string(),
        });
        assert!(result.is_err());
    }

    #[test]
    fn test_transition_logging() {
        let mut fsm = P2PStateMachine::new();

        fsm.process(P2PEvent::Initialize).unwrap();
        fsm.process(P2PEvent::EndpointBound).unwrap();

        let recent = fsm.recent_transitions(5);
        assert_eq!(recent.len(), 2);
    }

    #[test]
    fn test_session_display() {
        let mut fsm = P2PStateMachine::new();
        assert_eq!(fsm.session_display(), "unknown");

        fsm.set_identity("abc123".to_string(), "token".to_string());
        assert!(!fsm.session_display().is_empty());
    }
}
