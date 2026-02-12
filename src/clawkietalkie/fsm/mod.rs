//! Finite State Machine for P2P protocol.
//!
//! This module provides a formal state machine for managing P2P connections,
//! ensuring all states are explicit and transitions are validated.

mod errors;
mod events;
mod machine;
mod nickname;
mod state;
mod timeouts;

pub use errors::{FsmError, RecoveryAction};
pub use events::P2PEvent;
pub use machine::{P2PStateMachine, TransitionEntry};
pub use nickname::{node_country, session_name};
pub use state::{
    ConnectionInfo, ConnectionPath, DisconnectReason, NodeIdentity, P2PState, PeerInfo, RelayInfo,
    Role, SessionInfo,
};
pub use timeouts::{
    ACCEPT_LOOP_TIMEOUT, CONNECT_TIMEOUT, DISCONNECT_TIMEOUT, HANDSHAKE_TIMEOUT,
    HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT, INIT_TIMEOUT, MAX_RELAY_ATTEMPTS, RELAY_ATTEMPT_TIMEOUT,
    STREAM_TIMEOUT,
};
