//! Timeout constants and heartbeat management.

use std::time::Duration;

/// Initialization timeout (endpoint creation + binding).
pub const INIT_TIMEOUT: Duration = Duration::from_secs(30);

/// Single relay discovery attempt timeout.
pub const RELAY_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(1);

/// Maximum relay discovery attempts before proceeding degraded.
pub const MAX_RELAY_ATTEMPTS: u32 = 10;

/// Connection timeout (QUIC handshake).
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Stream open/accept timeout.
pub const STREAM_TIMEOUT: Duration = Duration::from_secs(30);

/// Handshake timeout (send/receive magic bytes).
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

/// Heartbeat send interval.
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);

/// Heartbeat timeout (no activity = connection dead).
pub const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(30);

/// Disconnect cleanup timeout.
pub const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Accept loop iteration timeout (before checking for shutdown).
pub const ACCEPT_LOOP_TIMEOUT: Duration = Duration::from_secs(60);
