//! P2P node implementation using iroh.
//!
//! Adapted from CloudWalk's `CloudWalkNode` for IronClaw's clawkietalkie channel.

use iroh::Watcher;
use iroh::endpoint::{Endpoint, RecvStream, SendStream};
use iroh_base::EndpointAddr;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};
use typeshare::typeshare;

/// ALPN protocol identifier for ClawkieTalkie.
const CLAWKIETALKIE_ALPN: &[u8] = b"clawkietalkie/1";

/// Handshake magic bytes (14 bytes).
const HANDSHAKE_MAGIC: &[u8; 14] = b"CLAWKIETALKIE\0";

/// Maximum number of attempts to wait for relay discovery.
const MAX_RELAY_ATTEMPTS: u32 = 10;

/// Serialized `EndpointAddr` JSON - contains `EndpointId` + relay URLs for cross-network connectivity.
#[typeshare]
pub type EndpointAddrString = String;

/// Pairing payload exchanged via QR code.
///
/// Contains the full `EndpointAddr` with relay URLs to enable cross-network (WiFi/5G) connections.
#[typeshare]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PairingPayload {
    /// JSON-serialized `EndpointAddr` (includes `EndpointId` + relay URLs)
    pub endpoint_addr: EndpointAddrString,
    /// Pairing code from IronClaw's PairingStore (8-char alphanumeric)
    pub pairing_code: String,
}

/// `ClawkieTalkieNode` wraps an iroh endpoint for P2P communication.
#[derive(Clone)]
pub struct ClawkieTalkieNode {
    endpoint: Endpoint,
    pairing_code: String,
    // Separate mutexes for send/recv to avoid deadlock
    send_stream: Arc<Mutex<Option<SendStream>>>,
    recv_stream: Arc<Mutex<Option<RecvStream>>>,
}

impl ClawkieTalkieNode {
    /// Create a new ClawkieTalkie node.
    ///
    /// The `pairing_code` should come from IronClaw's `PairingStore`.
    ///
    /// Note: `relay_only` is accepted for API compatibility but only takes effect
    /// when iroh is compiled with the `test-utils` feature (for testing cross-network).
    ///
    /// # Errors
    ///
    /// Returns an error if the iroh endpoint fails to bind.
    pub async fn new(pairing_code: String, _relay_only: bool) -> Result<Self, String> {
        let builder = Endpoint::builder().alpns(vec![CLAWKIETALKIE_ALPN.to_vec()]);

        let endpoint = builder
            .bind()
            .await
            .map_err(|e| format!("Failed to create iroh endpoint: {e}"))?;

        Ok(Self {
            endpoint,
            pairing_code,
            send_stream: Arc::new(Mutex::new(None)),
            recv_stream: Arc::new(Mutex::new(None)),
        })
    }

    /// Get this node's unique identifier.
    #[must_use]
    pub fn node_id(&self) -> String {
        self.endpoint.id().to_string()
    }

    /// Get the pairing payload as JSON.
    ///
    /// This includes the full `EndpointAddr` with relay URLs for cross-network connectivity.
    /// Waits for endpoint to be fully online (home relay initialized).
    #[must_use]
    pub async fn pairing_payload_json(&self) -> String {
        // Wait for endpoint to be fully online (home relay initialized)
        info!("ClawkieTalkie: waiting for endpoint to come online...");
        self.endpoint.online().await;
        info!("ClawkieTalkie: endpoint is online");

        // Wait for relay discovery to ensure relay URLs are populated
        debug!("ClawkieTalkie: verifying relay URLs...");

        let mut addr_stream = self.endpoint.watch_addr();
        let mut attempts = 0;

        loop {
            let endpoint_addr = addr_stream.get();
            let relay_urls: Vec<_> = endpoint_addr.relay_urls().collect();

            if !relay_urls.is_empty() {
                info!(
                    relay_count = relay_urls.len(),
                    attempts, "ClawkieTalkie: relay discovered"
                );
                break;
            }

            attempts += 1;
            if attempts >= MAX_RELAY_ATTEMPTS {
                warn!(
                    "ClawkieTalkie: relay discovery timeout after {attempts} attempts, proceeding without relay"
                );
                break;
            }

            debug!(attempts, "ClawkieTalkie: no relay URLs yet, waiting...");

            match tokio::time::timeout(std::time::Duration::from_secs(1), addr_stream.updated())
                .await
            {
                Ok(Ok(_)) => {
                    debug!("ClawkieTalkie: address updated, checking for relay...");
                }
                Ok(Err(_)) => {
                    warn!("ClawkieTalkie: watch stream disconnected");
                    break;
                }
                Err(_) => {
                    debug!("ClawkieTalkie: timeout waiting for address update");
                }
            }
        }

        // Get the final endpoint address
        let endpoint_addr = self.endpoint.addr();

        let relay_urls: Vec<_> = endpoint_addr.relay_urls().collect();
        debug!(
            relay_count = relay_urls.len(),
            "ClawkieTalkie: final endpoint address ready"
        );

        // Serialize the EndpointAddr to JSON
        let endpoint_addr_json = serde_json::to_string(&endpoint_addr).unwrap_or_else(|e| {
            warn!("ClawkieTalkie: failed to serialize EndpointAddr: {e}");
            "{}".to_string()
        });

        let payload = PairingPayload {
            endpoint_addr: endpoint_addr_json,
            pairing_code: self.pairing_code.clone(),
        };
        serde_json::to_string(&payload).unwrap_or_default()
    }

    /// Connect to a peer using their full `EndpointAddr` (includes relay URLs).
    ///
    /// # Errors
    ///
    /// Returns an error if the connection fails or the JSON is invalid.
    pub async fn connect(&self, endpoint_addr_json: &str) -> Result<(), String> {
        let endpoint_addr: EndpointAddr = serde_json::from_str(endpoint_addr_json)
            .map_err(|e| format!("Invalid endpoint address JSON: {e}"))?;

        info!(
            peer_id = %endpoint_addr.id,
            "ClawkieTalkie: connecting to peer"
        );

        let conn = self
            .endpoint
            .connect(endpoint_addr, CLAWKIETALKIE_ALPN)
            .await
            .map_err(|e| format!("Connection failed: {e}"))?;

        let (mut send, recv) = conn
            .open_bi()
            .await
            .map_err(|e| format!("Failed to open streams: {e}"))?;

        // QUIC streams are lazily created - we must send data
        // for the stream to be visible to the peer's accept_bi()
        send.write_all(HANDSHAKE_MAGIC)
            .await
            .map_err(|e| format!("Failed to send handshake: {e}"))?;

        {
            let mut send_guard = self.send_stream.lock().await;
            *send_guard = Some(send);
        }
        {
            let mut recv_guard = self.recv_stream.lock().await;
            *recv_guard = Some(recv);
        }

        info!("ClawkieTalkie: connected successfully");
        Ok(())
    }

    /// Accept an incoming connection.
    ///
    /// Returns the peer's node ID on success.
    ///
    /// # Errors
    ///
    /// Returns an error if no connection arrives or handshake fails.
    pub async fn accept(&self) -> Result<String, String> {
        debug!("ClawkieTalkie: waiting for incoming connection...");
        let incoming = self
            .endpoint
            .accept()
            .await
            .ok_or("No incoming connection")?;

        let conn = incoming.await.map_err(|e| format!("Accept failed: {e}"))?;

        let peer_node_id = conn.remote_id().to_string();
        info!(peer_id = %peer_node_id, "ClawkieTalkie: incoming connection");

        let (send, mut recv) = conn
            .accept_bi()
            .await
            .map_err(|e| format!("Failed to accept streams: {e}"))?;

        // Read and verify the handshake
        let mut handshake_buf = [0u8; 14];
        recv.read_exact(&mut handshake_buf)
            .await
            .map_err(|e| format!("Failed to read handshake: {e}"))?;

        if &handshake_buf != HANDSHAKE_MAGIC {
            return Err("Invalid handshake".to_string());
        }
        debug!("ClawkieTalkie: handshake verified");

        *self.send_stream.lock().await = Some(send);
        *self.recv_stream.lock().await = Some(recv);

        info!(peer_id = %peer_node_id, "ClawkieTalkie: connection accepted");
        Ok(peer_node_id)
    }

    /// Send data to the connected peer.
    ///
    /// Uses length-prefixed framing (4-byte BE length + data).
    ///
    /// # Errors
    ///
    /// Returns an error if not connected or send fails.
    #[allow(clippy::significant_drop_tightening)]
    pub async fn send(&self, data: &[u8]) -> Result<(), String> {
        let mut send_guard = self.send_stream.lock().await;
        let send = send_guard
            .as_mut()
            .ok_or_else(|| "Not connected to peer".to_string())?;

        // Send length prefix (4 bytes) + data
        let len = u32::try_from(data.len())
            .map_err(|_| "Data too large (>4GB)".to_string())?
            .to_be_bytes();
        send.write_all(&len)
            .await
            .map_err(|e| format!("Send length failed: {e}"))?;
        send.write_all(data)
            .await
            .map_err(|e| format!("Send data failed: {e}"))?;
        send.flush()
            .await
            .map_err(|e| format!("Flush failed: {e}"))?;

        Ok(())
    }

    /// Receive data from the connected peer.
    ///
    /// # Errors
    ///
    /// Returns an error if not connected or receive fails.
    #[allow(clippy::significant_drop_tightening)]
    pub async fn receive(&self) -> Result<Vec<u8>, String> {
        let mut recv_guard = self.recv_stream.lock().await;
        let recv = recv_guard.as_mut().ok_or("Not connected to peer")?;

        // Read length prefix
        let mut len_buf = [0u8; 4];
        recv.read_exact(&mut len_buf)
            .await
            .map_err(|e| format!("Read length failed: {e}"))?;
        let len = u32::from_be_bytes(len_buf) as usize;

        // Read data
        let mut data = vec![0u8; len];
        recv.read_exact(&mut data)
            .await
            .map_err(|e| format!("Read data failed: {e}"))?;

        Ok(data)
    }

    /// Check if connected to a peer.
    #[must_use]
    pub async fn is_connected(&self) -> bool {
        let send_guard = self.send_stream.lock().await;
        send_guard.is_some()
    }

    /// Disconnect from the current peer.
    pub async fn disconnect(&self) {
        {
            let mut send_guard = self.send_stream.lock().await;
            *send_guard = None;
        }
        {
            let mut recv_guard = self.recv_stream.lock().await;
            *recv_guard = None;
        }
        info!("ClawkieTalkie: disconnected");
    }
}
