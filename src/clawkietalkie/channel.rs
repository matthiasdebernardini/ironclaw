//! ClawkieTalkie Channel trait implementation.
//!
//! Bridges the P2P node into IronClaw's unified channel system.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{Mutex, RwLock, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, info, warn};

use crate::channels::{Channel, IncomingMessage, MessageStream, OutgoingResponse, StatusUpdate};
use crate::config::ClawkieTalkieConfig;
use crate::error::ChannelError;
use crate::pairing::PairingStore;

use super::node::ClawkieTalkieNode;
use super::protocol::{ApprovalPayload, ProtocolMessage, StatusPayload};

/// ClawkieTalkie P2P channel for IronClaw.
///
/// Manages an iroh-based P2P node and bridges incoming/outgoing messages
/// through IronClaw's Channel trait.
pub struct ClawkieTalkieChannel {
    config: ClawkieTalkieConfig,
    pairing_store: Arc<PairingStore>,
    /// The P2P node (created on start).
    node: Arc<Mutex<Option<ClawkieTalkieNode>>>,
    /// Map of connected peer node_id -> peer metadata.
    peers: Arc<RwLock<HashMap<String, PeerState>>>,
    /// Shutdown signal.
    shutdown_tx: Arc<Mutex<Option<mpsc::Sender<()>>>>,
}

/// Connected peer state.
#[derive(Debug, Clone)]
#[allow(dead_code)]
struct PeerState {
    /// Peer's iroh node ID.
    node_id: String,
    /// Display name (location from FSM nickname system).
    display_name: String,
}

impl ClawkieTalkieChannel {
    /// Create a new ClawkieTalkie channel.
    pub fn new(config: ClawkieTalkieConfig, pairing_store: Arc<PairingStore>) -> Self {
        Self {
            config,
            pairing_store,
            node: Arc::new(Mutex::new(None)),
            peers: Arc::new(RwLock::new(HashMap::new())),
            shutdown_tx: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl Channel for ClawkieTalkieChannel {
    fn name(&self) -> &str {
        "clawkietalkie"
    }

    async fn start(&self) -> Result<MessageStream, ChannelError> {
        // Generate pairing code via PairingStore
        let node_id_placeholder = "clawkietalkie_init".to_string();
        let upsert = self
            .pairing_store
            .upsert_request("clawkietalkie", &node_id_placeholder, None)
            .map_err(|e| ChannelError::StartupFailed {
                name: "clawkietalkie".to_string(),
                reason: format!("Failed to create pairing request: {e}"),
            })?;
        let pairing_code = upsert.code;

        // Create the P2P node
        let node = ClawkieTalkieNode::new(pairing_code.clone(), self.config.relay_only)
            .await
            .map_err(|e| ChannelError::StartupFailed {
                name: "clawkietalkie".to_string(),
                reason: e,
            })?;

        let real_node_id = node.node_id();
        info!(
            node_id = %real_node_id,
            "ClawkieTalkie: node created"
        );

        // Update the pairing request with the real node ID
        let _ = self
            .pairing_store
            .upsert_request("clawkietalkie", &real_node_id, None);

        // Generate and log pairing payload for QR code
        let payload_json = node.pairing_payload_json().await;
        info!(
            pairing_code = %pairing_code,
            "ClawkieTalkie: ready for pairing"
        );
        info!(
            payload = %payload_json,
            "ClawkieTalkie: pairing payload (scan QR or paste JSON)"
        );

        // Store the node
        {
            let mut node_guard = self.node.lock().await;
            *node_guard = Some(node.clone());
        }

        // Create message channel
        let (msg_tx, msg_rx) = mpsc::channel::<IncomingMessage>(64);
        let (shutdown_tx, mut shutdown_rx) = mpsc::channel::<()>(1);

        {
            let mut stx = self.shutdown_tx.lock().await;
            *stx = Some(shutdown_tx);
        }

        // Spawn accept loop
        let peers = self.peers.clone();
        let pairing_store = self.pairing_store.clone();

        tokio::spawn(async move {
            info!("ClawkieTalkie: accept loop started");

            loop {
                tokio::select! {
                    _ = shutdown_rx.recv() => {
                        info!("ClawkieTalkie: accept loop shutting down");
                        break;
                    }
                    result = node.accept() => {
                        match result {
                            Ok(peer_node_id) => {
                                info!(peer_id = %peer_node_id, "ClawkieTalkie: peer connected");

                                // Check if peer is allowed
                                let allowed = pairing_store
                                    .is_sender_allowed("clawkietalkie", &peer_node_id, None)
                                    .unwrap_or(false);

                                if !allowed {
                                    warn!(
                                        peer_id = %peer_node_id,
                                        "ClawkieTalkie: peer not in allow list, requires pairing approval"
                                    );
                                    // Still register the peer so they can be approved
                                    let _ = pairing_store
                                        .upsert_request("clawkietalkie", &peer_node_id, None);
                                }

                                // Register peer
                                let display_name = super::fsm::node_country(&peer_node_id).to_string();
                                {
                                    let mut peers_guard = peers.write().await;
                                    peers_guard.insert(
                                        peer_node_id.clone(),
                                        PeerState {
                                            node_id: peer_node_id.clone(),
                                            display_name: display_name.clone(),
                                        },
                                    );
                                }

                                // Spawn receive loop for this peer
                                let msg_tx = msg_tx.clone();
                                let node_recv = node.clone();
                                let peer_id = peer_node_id.clone();
                                let peer_display = display_name;

                                tokio::spawn(async move {
                                    loop {
                                        match node_recv.receive().await {
                                            Ok(data) => {
                                                match serde_json::from_slice::<ProtocolMessage>(&data) {
                                                    Ok(proto_msg) => {
                                                        if let Some(incoming) = protocol_to_incoming(
                                                            &peer_id,
                                                            &peer_display,
                                                            &proto_msg,
                                                        ) {
                                                            if msg_tx.send(incoming).await.is_err() {
                                                                debug!("ClawkieTalkie: message channel closed");
                                                                break;
                                                            }
                                                        }
                                                    }
                                                    Err(e) => {
                                                        warn!(
                                                            peer_id = %peer_id,
                                                            error = %e,
                                                            "ClawkieTalkie: failed to parse protocol message"
                                                        );
                                                    }
                                                }
                                            }
                                            Err(e) => {
                                                info!(
                                                    peer_id = %peer_id,
                                                    error = %e,
                                                    "ClawkieTalkie: peer disconnected"
                                                );
                                                break;
                                            }
                                        }
                                    }
                                });
                            }
                            Err(e) => {
                                warn!(error = %e, "ClawkieTalkie: accept failed");
                                // Brief pause before retrying
                                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                            }
                        }
                    }
                }
            }
        });

        let stream: MessageStream = Box::pin(ReceiverStream::new(msg_rx));
        Ok(stream)
    }

    async fn respond(
        &self,
        msg: &IncomingMessage,
        response: OutgoingResponse,
    ) -> Result<(), ChannelError> {
        let node_guard = self.node.lock().await;
        let node = node_guard
            .as_ref()
            .ok_or_else(|| ChannelError::SendFailed {
                name: "clawkietalkie".to_string(),
                reason: "Node not initialized".to_string(),
            })?;

        let proto_msg = ProtocolMessage::Response {
            content: response.content,
            thread_id: response.thread_id.or(msg.thread_id.clone()),
        };

        let data = serde_json::to_vec(&proto_msg).map_err(|e| ChannelError::SendFailed {
            name: "clawkietalkie".to_string(),
            reason: format!("Failed to serialize response: {e}"),
        })?;

        node.send(&data)
            .await
            .map_err(|e| ChannelError::SendFailed {
                name: "clawkietalkie".to_string(),
                reason: e,
            })?;

        Ok(())
    }

    async fn send_status(
        &self,
        status: StatusUpdate,
        _metadata: &serde_json::Value,
    ) -> Result<(), ChannelError> {
        let node_guard = self.node.lock().await;
        let node = match node_guard.as_ref() {
            Some(n) => n,
            None => return Ok(()), // Not connected, silently ignore
        };

        let proto_msg = match status {
            StatusUpdate::Thinking(msg) => ProtocolMessage::Status(StatusPayload::running(msg)),
            StatusUpdate::ToolStarted { name } => {
                ProtocolMessage::Status(StatusPayload::running(format!("Running {name}")))
            }
            StatusUpdate::ToolCompleted { name, success } => {
                let task = if success {
                    format!("{name} completed")
                } else {
                    format!("{name} failed")
                };
                ProtocolMessage::Status(StatusPayload::running(task))
            }
            StatusUpdate::ToolResult { name, preview } => {
                ProtocolMessage::Status(StatusPayload::running(format!("{name}: {preview}")))
            }
            StatusUpdate::StreamChunk(text) => ProtocolMessage::StreamChunk { text },
            StatusUpdate::Status(msg) => ProtocolMessage::Status(StatusPayload::running(msg)),
            StatusUpdate::JobStarted { title, .. } => {
                ProtocolMessage::Status(StatusPayload::running(title))
            }
            StatusUpdate::ApprovalNeeded {
                request_id,
                tool_name,
                description,
                parameters,
            } => ProtocolMessage::ApprovalRequest(ApprovalPayload {
                request_id,
                tool_type: tool_name,
                description,
                details: serde_json::to_string(&parameters).unwrap_or_default(),
                timeout_seconds: 60,
                created_at: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0),
            }),
            StatusUpdate::AuthRequired { .. } | StatusUpdate::AuthCompleted { .. } => {
                return Ok(());
            }
        };

        let data = serde_json::to_vec(&proto_msg).map_err(|e| ChannelError::SendFailed {
            name: "clawkietalkie".to_string(),
            reason: format!("Failed to serialize status: {e}"),
        })?;

        // Best effort - don't fail if send fails
        if let Err(e) = node.send(&data).await {
            debug!(error = %e, "ClawkieTalkie: failed to send status");
        }

        Ok(())
    }

    async fn broadcast(
        &self,
        _user_id: &str,
        response: OutgoingResponse,
    ) -> Result<(), ChannelError> {
        let node_guard = self.node.lock().await;
        let node = match node_guard.as_ref() {
            Some(n) => n,
            None => return Ok(()),
        };

        let proto_msg = ProtocolMessage::Response {
            content: response.content,
            thread_id: response.thread_id,
        };

        let data = serde_json::to_vec(&proto_msg).map_err(|e| ChannelError::SendFailed {
            name: "clawkietalkie".to_string(),
            reason: format!("Failed to serialize broadcast: {e}"),
        })?;

        if let Err(e) = node.send(&data).await {
            debug!(error = %e, "ClawkieTalkie: failed to broadcast");
        }

        Ok(())
    }

    async fn health_check(&self) -> Result<(), ChannelError> {
        let node_guard = self.node.lock().await;
        match node_guard.as_ref() {
            Some(node) => {
                if node.is_connected().await {
                    Ok(())
                } else {
                    // Node exists but no peer connected - still healthy (waiting for connection)
                    Ok(())
                }
            }
            None => Err(ChannelError::HealthCheckFailed {
                name: "clawkietalkie".to_string(),
            }),
        }
    }

    async fn shutdown(&self) -> Result<(), ChannelError> {
        info!("ClawkieTalkie: shutting down");

        // Signal accept loop to stop
        let mut stx = self.shutdown_tx.lock().await;
        if let Some(tx) = stx.take() {
            let _ = tx.send(()).await;
        }

        // Disconnect node
        let mut node_guard = self.node.lock().await;
        if let Some(node) = node_guard.as_ref() {
            node.disconnect().await;
        }
        *node_guard = None;

        // Clear peers
        self.peers.write().await.clear();

        info!("ClawkieTalkie: shutdown complete");
        Ok(())
    }
}

/// Convert a protocol message from a peer into an `IncomingMessage`.
///
/// Returns `None` for messages that don't map to incoming messages
/// (e.g., approval responses are handled differently).
fn protocol_to_incoming(
    peer_id: &str,
    peer_display: &str,
    msg: &ProtocolMessage,
) -> Option<IncomingMessage> {
    match msg {
        ProtocolMessage::Prompt { text, thread_id } => {
            let mut incoming = IncomingMessage::new("clawkietalkie", peer_id, text.clone())
                .with_user_name(peer_display);
            if let Some(tid) = thread_id {
                incoming = incoming.with_thread(tid.clone());
            }
            Some(incoming)
        }
        ProtocolMessage::QuickCommand { command } => {
            // Quick commands are sent as special messages with metadata
            let incoming = IncomingMessage::new("clawkietalkie", peer_id, format!("/{command}"))
                .with_user_name(peer_display)
                .with_metadata(serde_json::json!({
                    "quick_command": true,
                    "command": command,
                }));
            Some(incoming)
        }
        ProtocolMessage::ApprovalResponse(resp) => {
            // Approval responses are sent as messages with metadata for the agent to handle
            let content = if resp.approved {
                format!("Approved: {}", resp.request_id)
            } else {
                format!("Denied: {}", resp.request_id)
            };
            let incoming = IncomingMessage::new("clawkietalkie", peer_id, content)
                .with_user_name(peer_display)
                .with_metadata(serde_json::json!({
                    "approval_response": true,
                    "request_id": resp.request_id,
                    "approved": resp.approved,
                }));
            Some(incoming)
        }
        // IronClaw -> Peer messages don't generate incoming messages
        ProtocolMessage::Status(_)
        | ProtocolMessage::Response { .. }
        | ProtocolMessage::ApprovalRequest(_)
        | ProtocolMessage::StreamChunk { .. }
        | ProtocolMessage::ConversationUpdate { .. } => None,
    }
}
