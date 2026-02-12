//! Swift FFI bindings for ClawkieTalkie - only compiled with "ffi" feature.
//!
//! Provides async functions accessible from Swift via swift-bridge.

use crate::clawkietalkie::fsm::{node_country, session_name};
use crate::clawkietalkie::node::ClawkieTalkieNode;
use crate::clawkietalkie::protocol;
use once_cell::sync::OnceCell;
use std::sync::Arc;
use tokio::sync::Mutex;

// Global node instance (since swift-bridge has limitations with opaque types + async)
static NODE: OnceCell<Arc<Mutex<Option<ClawkieTalkieNode>>>> = OnceCell::new();

fn get_node_storage() -> &'static Arc<Mutex<Option<ClawkieTalkieNode>>> {
    NODE.get_or_init(|| Arc::new(Mutex::new(None)))
}

#[swift_bridge::bridge]
mod ffi {
    extern "Rust" {
        // Initialize the ClawkieTalkie node
        async fn initialize_node(pairing_code: String) -> Result<String, String>;

        // Get the node ID (call after initialize_node)
        fn get_node_id() -> Result<String, String>;

        // Get pairing payload as JSON (includes EndpointAddr with relay URLs)
        async fn get_pairing_payload() -> Result<String, String>;

        // Connect to a peer using their EndpointAddr JSON (includes relay URLs)
        async fn connect_to_peer(endpoint_addr_json: String) -> Result<(), String>;

        // Accept an incoming connection
        // Returns the peer's node ID on success
        async fn accept_connection() -> Result<String, String>;

        // Send raw bytes
        async fn send_bytes(data: Vec<u8>) -> Result<(), String>;

        // Receive raw bytes
        async fn receive_bytes() -> Result<Vec<u8>, String>;

        // Check connection status
        fn is_connected() -> bool;

        // Disconnect
        async fn disconnect();

        // High-level: send a prompt
        async fn send_prompt(prompt: String, thread_id: String) -> Result<(), String>;

        // High-level: send a quick command
        async fn send_quick_command(command: String) -> Result<(), String>;

        // High-level: send approval response
        async fn send_approval_response(request_id: String, approved: bool) -> Result<(), String>;

        // Parse status message from bytes
        fn parse_status(data: &[u8]) -> Result<String, String>;

        // Parse approval request from bytes
        fn parse_approval(data: &[u8]) -> Result<String, String>;

        // Get location name from node ID (e.g., "California", "Japan")
        fn get_node_location(node_id: String) -> String;

        // Get session name from two node IDs (e.g., "Cumulus Dawn")
        fn get_session_name(node_a: String, node_b: String) -> String;
    }
}

// Runtime helper
fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceCell<tokio::runtime::Runtime> = OnceCell::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to create tokio runtime")
    })
}

async fn initialize_node(pairing_code: String) -> Result<String, String> {
    let node = ClawkieTalkieNode::new(pairing_code, false).await?;
    let node_id = node.node_id();
    let storage = get_node_storage();
    {
        let mut guard = storage.lock().await;
        *guard = Some(node);
    }
    Ok(node_id)
}

fn get_node_id() -> Result<String, String> {
    let storage = get_node_storage();
    let guard = runtime().block_on(storage.lock());
    guard.as_ref().map_or_else(
        || Err("Node not initialized".to_string()),
        |node| Ok(node.node_id()),
    )
}

async fn get_pairing_payload() -> Result<String, String> {
    let storage = get_node_storage();
    let node = {
        let guard = storage.lock().await;
        match guard.as_ref() {
            Some(n) => n.clone(),
            None => return Err("Node not initialized".to_string()),
        }
    };
    Ok(node.pairing_payload_json().await)
}

async fn connect_to_peer(endpoint_addr_json: String) -> Result<(), String> {
    let storage = get_node_storage();
    let node = {
        let guard = storage.lock().await;
        match guard.as_ref() {
            Some(n) => n.clone(),
            None => return Err("Node not initialized".to_string()),
        }
    };
    node.connect(&endpoint_addr_json).await
}

async fn accept_connection() -> Result<String, String> {
    let storage = get_node_storage();
    let node = {
        let guard = storage.lock().await;
        match guard.as_ref() {
            Some(n) => n.clone(),
            None => return Err("Node not initialized".to_string()),
        }
    };
    node.accept().await
}

async fn send_bytes(data: Vec<u8>) -> Result<(), String> {
    let storage = get_node_storage();
    let node = {
        let guard = storage.lock().await;
        match guard.as_ref() {
            Some(n) => n.clone(),
            None => return Err("Node not initialized".to_string()),
        }
    };
    node.send(&data).await
}

async fn receive_bytes() -> Result<Vec<u8>, String> {
    let storage = get_node_storage();
    let node = {
        let guard = storage.lock().await;
        match guard.as_ref() {
            Some(n) => n.clone(),
            None => return Err("Node not initialized".to_string()),
        }
    };
    node.receive().await
}

fn is_connected() -> bool {
    let storage = get_node_storage();
    runtime().block_on(async {
        let guard = storage.lock().await;
        match guard.as_ref() {
            Some(node) => node.is_connected().await,
            None => false,
        }
    })
}

async fn disconnect() {
    let storage = get_node_storage();
    let node = {
        let guard = storage.lock().await;
        guard.as_ref().cloned()
    };
    if let Some(n) = node {
        n.disconnect().await;
    }
}

async fn send_prompt(prompt: String, thread_id: String) -> Result<(), String> {
    let msg = protocol::ProtocolMessage::Prompt {
        text: prompt,
        thread_id: if thread_id.is_empty() {
            None
        } else {
            Some(thread_id)
        },
    };
    let data = serde_json::to_vec(&msg).map_err(|e| e.to_string())?;
    send_bytes(data).await
}

async fn send_quick_command(command: String) -> Result<(), String> {
    let msg = protocol::ProtocolMessage::QuickCommand { command };
    let data = serde_json::to_vec(&msg).map_err(|e| e.to_string())?;
    send_bytes(data).await
}

async fn send_approval_response(request_id: String, approved: bool) -> Result<(), String> {
    let msg = protocol::ProtocolMessage::ApprovalResponse(protocol::ApprovalResponsePayload {
        request_id,
        approved,
    });
    let data = serde_json::to_vec(&msg).map_err(|e| e.to_string())?;
    send_bytes(data).await
}

fn parse_status(data: &[u8]) -> Result<String, String> {
    let msg: protocol::StatusPayload = serde_json::from_slice(data).map_err(|e| e.to_string())?;
    serde_json::to_string(&msg).map_err(|e| e.to_string())
}

fn parse_approval(data: &[u8]) -> Result<String, String> {
    let msg: protocol::ApprovalPayload = serde_json::from_slice(data).map_err(|e| e.to_string())?;
    serde_json::to_string(&msg).map_err(|e| e.to_string())
}

fn get_node_location(node_id: String) -> String {
    node_country(&node_id).to_string()
}

fn get_session_name(node_a: String, node_b: String) -> String {
    session_name(&node_a, &node_b)
}
