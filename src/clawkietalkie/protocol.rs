//! Protocol message types for ClawkieTalkie P2P communication.
//!
//! IronClaw-specific protocol, dropping OpenCode-specific types (HookStatus, HookConfigStatus).

use serde::{Deserialize, Serialize};
use typeshare::typeshare;

/// Protocol messages for ClawkieTalkie.
#[typeshare]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ProtocolMessage {
    // === Peer -> IronClaw ===
    /// Text prompt from a connected peer.
    Prompt {
        text: String,
        thread_id: Option<String>,
    },
    /// Quick command from a connected peer (e.g., "status", "cancel").
    QuickCommand { command: String },
    /// Response to a tool approval request.
    ApprovalResponse(ApprovalResponsePayload),

    // === IronClaw -> Peer ===
    /// Agent status update.
    Status(StatusPayload),
    /// Agent response to a prompt.
    Response {
        content: String,
        thread_id: Option<String>,
    },
    /// Tool approval request sent to peer.
    ApprovalRequest(ApprovalPayload),
    /// Streaming text chunk.
    StreamChunk { text: String },
    /// Conversation history update.
    ConversationUpdate { items: Vec<ConversationItem> },
}

/// Status update payload sent from IronClaw to peer.
#[typeshare]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusPayload {
    /// Whether the agent is currently processing.
    pub is_running: bool,
    /// Current task name/description.
    pub current_task: Option<String>,
    /// List of file paths being modified.
    pub files: Vec<String>,
    /// Progress percentage (0-100) if available.
    pub progress: Option<u8>,
    /// Last activity timestamp (Unix epoch seconds).
    pub last_activity: u64,
}

impl StatusPayload {
    /// Create a new idle status.
    #[must_use]
    pub fn idle() -> Self {
        Self {
            is_running: false,
            current_task: None,
            files: Vec::new(),
            progress: None,
            last_activity: current_timestamp(),
        }
    }

    /// Create a "running" status with a task description.
    #[must_use]
    pub fn running(task: impl Into<String>) -> Self {
        Self {
            is_running: true,
            current_task: Some(task.into()),
            files: Vec::new(),
            progress: None,
            last_activity: current_timestamp(),
        }
    }
}

impl Default for StatusPayload {
    fn default() -> Self {
        Self::idle()
    }
}

/// Tool approval request payload.
#[typeshare]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalPayload {
    /// Unique ID for this request.
    pub request_id: String,
    /// Type of tool (e.g., "shell", "file_write", "http").
    pub tool_type: String,
    /// Human-readable description of what the tool will do.
    pub description: String,
    /// Detailed tool parameters as JSON string.
    pub details: String,
    /// Timeout in seconds before auto-deny.
    pub timeout_seconds: u32,
    /// Timestamp when request was created.
    pub created_at: u64,
}

impl ApprovalPayload {
    /// Create a new approval request.
    #[must_use]
    pub fn new(
        request_id: impl Into<String>,
        tool_type: impl Into<String>,
        description: impl Into<String>,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            tool_type: tool_type.into(),
            description: description.into(),
            details: String::new(),
            timeout_seconds: 60,
            created_at: current_timestamp(),
        }
    }
}

/// Tool approval response payload.
#[typeshare]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalResponsePayload {
    /// The `request_id` this responds to.
    pub request_id: String,
    /// Whether the tool call was approved.
    pub approved: bool,
}

/// A single conversation item.
#[typeshare]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConversationItem {
    /// Unique ID for this item.
    pub id: String,
    /// Timestamp (Unix epoch seconds).
    pub timestamp: u64,
    /// Type of item.
    #[serde(rename = "item_type")]
    pub item_type: ConversationItemType,
    /// Tool name (for tool calls).
    #[serde(rename = "tool_name")]
    pub tool_name: Option<String>,
    /// Status of this item.
    pub status: ConversationStatus,
    /// Content/parameters.
    pub content: String,
    /// Result/output (for completed tool calls).
    pub result: Option<String>,
}

/// Type of conversation item.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConversationItemType {
    /// User prompt input.
    #[serde(rename = "userPrompt")]
    UserPrompt,
    /// Assistant message.
    #[serde(rename = "assistantMessage")]
    AssistantMessage,
    /// Tool call.
    #[serde(rename = "toolCall")]
    ToolCall,
    /// Tool result.
    #[serde(rename = "toolResult")]
    ToolResult,
    /// System message.
    #[serde(rename = "systemMessage")]
    SystemMessage,
}

/// Status of a conversation item.
#[typeshare]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConversationStatus {
    /// Completed successfully.
    #[serde(rename = "success")]
    Success,
    /// Error occurred.
    #[serde(rename = "error")]
    Error,
    /// In progress.
    #[serde(rename = "pending")]
    Pending,
    /// Warning.
    #[serde(rename = "warning")]
    Warning,
}

/// Quick command constants.
pub mod quick_commands {
    /// Request status update.
    pub const STATUS: &str = "status";
    /// Cancel current operation.
    pub const CANCEL: &str = "cancel";
    /// Pause execution.
    pub const PAUSE: &str = "pause";
    /// Continue execution.
    pub const CONTINUE: &str = "continue";
}

fn current_timestamp() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_prompt_serialization() {
        let msg = ProtocolMessage::Prompt {
            text: "Hello".to_string(),
            thread_id: None,
        };
        let json = serde_json::to_string(&msg).unwrap();
        assert!(json.contains("Prompt"));
        assert!(json.contains("Hello"));

        let parsed: ProtocolMessage = serde_json::from_str(&json).unwrap();
        match parsed {
            ProtocolMessage::Prompt { text, thread_id } => {
                assert_eq!(text, "Hello");
                assert!(thread_id.is_none());
            }
            _ => panic!("Wrong variant"),
        }
    }

    #[test]
    fn test_status_serialization() {
        let status = StatusPayload::running("Building project");
        let msg = ProtocolMessage::Status(status);
        let json = serde_json::to_string(&msg).unwrap();
        let parsed: ProtocolMessage = serde_json::from_str(&json).unwrap();
        match parsed {
            ProtocolMessage::Status(s) => {
                assert!(s.is_running);
                assert_eq!(s.current_task, Some("Building project".to_string()));
            }
            _ => panic!("Wrong variant"),
        }
    }

    #[test]
    fn test_approval_roundtrip() {
        let req = ApprovalPayload::new("req-123", "shell", "Run cargo build");
        let msg = ProtocolMessage::ApprovalRequest(req);
        let json = serde_json::to_string(&msg).unwrap();
        let parsed: ProtocolMessage = serde_json::from_str(&json).unwrap();
        match parsed {
            ProtocolMessage::ApprovalRequest(a) => {
                assert_eq!(a.request_id, "req-123");
                assert_eq!(a.tool_type, "shell");
            }
            _ => panic!("Wrong variant"),
        }
    }
}
