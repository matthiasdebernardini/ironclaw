//! Anthropic Messages API provider implementation.
//!
//! Calls the Anthropic Messages API directly using an API key.
//! Handles the differences from the OpenAI format:
//! - `x-api-key` header (not Bearer)
//! - System prompt as top-level `system` field
//! - Tool schemas use `input_schema` (not `parameters`)
//! - Tool results sent as `role: "user"` with `tool_result` content blocks
//! - `max_tokens` is required (defaults to 8192)

use async_trait::async_trait;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use secrecy::ExposeSecret;
use serde::{Deserialize, Serialize};

use crate::config::AnthropicConfig;
use crate::error::LlmError;
use crate::llm::provider::{
    ChatMessage, CompletionRequest, CompletionResponse, FinishReason, LlmProvider, ModelMetadata,
    Role, ToolCall, ToolCompletionRequest, ToolCompletionResponse, ToolDefinition,
};

const DEFAULT_MAX_TOKENS: u32 = 8192;
const API_VERSION: &str = "2023-06-01";

/// Anthropic Messages API provider.
pub struct AnthropicProvider {
    client: Client,
    config: AnthropicConfig,
    active_model: std::sync::RwLock<String>,
}

impl AnthropicProvider {
    /// Create a new Anthropic provider.
    pub fn new(config: AnthropicConfig) -> Result<Self, LlmError> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(120))
            .build()
            .unwrap_or_else(|_| Client::new());

        let active_model = std::sync::RwLock::new(config.model.clone());
        Ok(Self {
            client,
            config,
            active_model,
        })
    }

    fn api_url(&self) -> String {
        format!("{}/v1/messages", self.config.base_url)
    }

    fn api_key(&self) -> &str {
        self.config.api_key.expose_secret()
    }

    /// Send a request to the Anthropic Messages API.
    async fn send_request(&self, body: &ApiRequest) -> Result<ApiResponse, LlmError> {
        let url = self.api_url();

        tracing::debug!("Sending request to Anthropic: {}", url);

        let response = self
            .client
            .post(&url)
            .header("x-api-key", self.api_key())
            .header("anthropic-version", API_VERSION)
            .header("Content-Type", "application/json")
            .json(body)
            .send()
            .await
            .map_err(|e| {
                tracing::error!("Anthropic request failed: {}", e);
                LlmError::RequestFailed {
                    provider: "anthropic".to_string(),
                    reason: e.to_string(),
                }
            })?;

        let status = response.status();
        let response_text = response.text().await.unwrap_or_default();

        tracing::debug!("Anthropic response status: {}", status);
        tracing::debug!("Anthropic response body: {}", response_text);

        if !status.is_success() {
            if status.as_u16() == 401 {
                return Err(LlmError::AuthFailed {
                    provider: "anthropic".to_string(),
                });
            }
            if status.as_u16() == 429 {
                return Err(LlmError::RateLimited {
                    provider: "anthropic".to_string(),
                    retry_after: None,
                });
            }

            // Try to parse error body
            if let Ok(err_resp) = serde_json::from_str::<ApiErrorResponse>(&response_text) {
                return Err(LlmError::RequestFailed {
                    provider: "anthropic".to_string(),
                    reason: format!("{}: {}", err_resp.error.error_type, err_resp.error.message),
                });
            }

            return Err(LlmError::RequestFailed {
                provider: "anthropic".to_string(),
                reason: format!("HTTP {}: {}", status, response_text),
            });
        }

        serde_json::from_str(&response_text).map_err(|e| LlmError::InvalidResponse {
            provider: "anthropic".to_string(),
            reason: format!("JSON parse error: {}. Raw: {}", e, response_text),
        })
    }
}

/// Convert internal messages to Anthropic API format.
///
/// Returns (system_prompt, messages) where system messages are extracted
/// into the top-level system field.
fn convert_messages(messages: Vec<ChatMessage>) -> (Option<String>, Vec<ApiMessage>) {
    let mut system_parts: Vec<String> = Vec::new();
    let mut api_messages: Vec<ApiMessage> = Vec::new();

    for msg in messages {
        match msg.role {
            Role::System => {
                system_parts.push(msg.content);
            }
            Role::User => {
                api_messages.push(ApiMessage {
                    role: "user".to_string(),
                    content: ApiContent::Text(msg.content),
                });
            }
            Role::Assistant => {
                if let Some(ref tool_calls) = msg.tool_calls {
                    // Assistant message with tool calls -> content blocks
                    let mut blocks: Vec<ContentBlock> = Vec::new();
                    if !msg.content.is_empty() {
                        blocks.push(ContentBlock::Text {
                            text: msg.content.clone(),
                        });
                    }
                    for tc in tool_calls {
                        blocks.push(ContentBlock::ToolUse {
                            id: tc.id.clone(),
                            name: tc.name.clone(),
                            input: tc.arguments.clone(),
                        });
                    }
                    api_messages.push(ApiMessage {
                        role: "assistant".to_string(),
                        content: ApiContent::Blocks(blocks),
                    });
                } else {
                    api_messages.push(ApiMessage {
                        role: "assistant".to_string(),
                        content: ApiContent::Text(msg.content),
                    });
                }
            }
            Role::Tool => {
                // Tool results -> role: "user" with tool_result content blocks.
                // Anthropic requires tool results to be in a user message.
                // Multiple consecutive tool results can be batched into one user message.
                let block = ContentBlock::ToolResult {
                    tool_use_id: msg.tool_call_id.unwrap_or_default(),
                    content: msg.content,
                };

                // Try to merge with the last message if it's already a user message
                // containing tool results.
                if let Some(last) = api_messages.last_mut() {
                    if last.role == "user" {
                        if let ApiContent::Blocks(ref mut blocks) = last.content {
                            if blocks
                                .iter()
                                .all(|b| matches!(b, ContentBlock::ToolResult { .. }))
                            {
                                blocks.push(block);
                                continue;
                            }
                        }
                    }
                }

                api_messages.push(ApiMessage {
                    role: "user".to_string(),
                    content: ApiContent::Blocks(vec![block]),
                });
            }
        }
    }

    let system = if system_parts.is_empty() {
        None
    } else {
        Some(system_parts.join("\n\n"))
    };

    (system, api_messages)
}

/// Convert tool definitions to Anthropic format.
fn convert_tools(tools: Vec<ToolDefinition>) -> Vec<ApiTool> {
    tools
        .into_iter()
        .map(|t| ApiTool {
            name: t.name,
            description: t.description,
            input_schema: t.parameters,
        })
        .collect()
}

fn map_stop_reason(reason: &str) -> FinishReason {
    match reason {
        "end_turn" => FinishReason::Stop,
        "max_tokens" => FinishReason::Length,
        "tool_use" => FinishReason::ToolUse,
        "stop_sequence" => FinishReason::Stop,
        _ => FinishReason::Unknown,
    }
}

#[async_trait]
impl LlmProvider for AnthropicProvider {
    fn model_name(&self) -> &str {
        &self.config.model
    }

    fn cost_per_token(&self) -> (Decimal, Decimal) {
        // Claude Sonnet 4 pricing (per token)
        // $3/M input, $15/M output
        (dec!(0.000003), dec!(0.000015))
    }

    async fn complete(&self, req: CompletionRequest) -> Result<CompletionResponse, LlmError> {
        let (system, messages) = convert_messages(req.messages);

        let request = ApiRequest {
            model: self.active_model_name(),
            system,
            messages,
            max_tokens: req.max_tokens.unwrap_or(DEFAULT_MAX_TOKENS),
            temperature: req.temperature,
            stop_sequences: req.stop_sequences,
            tools: None,
            tool_choice: None,
        };

        let response = self.send_request(&request).await?;

        // Extract text from content blocks
        let text = response
            .content
            .iter()
            .filter_map(|block| match block {
                ResponseBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("");

        Ok(CompletionResponse {
            content: text,
            input_tokens: response.usage.input_tokens,
            output_tokens: response.usage.output_tokens,
            finish_reason: map_stop_reason(&response.stop_reason.unwrap_or_default()),
            response_id: Some(response.id),
        })
    }

    async fn complete_with_tools(
        &self,
        req: ToolCompletionRequest,
    ) -> Result<ToolCompletionResponse, LlmError> {
        let (system, messages) = convert_messages(req.messages);
        let tools = convert_tools(req.tools);

        let tool_choice = req.tool_choice.map(|choice| match choice.as_str() {
            "none" => ApiToolChoice::Object {
                tool_choice_type: "none".to_string(),
                name: None,
            },
            "required" => ApiToolChoice::Object {
                tool_choice_type: "any".to_string(),
                name: None,
            },
            _ => ApiToolChoice::Object {
                tool_choice_type: "auto".to_string(),
                name: None,
            },
        });

        let request = ApiRequest {
            model: self.active_model_name(),
            system,
            messages,
            max_tokens: req.max_tokens.unwrap_or(DEFAULT_MAX_TOKENS),
            temperature: req.temperature,
            stop_sequences: None,
            tools: if tools.is_empty() { None } else { Some(tools) },
            tool_choice,
        };

        let response = self.send_request(&request).await?;

        let mut text = String::new();
        let mut tool_calls = Vec::new();

        for block in &response.content {
            match block {
                ResponseBlock::Text { text: t } => {
                    text.push_str(t);
                }
                ResponseBlock::ToolUse { id, name, input } => {
                    tool_calls.push(ToolCall {
                        id: id.clone(),
                        name: name.clone(),
                        arguments: input.clone(),
                    });
                }
            }
        }

        let finish_reason = map_stop_reason(&response.stop_reason.unwrap_or_default());

        Ok(ToolCompletionResponse {
            content: if text.is_empty() { None } else { Some(text) },
            tool_calls,
            input_tokens: response.usage.input_tokens,
            output_tokens: response.usage.output_tokens,
            finish_reason,
            response_id: Some(response.id),
        })
    }

    async fn model_metadata(&self) -> Result<ModelMetadata, LlmError> {
        // Anthropic doesn't have a models endpoint, return known info
        let active = self.active_model_name();
        let context_length = match active.as_str() {
            m if m.contains("opus") => Some(200_000),
            m if m.contains("sonnet") => Some(200_000),
            m if m.contains("haiku") => Some(200_000),
            _ => Some(200_000),
        };
        Ok(ModelMetadata {
            id: active,
            context_length,
        })
    }

    fn active_model_name(&self) -> String {
        self.active_model
            .read()
            .expect("active_model lock poisoned")
            .clone()
    }

    fn set_model(&self, model: &str) -> Result<(), LlmError> {
        let mut guard = self
            .active_model
            .write()
            .expect("active_model lock poisoned");
        *guard = model.to_string();
        Ok(())
    }
}

// ==================== API Types ====================

#[derive(Debug, Serialize)]
struct ApiRequest {
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    system: Option<String>,
    messages: Vec<ApiMessage>,
    max_tokens: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stop_sequences: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tools: Option<Vec<ApiTool>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_choice: Option<ApiToolChoice>,
}

#[derive(Debug, Serialize)]
struct ApiMessage {
    role: String,
    content: ApiContent,
}

/// Content can be a simple string or an array of content blocks.
#[derive(Debug, Serialize)]
#[serde(untagged)]
enum ApiContent {
    Text(String),
    Blocks(Vec<ContentBlock>),
}

#[derive(Debug, Serialize)]
#[serde(tag = "type")]
enum ContentBlock {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "tool_use")]
    ToolUse {
        id: String,
        name: String,
        input: serde_json::Value,
    },
    #[serde(rename = "tool_result")]
    ToolResult {
        tool_use_id: String,
        content: String,
    },
}

#[derive(Debug, Serialize)]
struct ApiTool {
    name: String,
    description: String,
    input_schema: serde_json::Value,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum ApiToolChoice {
    Object {
        #[serde(rename = "type")]
        tool_choice_type: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
}

// Response types

#[derive(Debug, Deserialize)]
struct ApiResponse {
    id: String,
    content: Vec<ResponseBlock>,
    stop_reason: Option<String>,
    usage: ApiUsage,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum ResponseBlock {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "tool_use")]
    ToolUse {
        id: String,
        name: String,
        input: serde_json::Value,
    },
}

#[derive(Debug, Deserialize)]
struct ApiUsage {
    input_tokens: u32,
    output_tokens: u32,
}

#[derive(Debug, Deserialize)]
struct ApiErrorResponse {
    error: ApiError,
}

#[derive(Debug, Deserialize)]
struct ApiError {
    #[serde(rename = "type")]
    error_type: String,
    message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_convert_messages_system_extraction() {
        let messages = vec![
            ChatMessage::system("You are helpful"),
            ChatMessage::user("Hello"),
            ChatMessage::assistant("Hi!"),
        ];

        let (system, api_msgs) = convert_messages(messages);
        assert_eq!(system, Some("You are helpful".to_string()));
        assert_eq!(api_msgs.len(), 2);
        assert_eq!(api_msgs[0].role, "user");
        assert_eq!(api_msgs[1].role, "assistant");
    }

    #[test]
    fn test_convert_messages_multiple_system() {
        let messages = vec![
            ChatMessage::system("First"),
            ChatMessage::system("Second"),
            ChatMessage::user("Hello"),
        ];

        let (system, api_msgs) = convert_messages(messages);
        assert_eq!(system, Some("First\n\nSecond".to_string()));
        assert_eq!(api_msgs.len(), 1);
    }

    #[test]
    fn test_convert_messages_no_system() {
        let messages = vec![ChatMessage::user("Hello")];

        let (system, api_msgs) = convert_messages(messages);
        assert!(system.is_none());
        assert_eq!(api_msgs.len(), 1);
    }

    #[test]
    fn test_convert_messages_tool_results_batched() {
        let messages = vec![
            ChatMessage::user("Hello"),
            ChatMessage::assistant_with_tool_calls(
                None,
                vec![
                    ToolCall {
                        id: "call_1".to_string(),
                        name: "tool_a".to_string(),
                        arguments: serde_json::json!({}),
                    },
                    ToolCall {
                        id: "call_2".to_string(),
                        name: "tool_b".to_string(),
                        arguments: serde_json::json!({}),
                    },
                ],
            ),
            ChatMessage::tool_result("call_1", "tool_a", "result_a"),
            ChatMessage::tool_result("call_2", "tool_b", "result_b"),
        ];

        let (_, api_msgs) = convert_messages(messages);
        // user, assistant, user (with 2 tool_result blocks batched)
        assert_eq!(api_msgs.len(), 3);
        assert_eq!(api_msgs[2].role, "user");
        match &api_msgs[2].content {
            ApiContent::Blocks(blocks) => assert_eq!(blocks.len(), 2),
            _ => panic!("expected blocks"),
        }
    }

    #[test]
    fn test_convert_tools() {
        let tools = vec![ToolDefinition {
            name: "my_tool".to_string(),
            description: "Does something".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string" }
                }
            }),
        }];

        let api_tools = convert_tools(tools);
        assert_eq!(api_tools.len(), 1);
        assert_eq!(api_tools[0].name, "my_tool");
        assert_eq!(api_tools[0].description, "Does something");
    }

    #[test]
    fn test_map_stop_reason() {
        assert_eq!(map_stop_reason("end_turn"), FinishReason::Stop);
        assert_eq!(map_stop_reason("max_tokens"), FinishReason::Length);
        assert_eq!(map_stop_reason("tool_use"), FinishReason::ToolUse);
        assert_eq!(map_stop_reason("stop_sequence"), FinishReason::Stop);
        assert_eq!(map_stop_reason("unknown"), FinishReason::Unknown);
    }
}
