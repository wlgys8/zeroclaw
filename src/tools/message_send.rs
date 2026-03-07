//! Message send tool for proactive progress reporting.
//!
//! This tool allows the agent to send standalone messages to the user
//! during long-running tasks. Unlike the normal reply flow, this tool
//! sends independent messages immediately, enabling real-time progress updates.
//!
//! # Example Usage
//!
//! When executing a multi-step task:
//!
//! 1. Agent calls analysis tool
//! 2. Agent calls `message_send` with "Step 1 complete: analyzing data..."
//! 3. Agent calls processing tool
//! 4. Agent calls `message_send` with "Step 2 complete: generating report..."
//! 5. Agent sends final reply
//!
//! # Architecture
//!
//! ```text
//! Tool Loop → message_send tool → Channel.send() → User receives progress
//! ```
//!
//! This is particularly useful for channels that don't support draft updates
//! (like Feishu/Lark), where each message is independent.

use crate::channels::{ChannelContext, SendMessage};
use crate::tools::traits::ToolResult;
use crate::tools::Tool;
use async_trait::async_trait;

/// Message send tool for proactive progress reporting.
///
/// This tool allows agents to send standalone messages at any time,
/// enabling real-time progress updates during long-running tasks.
///
/// The tool retrieves channel context from task_local storage at execution time,
/// allowing a single tool instance to handle messages from different channels.
pub struct MessageSendTool;

impl MessageSendTool {
    /// Create a new message_send tool.
    pub fn new() -> Self {
        Self
    }

    /// Create with default configuration.
    pub fn with_defaults() -> Self {
        Self
    }

    /// Resolve the recipient from tool arguments or return empty string.
    fn resolve_recipient(&self, args: &serde_json::Value) -> String {
        // 1. Check explicit recipient in arguments
        if let Some(recipient) = args.get("recipient").and_then(|r| r.as_str()) {
            if !recipient.is_empty() {
                return recipient.to_string();
            }
        }

        // 2. Check explicit target in arguments (OpenClaw compatibility)
        if let Some(target) = args.get("target").and_then(|t| t.as_str()) {
            if !target.is_empty() {
                return target.to_string();
            }
        }

        // 3. Return empty - caller should use default from context
        String::new()
    }
}

#[async_trait]
impl Tool for MessageSendTool {
    fn name(&self) -> &str {
        "message_send"
    }

    fn description(&self) -> &str {
        "Send a standalone progress message during long-running tasks. This creates a new message (does not edit existing ones). Use sparingly for significant milestones (completed steps, failures, long-running status updates)."
    }

    fn parameters_schema(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "title": "message_send",
            "description": "Send a standalone progress message",
            "properties": {
                "message": {
                    "type": "string",
                    "description": "The message content to send (required)",
                    "minLength": 1,
                    "maxLength": 2000
                },
                "recipient": {
                    "type": "string",
                    "description": "Target chat/user ID (optional, defaults to current conversation)"
                }
            },
            "required": ["message"]
        })
    }

    async fn execute(&self, args: serde_json::Value) -> anyhow::Result<ToolResult> {
        // 1. Extract and validate message
        let message = args
            .get("message")
            .and_then(|m| m.as_str())
            .ok_or_else(|| anyhow::anyhow!("Missing required parameter: message"))?
            .trim();

        if message.is_empty() {
            return Ok(ToolResult {
                success: false,
                output: String::new(),
                error: Some("Parameter 'message' cannot be empty".to_string()),
            });
        }

        // 2. Get channel and default recipient from task_local storage
        let (channel, default_recipient) = match crate::agent::loop_::get_current_channel_context()
        {
            Some(ctx) => ctx,
            None => {
                return Ok(ToolResult {
                        success: false,
                        output: String::new(),
                        error: Some(
                            "message_send tool is only available in channel mode (not CLI mode). \
                             In CLI mode, please use normal replies instead of the message_send tool."
                                .to_string(),
                        ),
                    });
            }
        };

        // 4. Resolve recipient (explicit parameter or default from context)
        //
        // SECURITY: The agent can specify any recipient. This is intentional to allow
        // flexible messaging scenarios (e.g., sending updates to a different channel
        // during multi-agent workflows). If this is not desired, add validation here
        // to restrict recipients to the current conversation or an allowlist.
        //
        // Example validation (if needed):
        // let explicit_recipient = self.resolve_recipient(&args);
        // let final_recipient = if explicit_recipient.is_empty() {
        //     default_recipient
        // } else {
        //     // Validate recipient is allowed
        //     if !self.is_recipient_allowed(&explicit_recipient, &default_recipient) {
        //         return Ok(ToolResult {
        //             success: false,
        //             output: String::new(),
        //             error: Some(format!("Recipient not allowed: {}", explicit_recipient)),
        //         });
        //     }
        //     explicit_recipient
        // };
        let explicit_recipient = self.resolve_recipient(&args);
        let final_recipient = if explicit_recipient.is_empty() {
            default_recipient
        } else {
            explicit_recipient
        };

        // 5. Send message
        tracing::info!(
            recipient = %final_recipient,
            content_len = message.len(),
            "Sending progress message via message_send tool"
        );

        let send_message = SendMessage::new(message.to_string(), final_recipient.clone());

        channel
            .send(&send_message)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to send message: {}", e))?;

        Ok(ToolResult {
            success: true,
            output: format!(
                "Message sent to {}\nPreview: {}",
                final_recipient,
                message.chars().take(100).collect::<String>()
            ),
            error: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channels::traits::Channel;
    use std::sync::Arc;

    // Mock channel for testing
    struct MockChannel {
        sent_messages: Arc<std::sync::Mutex<Vec<(String, String)>>>,
    }

    impl MockChannel {
        fn new() -> Self {
            Self {
                sent_messages: Arc::new(std::sync::Mutex::new(Vec::new())),
            }
        }

        fn get_sent_messages(&self) -> Vec<(String, String)> {
            self.sent_messages.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl Channel for MockChannel {
        fn name(&self) -> &str {
            "mock"
        }

        async fn send(&self, message: &SendMessage) -> anyhow::Result<()> {
            self.sent_messages
                .lock()
                .unwrap()
                .push((message.recipient.clone(), message.content.clone()));
            Ok(())
        }

        async fn listen(
            &self,
            _tx: tokio::sync::mpsc::Sender<crate::channels::traits::ChannelMessage>,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        async fn health_check(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn test_message_send_with_channel() {
        let mock_channel = Arc::new(MockChannel::new());
        let channel_context =
            ChannelContext::new(mock_channel.clone(), "test_recipient".to_string());

        let tool = MessageSendTool::with_defaults();
        let args = serde_json::json!({
            "message": "Test progress message"
        });

        // Use test helper to provide context
        let result = crate::agent::loop_::with_channel_context(channel_context, async {
            tool.execute(args).await.unwrap()
        })
        .await;

        assert!(result.success);
        assert!(result.output.contains("test_recipient"));
        assert!(result.error.is_none());

        let sent = mock_channel.get_sent_messages();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, "test_recipient");
        assert_eq!(sent[0].1, "Test progress message");
    }

    #[tokio::test]
    async fn test_message_send_with_explicit_recipient() {
        let mock_channel = Arc::new(MockChannel::new());
        let channel_context =
            ChannelContext::new(mock_channel.clone(), "default_recipient".to_string());

        let tool = MessageSendTool::with_defaults();
        let args = serde_json::json!({
            "message": "Custom recipient test",
            "recipient": "custom_recipient"
        });

        // Use test helper to provide context
        let result = crate::agent::loop_::with_channel_context(channel_context, async {
            tool.execute(args).await.unwrap()
        })
        .await;

        assert!(result.success);
        let sent = mock_channel.get_sent_messages();
        assert_eq!(sent[0].0, "custom_recipient");
    }

    #[tokio::test]
    async fn test_message_send_cli_mode_fails() {
        let tool = MessageSendTool::with_defaults();
        let args = serde_json::json!({
            "message": "Test message",
        });

        let result = tool.execute(args).await.unwrap();

        assert!(!result.success);
        assert!(result
            .error
            .unwrap()
            .contains("only available in channel mode"));
    }

    #[tokio::test]
    async fn test_message_send_empty_message_fails() {
        let mock_channel = Arc::new(MockChannel::new());
        let channel_context =
            ChannelContext::new(mock_channel.clone(), "test_recipient".to_string());

        let tool = MessageSendTool::with_defaults();
        let args = serde_json::json!({
            "message": "   ",
        });

        // Use test helper to provide context
        let result = crate::agent::loop_::with_channel_context(channel_context, async {
            tool.execute(args).await.unwrap()
        })
        .await;

        assert!(!result.success);
        assert!(result.error.unwrap().contains("cannot be empty"));
    }

    #[test]
    fn test_resolve_recipient_explicit() {
        let tool = MessageSendTool::with_defaults();
        let args = serde_json::json!({ "recipient": "explicit_chat" });
        let recipient = tool.resolve_recipient(&args);
        assert_eq!(recipient, "explicit_chat");
    }

    #[test]
    fn test_resolve_recipient_target_alias() {
        let tool = MessageSendTool::with_defaults();
        let args = serde_json::json!({ "target": "alias_chat" });
        let recipient = tool.resolve_recipient(&args);
        assert_eq!(recipient, "alias_chat");
    }

    #[test]
    fn test_resolve_recipient_empty_returns_empty() {
        let tool = MessageSendTool::with_defaults();
        let args = serde_json::json!({});
        let recipient = tool.resolve_recipient(&args);
        assert!(recipient.is_empty());
    }
}
