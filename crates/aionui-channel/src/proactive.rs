//! Bot-initiated delivery: push an assistant reply to the IM chat behind a
//! conversation when no inbound message started the turn (e.g. a cron run).

use std::sync::Arc;

use aionui_db::{IChannelRepository, IConversationRepository};
use tracing::{debug, info, warn};

use crate::error::ChannelError;
use crate::message_service::ChannelMessageService;
use crate::stream_relay::{
    ChannelSender, ChannelStreamRelay, RelayConfig, format_ask_prompt, throttle_ms_for_platform,
};
use crate::types::PluginType;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ChannelTarget {
    platform: PluginType,
    chat_id: String,
    workspace: Option<String>,
}

/// Resolves the IM chat bound to a conversation and sends replies to it.
pub struct ProactiveChannelDelivery {
    conversation_repo: Arc<dyn IConversationRepository>,
    channel_repo: Arc<dyn IChannelRepository>,
    sender: Arc<dyn ChannelSender>,
}

impl ProactiveChannelDelivery {
    pub fn new(
        conversation_repo: Arc<dyn IConversationRepository>,
        channel_repo: Arc<dyn IChannelRepository>,
        sender: Arc<dyn ChannelSender>,
    ) -> Self {
        Self {
            conversation_repo,
            channel_repo,
            sender,
        }
    }

    /// Whether the conversation belongs to a chat we may still message.
    pub async fn has_target(&self, owner_user_id: &str, conversation_id: &str) -> Result<bool, ChannelError> {
        Ok(self.resolve_target(owner_user_id, conversation_id).await?.is_some())
    }

    /// Send a finished reply, including its `[AIONUI_CHANNEL_SEND]` media.
    ///
    /// Returns `false` when the conversation has no reachable chat. Platform
    /// send failures are logged by the relay, as for interactive replies.
    pub async fn deliver(&self, owner_user_id: &str, conversation_id: &str, text: &str) -> Result<bool, ChannelError> {
        let Some(target) = self.resolve_target(owner_user_id, conversation_id).await? else {
            return Ok(false);
        };

        let relay = ChannelStreamRelay::new(
            RelayConfig {
                owner_user_id: owner_user_id.to_owned(),
                platform: target.platform,
                plugin_id: target.platform.to_string(),
                chat_id: target.chat_id,
                throttle_ms: throttle_ms_for_platform(target.platform),
                workspace: target.workspace,
            },
            Arc::clone(&self.sender),
        );
        relay.deliver_reply(text).await;
        info!(
            conversation_id,
            platform = %target.platform,
            text_len = text.len(),
            "proactive channel reply dispatched"
        );
        Ok(true)
    }

    /// Send an interactive `Ask` prompt outside any live channel stream relay
    /// (for example, when a CLI-initiated background continuation pauses to
    /// ask the user a question).
    pub async fn deliver_ask(
        &self,
        owner_user_id: &str,
        conversation_id: &str,
        payload: &serde_json::Value,
    ) -> Result<bool, ChannelError> {
        let Some(prompt) = format_ask_prompt(payload) else {
            return Ok(false);
        };
        let Some(target) = self.resolve_target(owner_user_id, conversation_id).await? else {
            return Ok(false);
        };

        let msg = ChannelMessageService::build_streaming_message(&prompt);
        if let Err(e) = self
            .sender
            .send_message(owner_user_id, &target.platform.to_string(), &target.chat_id, msg)
            .await
        {
            warn!(error = %e, conversation_id, "failed to send proactive ask prompt");
        }
        info!(
            conversation_id,
            platform = %target.platform,
            "proactive channel ask prompt dispatched"
        );
        Ok(true)
    }

    async fn resolve_target(
        &self,
        owner_user_id: &str,
        conversation_id: &str,
    ) -> Result<Option<ChannelTarget>, ChannelError> {
        let Some(conversation) = self.conversation_repo.get(owner_user_id, conversation_id).await? else {
            return Ok(None);
        };
        let Some(chat_id) = conversation
            .channel_chat_id
            .as_deref()
            .map(str::trim)
            .filter(|chat_id| !chat_id.is_empty())
        else {
            return Ok(None);
        };

        let extra = serde_json::from_str::<serde_json::Value>(&conversation.extra).ok();
        let channel_user_id = extra
            .as_ref()
            .and_then(|value| value.get("channel_user_id"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty());

        // Slack and Discord conversations are stored with the generic `aionui`
        // source, so their platform is only known from the chat's user.
        let source_platform = conversation.source.as_deref().and_then(PluginType::from_str_opt);
        let Some(platform) = self
            .authorized_platform(owner_user_id, chat_id, source_platform, channel_user_id)
            .await?
        else {
            warn!(
                conversation_id,
                source = conversation.source.as_deref().unwrap_or_default(),
                "no authorized channel user for this chat; skipping proactive delivery"
            );
            return Ok(None);
        };

        let workspace = extra.as_ref().and_then(|extra| {
            extra
                .get("workspace")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|path| !path.is_empty())
                .map(str::to_owned)
        });
        debug!(conversation_id, platform = %platform, "resolved proactive channel target");

        Ok(Some(ChannelTarget {
            platform,
            chat_id: chat_id.to_owned(),
            workspace,
        }))
    }

    /// Find the platform of a still-authorized user reachable at `chat_id`.
    ///
    /// The conversation outlives a revoked pairing, so its stored chat id alone
    /// must not be trusted. Direct chats whose id is the platform user id are
    /// matched on the user row, and newer conversations also record
    /// `channel_user_id` in `extra` so platforms where `platform_user_id` and
    /// `chat_id` differ (e.g. Lark `ou_...` vs `oc_...`) remain resolvable
    /// after a settings sync wipes `assistant_sessions`.
    async fn authorized_platform(
        &self,
        owner_user_id: &str,
        chat_id: &str,
        source_platform: Option<PluginType>,
        channel_user_id: Option<&str>,
    ) -> Result<Option<PluginType>, ChannelError> {
        let users = self.channel_repo.get_all_users(owner_user_id).await?;
        let sessions = self.channel_repo.get_all_sessions(owner_user_id).await?;

        if let Some(platform) = users.iter().find_map(|user| {
            let platform = PluginType::from_str_opt(&user.platform_type)?;
            let platform_matches = match source_platform {
                Some(expected) => platform == expected,
                None => matches!(platform, PluginType::Slack | PluginType::Discord),
            };
            let reachable = user.platform_user_id == chat_id
                || channel_user_id.is_some_and(|id| id == user.id)
                || sessions
                    .iter()
                    .any(|session| session.user_id == user.id && session.chat_id.as_deref() == Some(chat_id));
            (platform_matches && reachable).then_some(platform)
        }) {
            return Ok(Some(platform));
        }

        // Legacy Lark/DingTalk conversations created before `channel_user_id`
        // was persisted in `extra` have distinct `platform_user_id` and
        // `chat_id`. If a settings sync or session reset wiped
        // `assistant_sessions`, still allow delivery while the owner has at
        // least one authorized user on that platform.
        if channel_user_id.is_none()
            && let Some(expected @ (PluginType::Lark | PluginType::Dingtalk)) = source_platform
            && users
                .iter()
                .any(|user| PluginType::from_str_opt(&user.platform_type) == Some(expected))
        {
            return Ok(Some(expected));
        }

        Ok(None)
    }
}
