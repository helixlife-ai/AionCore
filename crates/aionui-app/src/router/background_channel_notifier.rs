//! Connects CLI-initiated (orphan) turns to the channel stack without coupling
//! `aionui-conversation` to `aionui-channel`.
//!
//! When a background task (such as a `local_bash` precheck or background
//! subagent) finishes after the originating turn already emitted `Finish`,
//! Claude CLI opens an unprompted follow-up turn. `BackgroundStreamWatcher`
//! delivers that turn to Studio/DB and invokes [`OrphanTurnNotifier`], which
//! pushes the reply back to the bound IM chat (Lark, WeChat, Telegram, etc.)
//! unless an interactive `ChannelStreamRelay` is already live for that
//! conversation.

use std::sync::Arc;

use aionui_channel::orchestrator::ActiveChannelRelays;
use aionui_channel::proactive::ProactiveChannelDelivery;
use aionui_conversation::OrphanTurnNotifier;
use tracing::{debug, warn};

type RelayActiveCheck = Arc<dyn Fn(&str) -> bool + Send + Sync>;

pub(crate) struct BackgroundChannelNotifier {
    delivery: ProactiveChannelDelivery,
    is_relay_active: RelayActiveCheck,
}

impl BackgroundChannelNotifier {
    pub(crate) fn new(delivery: ProactiveChannelDelivery, active_relays: ActiveChannelRelays) -> Self {
        Self {
            delivery,
            is_relay_active: Arc::new(move |conversation_id| active_relays.is_active(conversation_id)),
        }
    }

    #[cfg(test)]
    fn with_active_check(delivery: ProactiveChannelDelivery, is_relay_active: RelayActiveCheck) -> Self {
        Self {
            delivery,
            is_relay_active,
        }
    }
}

#[async_trait::async_trait]
impl OrphanTurnNotifier for BackgroundChannelNotifier {
    async fn notify_reply(&self, user_id: &str, conversation_id: &str, text: &str) {
        if (self.is_relay_active)(conversation_id) {
            debug!(
                conversation_id,
                "skipping proactive orphan-turn push: active interactive channel stream relay owns this conversation"
            );
            return;
        }
        if let Err(error) = self.delivery.deliver(user_id, conversation_id, text).await {
            warn!(
                conversation_id,
                error = %error,
                "failed to deliver CLI-initiated background reply to channel"
            );
        }
    }

    async fn notify_ask(&self, user_id: &str, conversation_id: &str, payload: &serde_json::Value) {
        if (self.is_relay_active)(conversation_id) {
            debug!(
                conversation_id,
                "skipping proactive orphan-turn ask push: active interactive channel stream relay owns this conversation"
            );
            return;
        }
        if let Err(error) = self.delivery.deliver_ask(user_id, conversation_id, payload).await {
            warn!(
                conversation_id,
                error = %error,
                "failed to deliver CLI-initiated ask prompt to channel"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    use aionui_api_types::CreateConversationRequest;
    use aionui_channel::error::ChannelError;
    use aionui_channel::stream_relay::ChannelSender;
    use aionui_channel::types::{OutgoingMessageType, UnifiedOutgoingMessage};
    use aionui_db::models::AssistantUserRow;
    use aionui_db::{IChannelRepository, SqliteChannelRepository};

    use super::*;
    use crate::{AppConfig, AppServices};

    const OWNER: &str = "system_default_user";

    #[derive(Default)]
    struct RecordingSender {
        sends: Mutex<Vec<(String, String, String, UnifiedOutgoingMessage)>>,
    }

    #[async_trait::async_trait]
    impl ChannelSender for RecordingSender {
        async fn send_message(
            &self,
            owner_user_id: &str,
            plugin_id: &str,
            chat_id: &str,
            message: UnifiedOutgoingMessage,
        ) -> Result<String, ChannelError> {
            self.sends
                .lock()
                .unwrap()
                .push((owner_user_id.into(), plugin_id.into(), chat_id.into(), message));
            Ok("msg-1".into())
        }

        async fn edit_message(
            &self,
            _owner_user_id: &str,
            _plugin_id: &str,
            _chat_id: &str,
            _message_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            panic!("proactive orphan-turn delivery has nothing to edit");
        }
    }

    struct Harness {
        tmp: tempfile::TempDir,
        services: AppServices,
        sender: Arc<RecordingSender>,
        channel_repo: Arc<SqliteChannelRepository>,
        relay_active: Arc<AtomicBool>,
        notifier: BackgroundChannelNotifier,
    }

    impl Harness {
        async fn new() -> Self {
            let tmp = tempfile::TempDir::new().unwrap();
            std::fs::create_dir_all(tmp.path().join("workspace")).unwrap();
            let config = AppConfig {
                data_dir: tmp.path().join("data"),
                work_dir: tmp.path().join("work"),
                ..Default::default()
            };
            let db = aionui_db::init_database_memory().await.unwrap();
            let services = AppServices::from_config(db, &config).await.unwrap();
            let channel_repo = Arc::new(SqliteChannelRepository::new(services.database.pool().clone()));
            let sender = Arc::new(RecordingSender::default());
            let relay_active = Arc::new(AtomicBool::new(false));
            let active_flag = Arc::clone(&relay_active);
            let notifier = BackgroundChannelNotifier::with_active_check(
                ProactiveChannelDelivery::new(
                    services.conversation_service.conversation_repo().clone(),
                    channel_repo.clone(),
                    sender.clone(),
                ),
                Arc::new(move |_| active_flag.load(Ordering::SeqCst)),
            );
            Self {
                tmp,
                services,
                sender,
                channel_repo,
                relay_active,
                notifier,
            }
        }

        async fn authorize(&self, platform: &str, platform_user_id: &str) {
            self.channel_repo
                .create_user(
                    OWNER,
                    &AssistantUserRow {
                        id: "channel-user".into(),
                        owner_user_id: OWNER.into(),
                        platform_user_id: platform_user_id.into(),
                        platform_type: platform.into(),
                        display_name: None,
                        authorized_at: 1,
                        last_active: None,
                        session_id: None,
                    },
                )
                .await
                .unwrap();
        }

        async fn create_conversation(
            &self,
            source: Option<&str>,
            chat_id: Option<&str>,
            channel_user_id: Option<&str>,
        ) -> String {
            let mut extra = serde_json::json!({
                "workspace": self.tmp.path().join("workspace"),
                "custom_workspace": true,
            });
            if let Some(uid) = channel_user_id {
                extra["channel_user_id"] = serde_json::Value::String(uid.into());
            }
            let req: CreateConversationRequest = serde_json::from_value(serde_json::json!({
                "type": "acp",
                "source": source,
                "channel_chat_id": chat_id,
                "extra": extra,
            }))
            .unwrap();
            self.services.conversation_service.create(OWNER, req).await.unwrap().id
        }

        fn take_sends(&self) -> Vec<(String, String, String, UnifiedOutgoingMessage)> {
            std::mem::take(&mut *self.sender.sends.lock().unwrap())
        }
    }

    #[tokio::test]
    async fn lark_orphan_turn_pushes_reply_and_channel_send_file() {
        let harness = Harness::new().await;
        std::fs::write(harness.tmp.path().join("workspace/result.md"), "# TwoSampleMR").unwrap();
        harness.authorize("lark", "ou_lark_user").await;
        let conv_id = harness
            .create_conversation(Some("lark"), Some("oc_913b9"), Some("channel-user"))
            .await;

        harness
            .notifier
            .notify_reply(
                OWNER,
                &conv_id,
                "双向孟德尔任务已创建成功。\n\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"./result.md\"}\n[/AIONUI_CHANNEL_SEND]",
            )
            .await;

        let sends = harness.take_sends();
        assert_eq!(sends.len(), 2, "expected text + file sends: {sends:?}");
        assert_eq!((&*sends[0].0, &*sends[0].1, &*sends[0].2), (OWNER, "lark", "oc_913b9"));
        let text = sends[0].3.text.as_deref().unwrap_or_default();
        assert!(text.contains("双向孟德尔任务已创建成功"));
        assert!(!text.contains("AIONUI_CHANNEL_SEND"));
        assert_eq!(sends[1].3.message_type, OutgoingMessageType::File);
        assert_eq!(sends[1].3.file_name.as_deref(), Some("result.md"));
    }

    #[tokio::test]
    async fn active_interactive_relay_suppresses_proactive_orphan_push() {
        let harness = Harness::new().await;
        harness.authorize("lark", "ou_lark_user").await;
        let conv_id = harness
            .create_conversation(Some("lark"), Some("oc_913b9"), Some("channel-user"))
            .await;

        harness.relay_active.store(true, Ordering::SeqCst);
        harness
            .notifier
            .notify_reply(OWNER, &conv_id, "should not duplicate")
            .await;
        harness
            .notifier
            .notify_ask(
                OWNER,
                &conv_id,
                &serde_json::json!({
                    "questions": [{
                        "question": "继续吗？",
                        "options": [{"label": "是"}]
                    }]
                }),
            )
            .await;

        assert!(harness.take_sends().is_empty());
    }

    #[tokio::test]
    async fn desktop_conversation_and_revoked_user_receive_nothing() {
        let harness = Harness::new().await;
        harness.authorize("lark", "ou_other_user").await;

        let desktop_conv = harness.create_conversation(None, None, None).await;
        harness
            .notifier
            .notify_reply(OWNER, &desktop_conv, "desktop only")
            .await;

        let revoked_conv = harness
            .create_conversation(Some("lark"), Some("oc_revoked"), Some("revoked-user"))
            .await;
        harness.notifier.notify_reply(OWNER, &revoked_conv, "revoked").await;

        assert!(harness.take_sends().is_empty());
    }

    #[tokio::test]
    async fn lark_orphan_turn_ask_prompt_is_delivered() {
        let harness = Harness::new().await;
        harness.authorize("lark", "ou_lark_user").await;
        let conv_id = harness
            .create_conversation(Some("lark"), Some("oc_913b9"), Some("channel-user"))
            .await;

        harness
            .notifier
            .notify_ask(
                OWNER,
                &conv_id,
                &serde_json::json!({
                    "questions": [{
                        "question": "是否设置自动轮询？",
                        "options": [{"label": "是"}, {"label": "否"}]
                    }]
                }),
            )
            .await;

        let sends = harness.take_sends();
        assert_eq!(sends.len(), 1);
        assert_eq!((&*sends[0].1, &*sends[0].2), ("lark", "oc_913b9"));
        let text = sends[0].3.text.as_deref().unwrap_or_default();
        assert!(text.contains("是否设置自动轮询？"));
        assert!(text.contains("是 / 否"));
    }
}
