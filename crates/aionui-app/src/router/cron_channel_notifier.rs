//! Connects cron results to the channel stack without coupling the two domains.

use aionui_channel::proactive::ProactiveChannelDelivery;
use aionui_cron::CronResultNotifier;
use tracing::warn;

pub(crate) struct CronChannelNotifier {
    delivery: ProactiveChannelDelivery,
}

impl CronChannelNotifier {
    pub(crate) fn new(delivery: ProactiveChannelDelivery) -> Self {
        Self { delivery }
    }
}

#[async_trait::async_trait]
impl CronResultNotifier for CronChannelNotifier {
    async fn has_target(&self, user_id: &str, conversation_id: &str) -> bool {
        self.delivery
            .has_target(user_id, conversation_id)
            .await
            .unwrap_or_else(|error| {
                warn!(conversation_id, error = %error, "failed to resolve channel target for cron result");
                false
            })
    }

    async fn notify(&self, user_id: &str, conversation_id: &str, text: &str) {
        match self.delivery.deliver(user_id, conversation_id, text).await {
            Ok(true) => {}
            Ok(false) => warn!(
                conversation_id,
                "channel target disappeared before the cron result was sent"
            ),
            Err(error) => warn!(conversation_id, error = %error, "failed to deliver cron result to channel"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use aionui_ai_agent::protocol::events::{ErrorEventData, FinishEventData, TextEventData};
    use aionui_ai_agent::types::{BuildTaskOptions, SendMessageData};
    use aionui_ai_agent::{
        AgentError, AgentInstance, AgentSendError, AgentStreamEvent, IAgentTask, IMockAgent, IWorkerTaskManager,
        WorkerTaskManagerImpl,
    };
    use aionui_api_types::CreateConversationRequest;
    use aionui_channel::error::ChannelError;
    use aionui_channel::stream_relay::ChannelSender;
    use aionui_channel::types::{OutgoingMessageType, UnifiedOutgoingMessage};
    use aionui_common::{AgentKillReason, AgentType, ConversationStatus, TimestampMs};
    use aionui_cron::executor::{ExecutionResult, JobExecutor};
    use aionui_cron::result_notifier::NO_PUSH_MARKER;
    use aionui_cron::types::{CreatedBy, CronJob, CronSchedule, ExecutionMode, JobStatus};
    use aionui_db::models::{AssistantSessionRow, AssistantUserRow};
    use aionui_db::{IChannelRepository, SqliteChannelRepository};
    use tokio::sync::broadcast;

    use super::*;
    use crate::{AppConfig, AppServices};

    const OWNER: &str = "system_default_user";
    const CHAT_ID: &str = "wx-user-1@im.wechat";

    #[derive(Clone)]
    enum Reply {
        Texts(Vec<String>),
        Error(String),
    }

    struct ScriptedAgent {
        conversation_id: String,
        workspace: String,
        reply: Reply,
        prompts: Arc<Mutex<Vec<String>>>,
        events: broadcast::Sender<AgentStreamEvent>,
    }

    #[async_trait::async_trait]
    impl IAgentTask for ScriptedAgent {
        fn agent_type(&self) -> AgentType {
            AgentType::Acp
        }
        fn conversation_id(&self) -> &str {
            &self.conversation_id
        }
        fn workspace(&self) -> &str {
            &self.workspace
        }
        fn status(&self) -> Option<ConversationStatus> {
            Some(ConversationStatus::Finished)
        }
        fn last_activity_at(&self) -> TimestampMs {
            0
        }
        fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
            self.events.subscribe()
        }
        async fn send_message(&self, data: SendMessageData) -> Result<(), AgentSendError> {
            self.prompts.lock().unwrap().push(data.content);
            match &self.reply {
                Reply::Texts(texts) => {
                    for text in texts {
                        let _ = self
                            .events
                            .send(AgentStreamEvent::Text(TextEventData { content: text.clone() }));
                        let _ = self.events.send(AgentStreamEvent::SegmentBreak);
                    }
                    let _ = self.events.send(AgentStreamEvent::Finish(FinishEventData::default()));
                }
                Reply::Error(message) => {
                    let _ = self
                        .events
                        .send(AgentStreamEvent::Error(ErrorEventData::legacy(message.clone(), None)));
                }
            }
            Ok(())
        }
        async fn cancel(&self) -> Result<(), AgentError> {
            Ok(())
        }
        fn kill(&self, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
            Ok(())
        }
    }

    impl IMockAgent for ScriptedAgent {}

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
            Ok(String::new())
        }
        async fn edit_message(
            &self,
            _owner_user_id: &str,
            _plugin_id: &str,
            _chat_id: &str,
            _message_id: &str,
            _message: UnifiedOutgoingMessage,
        ) -> Result<(), ChannelError> {
            panic!("a proactive reply has nothing to edit");
        }
    }

    struct Harness {
        tmp: tempfile::TempDir,
        services: AppServices,
        executor: JobExecutor,
        sender: Arc<RecordingSender>,
        channel_repo: Arc<SqliteChannelRepository>,
        prompts: Arc<Mutex<Vec<String>>>,
    }

    impl Harness {
        async fn new(reply: Reply) -> Self {
            let tmp = tempfile::TempDir::new().unwrap();
            std::fs::create_dir_all(tmp.path().join("workspace")).unwrap();
            let config = AppConfig {
                data_dir: tmp.path().join("data"),
                work_dir: tmp.path().join("work"),
                ..Default::default()
            };
            let prompts = Arc::new(Mutex::new(Vec::new()));
            let captured = prompts.clone();
            let task_manager: Arc<dyn IWorkerTaskManager> =
                Arc::new(WorkerTaskManagerImpl::new(Arc::new(move |opts: BuildTaskOptions| {
                    let reply = reply.clone();
                    let prompts = captured.clone();
                    Box::pin(async move {
                        Ok(AgentInstance::Mock(Arc::new(ScriptedAgent {
                            conversation_id: opts.conversation_id().to_owned(),
                            workspace: opts.context.workspace.path,
                            reply,
                            prompts,
                            events: broadcast::channel(64).0,
                        })))
                    })
                        as futures_util::future::BoxFuture<'static, Result<AgentInstance, AgentError>>
                })));
            let db = aionui_db::init_database_memory().await.unwrap();
            let services = AppServices::from_config(db, &config)
                .await
                .unwrap()
                .with_worker_task_manager(task_manager);

            let channel_repo = Arc::new(SqliteChannelRepository::new(services.database.pool().clone()));
            let sender = Arc::new(RecordingSender::default());
            let conversation_repo = services.conversation_service.conversation_repo().clone();
            let executor = JobExecutor::new(
                services.worker_task_manager.clone(),
                conversation_repo.clone(),
                Arc::new(services.conversation_service.clone()),
                services.work_dir.clone(),
                services.data_dir.clone(),
                services.event_bus.clone(),
                services.agent_registry.clone(),
            );
            executor.set_result_notifier(Arc::new(CronChannelNotifier::new(ProactiveChannelDelivery::new(
                conversation_repo,
                channel_repo.clone(),
                sender.clone(),
            ))));

            Self {
                tmp,
                services,
                executor,
                sender,
                channel_repo,
                prompts,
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

        async fn conversation(&self, source: Option<&str>, chat_id: Option<&str>) -> String {
            let request: CreateConversationRequest = serde_json::from_value(serde_json::json!({
                "type": "acp",
                "source": source,
                "channel_chat_id": chat_id,
                "extra": { "workspace": self.tmp.path().join("workspace"), "custom_workspace": true }
            }))
            .unwrap();
            self.services
                .conversation_service
                .create(OWNER, request)
                .await
                .unwrap()
                .id
        }

        async fn sends(&self, expected: usize) -> Vec<(String, String, String, UnifiedOutgoingMessage)> {
            for _ in 0..100 {
                if self.sender.sends.lock().unwrap().len() >= expected.max(1) {
                    break;
                }
                // A silent run has no completion signal: give a wrongly
                // spawned push a bounded chance to show up.
                if expected == 0 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let sends = std::mem::take(&mut *self.sender.sends.lock().unwrap());
            assert_eq!(sends.len(), expected, "unexpected sends: {sends:?}");
            sends
        }
    }

    fn job(conversation_id: &str) -> CronJob {
        CronJob {
            id: "cron_poll".into(),
            user_id: OWNER.into(),
            name: "期刊论著任务状态轮询".into(),
            enabled: true,
            schedule: CronSchedule::Cron {
                expr: "*/2 * * * *".into(),
                tz: None,
                description: None,
            },
            message: "check the workstation task".into(),
            execution_mode: ExecutionMode::Existing,
            agent_config: None,
            conversation_id: conversation_id.into(),
            conversation_title: None,
            agent_type: "acp".into(),
            created_by: CreatedBy::Agent,
            skill_content: None,
            description: None,
            created_at: 0,
            updated_at: 0,
            next_run_at: None,
            last_run_at: None,
            last_status: None,
            last_error: None,
            run_count: 0,
            retry_count: 0,
            max_retries: 3,
            queue_enabled: false,
        }
    }

    fn text(message: &UnifiedOutgoingMessage) -> &str {
        message.text.as_deref().unwrap_or_default()
    }

    #[tokio::test]
    async fn finished_run_pushes_text_and_file_to_wechat() {
        let harness = Harness::new(Reply::Texts(vec![
            "结果已保存".into(),
            "期刊论著任务已完成！\n\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"./result.md\"}\n[/AIONUI_CHANNEL_SEND]".into(),
        ]))
        .await;
        std::fs::write(harness.tmp.path().join("workspace/result.md"), "# result").unwrap();
        harness.authorize("weixin", CHAT_ID).await;
        let conversation_id = harness.conversation(Some("weixin"), Some(CHAT_ID)).await;

        let result = harness.executor.execute(&job(&conversation_id)).await;

        assert!(matches!(result, ExecutionResult::Success { .. }), "{result:?}");
        let sends = harness.sends(2).await;
        assert_eq!((&*sends[0].0, &*sends[0].1, &*sends[0].2), (OWNER, "weixin", CHAT_ID));
        assert!(text(&sends[0].3).contains("结果已保存"));
        assert!(text(&sends[0].3).contains("期刊论著任务已完成"));
        assert!(!text(&sends[0].3).contains("AIONUI_CHANNEL_SEND"));
        assert_eq!(sends[1].3.message_type, OutgoingMessageType::File);
        assert_eq!(sends[1].3.file_name.as_deref(), Some("result.md"));
        assert!(harness.prompts.lock().unwrap()[0].contains(NO_PUSH_MARKER));
    }

    #[tokio::test]
    async fn repeated_runs_push_only_their_own_reply() {
        let harness = Harness::new(Reply::Texts(vec!["喝水提醒".into()])).await;
        harness.authorize("weixin", CHAT_ID).await;
        let conversation_id = harness.conversation(Some("weixin"), Some(CHAT_ID)).await;

        for _ in 0..2 {
            harness.executor.execute(&job(&conversation_id)).await;
            assert_eq!(text(&harness.sends(1).await[0].3), "喝水提醒");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn still_running_check_is_not_pushed() {
        let harness = Harness::new(Reply::Texts(vec![format!("仍在运行，进度 0%\n\n{NO_PUSH_MARKER}")])).await;
        harness.authorize("weixin", CHAT_ID).await;
        let conversation_id = harness.conversation(Some("weixin"), Some(CHAT_ID)).await;

        let result = harness.executor.execute(&job(&conversation_id)).await;

        assert!(matches!(result, ExecutionResult::Success { .. }), "{result:?}");
        harness.sends(0).await;
    }

    #[tokio::test]
    async fn only_the_first_failure_in_a_row_is_pushed() {
        let harness = Harness::new(Reply::Error("quota exceeded".into())).await;
        harness.authorize("weixin", CHAT_ID).await;
        let conversation_id = harness.conversation(Some("weixin"), Some(CHAT_ID)).await;
        let mut job = job(&conversation_id);

        let result = harness.executor.execute(&job).await;
        assert!(matches!(result, ExecutionResult::Error { .. }), "{result:?}");
        let sends = harness.sends(1).await;
        assert!(text(&sends[0].3).contains("期刊论著任务状态轮询"));
        assert!(text(&sends[0].3).contains("quota exceeded"));

        job.last_status = Some(JobStatus::Error);
        harness.executor.execute(&job).await;
        harness.sends(0).await;
    }

    #[tokio::test]
    async fn desktop_conversation_keeps_its_prompt_and_pushes_nothing() {
        let harness = Harness::new(Reply::Texts(vec!["done".into()])).await;
        harness.authorize("weixin", CHAT_ID).await;
        let conversation_id = harness.conversation(None, None).await;

        harness.executor.execute(&job(&conversation_id)).await;

        harness.sends(0).await;
        assert!(!harness.prompts.lock().unwrap()[0].contains(NO_PUSH_MARKER));
    }

    #[tokio::test]
    async fn revoked_user_receives_nothing() {
        let harness = Harness::new(Reply::Texts(vec!["done".into()])).await;
        harness.authorize("weixin", "someone-else@im.wechat").await;
        let conversation_id = harness.conversation(Some("weixin"), Some(CHAT_ID)).await;

        harness.executor.execute(&job(&conversation_id)).await;

        harness.sends(0).await;
    }

    #[tokio::test]
    async fn slack_chat_is_resolved_through_its_session() {
        let harness = Harness::new(Reply::Texts(vec!["done".into()])).await;
        harness.authorize("slack", "U1").await;
        let conversation_id = harness.conversation(Some("aionui"), Some("C-room")).await;
        harness
            .channel_repo
            .get_or_create_session(
                OWNER,
                "channel-user",
                "C-room",
                &AssistantSessionRow {
                    id: "session-1".into(),
                    user_id: "channel-user".into(),
                    agent_type: "acp".into(),
                    conversation_id: None,
                    workspace: None,
                    chat_id: Some("C-room".into()),
                    created_at: 1,
                    last_activity: 1,
                },
            )
            .await
            .unwrap();

        harness.executor.execute(&job(&conversation_id)).await;

        let sends = harness.sends(1).await;
        assert_eq!((&*sends[0].1, &*sends[0].2), ("slack", "C-room"));
    }

    #[tokio::test]
    async fn finished_run_pushes_text_and_file_to_lark_after_sessions_cleared() {
        let harness = Harness::new(Reply::Texts(vec![
            "飞书定时结果已保存".into(),
            "任务已完成！\n\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"./lark-result.md\"}\n[/AIONUI_CHANNEL_SEND]".into(),
        ]))
        .await;
        std::fs::write(harness.tmp.path().join("workspace/lark-result.md"), "# lark result").unwrap();
        // Lark `platform_user_id` (`ou_...`) differs from `chat_id` (`oc_...`).
        harness.authorize("lark", "ou_lark_user_1").await;

        let request: CreateConversationRequest = serde_json::from_value(serde_json::json!({
            "type": "acp",
            "source": "lark",
            "channel_chat_id": "oc_lark_chat_1",
            "extra": {
                "workspace": harness.tmp.path().join("workspace"),
                "custom_workspace": true,
                "channel_user_id": "channel-user"
            }
        }))
        .unwrap();
        let conversation_id = harness
            .services
            .conversation_service
            .create(OWNER, request)
            .await
            .unwrap()
            .id;

        // No row in `assistant_sessions` (simulating `clear_all_sessions` after
        // settings sync or `/new`). Delivery must still reach Lark.
        let result = harness.executor.execute(&job(&conversation_id)).await;
        assert!(matches!(result, ExecutionResult::Success { .. }), "{result:?}");

        let sends = harness.sends(2).await;
        assert_eq!(
            (&*sends[0].0, &*sends[0].1, &*sends[0].2),
            (OWNER, "lark", "oc_lark_chat_1")
        );
        assert!(text(&sends[0].3).contains("飞书定时结果已保存"));
        assert!(text(&sends[0].3).contains("任务已完成"));
        assert_eq!(sends[1].3.message_type, OutgoingMessageType::File);
        assert_eq!(sends[1].3.file_name.as_deref(), Some("lark-result.md"));
    }

    #[tokio::test]
    async fn revoked_lark_user_with_channel_user_id_receives_nothing() {
        let harness = Harness::new(Reply::Texts(vec!["done".into()])).await;
        // Another Lark user is still authorized, while the conversation's owner
        // (`revoked-lark-user`) was revoked.
        harness.authorize("lark", "ou_other_user").await;

        let request: CreateConversationRequest = serde_json::from_value(serde_json::json!({
            "type": "acp",
            "source": "lark",
            "channel_chat_id": "oc_lark_chat_revoked",
            "extra": {
                "workspace": harness.tmp.path().join("workspace"),
                "custom_workspace": true,
                "channel_user_id": "revoked-lark-user"
            }
        }))
        .unwrap();
        let conversation_id = harness
            .services
            .conversation_service
            .create(OWNER, request)
            .await
            .unwrap()
            .id;

        harness.executor.execute(&job(&conversation_id)).await;
        harness.sends(0).await;
    }

    #[tokio::test]
    async fn legacy_lark_conversation_without_session_pushes_until_all_lark_users_revoked() {
        let harness = Harness::new(Reply::Texts(vec!["legacy lark ping".into()])).await;
        harness.authorize("lark", "ou_legacy_user").await;
        let conversation_id = harness.conversation(Some("lark"), Some("oc_legacy_chat")).await;

        harness.executor.execute(&job(&conversation_id)).await;
        let sends = harness.sends(1).await;
        assert_eq!((&*sends[0].1, &*sends[0].2), ("lark", "oc_legacy_chat"));
        assert_eq!(text(&sends[0].3), "legacy lark ping");

        // Once the authorized Lark user is revoked, legacy fallback stops pushing.
        harness.channel_repo.delete_user(OWNER, "channel-user").await.unwrap();
        harness.executor.execute(&job(&conversation_id)).await;
        harness.sends(0).await;
    }
}
