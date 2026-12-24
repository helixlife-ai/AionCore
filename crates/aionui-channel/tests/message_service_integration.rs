use std::sync::{Arc, Mutex};

use aionui_ai_agent::agent_task::{AgentInstance, IAgentTask};
use aionui_ai_agent::protocol::events::FinishEventData;
use aionui_ai_agent::types::{BuildTaskOptions, SendMessageData};
use aionui_ai_agent::{AgentError, AgentSendError, AgentStreamEvent, IMockAgent, IWorkerTaskManager};
use aionui_api_types::WebSocketMessage;
use aionui_channel::channel_settings::ChannelSettingsService;
use aionui_channel::error::ChannelError;
use aionui_channel::message_service::ChannelMessageService;
use aionui_channel::types::PluginType;
use aionui_common::{AgentKillReason, AgentType, ConversationStatus, TimestampMs};
use aionui_conversation::ConversationService;
use aionui_conversation::skill_resolver::{ResolvedAgentSkill, SkillResolver};
use aionui_db::models::AssistantSessionRow;
use aionui_db::models::UpsertAssistantDefinitionParams;
use aionui_db::{
    IAcpSessionRepository, IAssistantDefinitionRepository, IClientPreferenceRepository, IConversationRepository,
    SqliteAcpSessionRepository, SqliteAgentMetadataRepository, SqliteAssistantDefinitionRepository,
    SqliteAssistantOverlayRepository, SqliteAssistantPreferenceRepository, SqliteClientPreferenceRepository,
    SqliteConversationRepository, init_database_memory,
};
use aionui_realtime::EventBroadcaster;
use async_trait::async_trait;
use tokio::sync::broadcast;

const TEST_OWNER_USER_ID: &str = "system_default_user";

struct TestBroadcaster {
    events: Mutex<Vec<WebSocketMessage<serde_json::Value>>>,
}

impl TestBroadcaster {
    fn new() -> Self {
        Self {
            events: Mutex::new(Vec::new()),
        }
    }
}

impl EventBroadcaster for TestBroadcaster {
    fn broadcast(&self, event: WebSocketMessage<serde_json::Value>) {
        self.events.lock().unwrap().push(event);
    }
}

struct NoopSkillResolver;

#[async_trait]
impl SkillResolver for NoopSkillResolver {
    async fn auto_inject_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn resolve_skills(&self, _names: &[String]) -> Vec<ResolvedAgentSkill> {
        Vec::new()
    }
}

struct ScriptedAgent {
    conversation_id: String,
    event_tx: broadcast::Sender<AgentStreamEvent>,
}

impl ScriptedAgent {
    fn new(conversation_id: &str) -> Self {
        let (event_tx, _) = broadcast::channel(16);
        Self {
            conversation_id: conversation_id.to_owned(),
            event_tx,
        }
    }
}

#[async_trait]
impl IAgentTask for ScriptedAgent {
    fn agent_type(&self) -> AgentType {
        AgentType::Aionrs
    }

    fn conversation_id(&self) -> &str {
        &self.conversation_id
    }

    fn workspace(&self) -> &str {
        "/tmp/aionui-channel-test"
    }

    fn status(&self) -> Option<ConversationStatus> {
        Some(ConversationStatus::Finished)
    }

    fn last_activity_at(&self) -> TimestampMs {
        0
    }

    fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
        self.event_tx.subscribe()
    }

    async fn send_message(&self, _data: SendMessageData) -> Result<(), AgentSendError> {
        let _ = self.event_tx.send(AgentStreamEvent::Finish(FinishEventData::default()));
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

struct RecordingTaskManager {
    agents: Mutex<std::collections::HashMap<String, AgentInstance>>,
}

impl RecordingTaskManager {
    fn new() -> Self {
        Self {
            agents: Mutex::new(std::collections::HashMap::new()),
        }
    }
}

#[async_trait]
impl IWorkerTaskManager for RecordingTaskManager {
    fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
        self.agents.lock().unwrap().get(conversation_id).cloned()
    }

    async fn get_or_build_task(
        &self,
        conversation_id: &str,
        _options: BuildTaskOptions,
    ) -> Result<AgentInstance, AgentError> {
        let mut agents = self.agents.lock().unwrap();
        if let Some(agent) = agents.get(conversation_id) {
            return Ok(agent.clone());
        }

        let agent = AgentInstance::Mock(Arc::new(ScriptedAgent::new(conversation_id)));
        agents.insert(conversation_id.to_owned(), agent.clone());
        Ok(agent)
    }

    fn kill(&self, conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        self.agents.lock().unwrap().remove(conversation_id);
        Ok(())
    }

    fn kill_and_wait(
        &self,
        conversation_id: &str,
        reason: Option<AgentKillReason>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        let _ = self.kill(conversation_id, reason);
        Box::pin(std::future::ready(()))
    }

    async fn clear(&self) {
        self.agents.lock().unwrap().clear();
    }

    fn active_count(&self) -> usize {
        self.agents.lock().unwrap().len()
    }

    fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
        Vec::new()
    }
}

fn bare_assistant_definition_params<'a>(
    definition_id: &'a str,
    assistant_id: &'a str,
    agent_id: &'a str,
) -> UpsertAssistantDefinitionParams<'a> {
    UpsertAssistantDefinitionParams {
        id: definition_id,
        assistant_id,
        source: "generated",
        owner_type: "system",
        source_ref: Some(assistant_id),
        name: assistant_id,
        name_i18n: "{}",
        description: Some("Channel bare assistant"),
        description_i18n: "{}",
        avatar_type: "emoji",
        avatar_value: Some("🤖"),
        agent_id,
        rule_resource_type: "user_file",
        rule_resource_ref: None,
        recommended_prompts: "[]",
        recommended_prompts_i18n: "{}",
        default_model_mode: "auto",
        default_model_value: None,
        default_permission_mode: "auto",
        default_permission_value: None,
        default_thought_level_mode: "auto",
        default_thought_level_value: None,
        default_skills_mode: "auto",
        default_skill_ids: "[]",
        custom_skill_names: "[]",
        default_disabled_builtin_skill_ids: "[]",
        default_mcps_mode: "auto",
        default_mcp_ids: "[]",
    }
}

#[tokio::test]
async fn send_to_agent_warms_cold_task_before_returning_stream_subscription() {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();

    let task_manager: Arc<dyn IWorkerTaskManager> = Arc::new(RecordingTaskManager::new());
    let conversation_svc = Arc::new(ConversationService::new(
        std::env::temp_dir(),
        Arc::new(TestBroadcaster::new()),
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager),
        Arc::new(SqliteConversationRepository::new(pool.clone())),
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        Arc::new(SqliteAcpSessionRepository::new(pool.clone())),
    ));

    let settings = Arc::new(ChannelSettingsService::new(Arc::new(
        SqliteClientPreferenceRepository::new(pool),
    )));
    let message_svc = ChannelMessageService::new(conversation_svc, Arc::clone(&task_manager), settings);

    let session = AssistantSessionRow {
        id: "session-1".to_owned(),
        user_id: "channel-user-1".to_owned(),
        agent_type: "aionrs".to_owned(),
        conversation_id: None,
        workspace: None,
        chat_id: Some("7088048016".to_owned()),
        created_at: 1,
        last_activity: 1,
    };

    for platform in [
        PluginType::Telegram,
        PluginType::Lark,
        PluginType::Dingtalk,
        PluginType::Weixin,
    ] {
        let result = message_svc
            .send_to_agent(TEST_OWNER_USER_ID, &session, "hello", vec![], platform)
            .await
            .unwrap();

        assert!(
            result.stream_rx.is_some(),
            "channel relay must have an agent stream receiver after cold start for {platform:?}"
        );
        assert!(task_manager.get_task(&result.conversation_id).is_some());
    }
}

#[tokio::test]
async fn send_to_agent_persists_assistant_snapshot_for_channel_bound_assistant() {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();

    let task_manager: Arc<dyn IWorkerTaskManager> = Arc::new(RecordingTaskManager::new());
    let conversation_repo = Arc::new(SqliteConversationRepository::new(pool.clone()));
    let conversation_repo_trait: Arc<dyn IConversationRepository> = conversation_repo.clone();
    let acp_session_repo = Arc::new(SqliteAcpSessionRepository::new(pool.clone()));
    let conversation_svc = Arc::new(ConversationService::new(
        std::env::temp_dir(),
        Arc::new(TestBroadcaster::new()),
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager),
        conversation_repo_trait,
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        acp_session_repo.clone(),
    ));

    let pref_repo = Arc::new(SqliteClientPreferenceRepository::new(pool.clone()));
    let definition_repo = Arc::new(SqliteAssistantDefinitionRepository::new(pool.clone()));
    let overlay_repo = Arc::new(SqliteAssistantOverlayRepository::new(pool.clone()));
    let assistant_preference_repo = Arc::new(SqliteAssistantPreferenceRepository::new(pool.clone()));
    conversation_svc.with_assistant_definition_repo(definition_repo.clone());
    conversation_svc.with_assistant_state_repo(overlay_repo.clone());
    conversation_svc.with_assistant_preference_repo(assistant_preference_repo);
    definition_repo
        .upsert(&bare_assistant_definition_params(
            "asstdef-channel-claude",
            "bare-claude",
            "claude",
        ))
        .await
        .unwrap();
    pref_repo
        .upsert_batch(
            TEST_OWNER_USER_ID,
            &[(
                "assistant.telegram.agent",
                r#"{"assistant_id":"bare-claude","name":"Claude"}"#,
            )],
        )
        .await
        .unwrap();

    let settings = Arc::new(ChannelSettingsService::new(pref_repo).with_assistant_repos(definition_repo, overlay_repo));
    let message_svc = ChannelMessageService::new(conversation_svc, Arc::clone(&task_manager), settings);

    let session = AssistantSessionRow {
        id: "session-assisted".to_owned(),
        user_id: "channel-user-1".to_owned(),
        agent_type: "aionrs".to_owned(),
        conversation_id: None,
        workspace: None,
        chat_id: Some("7088048016".to_owned()),
        created_at: 1,
        last_activity: 1,
    };

    let result = message_svc
        .send_to_agent(TEST_OWNER_USER_ID, &session, "hello", vec![], PluginType::Telegram)
        .await
        .unwrap();

    let snapshot = conversation_repo
        .get_assistant_snapshot(TEST_OWNER_USER_ID, &result.conversation_id)
        .await
        .unwrap();
    assert!(
        snapshot.is_some(),
        "channel-created conversation should persist an assistant snapshot when the platform is bound to an assistant"
    );
    let snapshot = snapshot.unwrap();
    let conversation = conversation_repo
        .get(TEST_OWNER_USER_ID, &result.conversation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(conversation.r#type, AgentType::Acp.serde_name());
    let session_row = acp_session_repo
        .get_for_user(TEST_OWNER_USER_ID, &result.conversation_id)
        .await
        .unwrap()
        .expect("acp_session row should exist for ACP assistant conversations");
    assert_eq!(session_row.agent_id, "2d23ff1c");
    assert_eq!(snapshot.assistant_id, "bare-claude");
    assert_eq!(snapshot.agent_id, "2d23ff1c");
    assert_eq!(conversation.name, "Claude");
}

#[tokio::test]
async fn send_to_agent_rejects_unresolvable_channel_assistant_binding() {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();

    let task_manager: Arc<dyn IWorkerTaskManager> = Arc::new(RecordingTaskManager::new());
    let conversation_repo = Arc::new(SqliteConversationRepository::new(pool.clone()));
    let conversation_repo_trait: Arc<dyn IConversationRepository> = conversation_repo.clone();
    let acp_session_repo = Arc::new(SqliteAcpSessionRepository::new(pool.clone()));
    let conversation_svc = Arc::new(ConversationService::new(
        std::env::temp_dir(),
        Arc::new(TestBroadcaster::new()),
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager),
        conversation_repo_trait,
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        acp_session_repo,
    ));

    let pref_repo = Arc::new(SqliteClientPreferenceRepository::new(pool.clone()));
    pref_repo
        .upsert_batch(
            TEST_OWNER_USER_ID,
            &[(
                "assistant.telegram.agent",
                r#"{"assistant_id":"missing-assistant","name":"Missing"}"#,
            )],
        )
        .await
        .unwrap();
    let definition_repo = Arc::new(SqliteAssistantDefinitionRepository::new(pool.clone()));
    let overlay_repo = Arc::new(SqliteAssistantOverlayRepository::new(pool.clone()));
    let settings = Arc::new(ChannelSettingsService::new(pref_repo).with_assistant_repos(definition_repo, overlay_repo));
    let message_svc = ChannelMessageService::new(conversation_svc, Arc::clone(&task_manager), settings);

    let session = AssistantSessionRow {
        id: "session-assisted-missing".to_owned(),
        user_id: "channel-user-missing".to_owned(),
        agent_type: "aionrs".to_owned(),
        conversation_id: None,
        workspace: None,
        chat_id: Some("7088048017".to_owned()),
        created_at: 1,
        last_activity: 1,
    };

    let err = message_svc
        .send_to_agent(TEST_OWNER_USER_ID, &session, "hello", vec![], PluginType::Telegram)
        .await
        .unwrap_err();
    assert!(matches!(err, ChannelError::MessageSendFailed(_)));
    assert!(
        err.to_string().contains("missing-assistant"),
        "error should surface the unresolved assistant identity"
    );
}

#[tokio::test]
async fn send_to_agent_without_saved_binding_defaults_to_bare_aionrs_assistant() {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();

    let task_manager: Arc<dyn IWorkerTaskManager> = Arc::new(RecordingTaskManager::new());
    let conversation_repo = Arc::new(SqliteConversationRepository::new(pool.clone()));
    let conversation_repo_trait: Arc<dyn IConversationRepository> = conversation_repo.clone();
    let acp_session_repo = Arc::new(SqliteAcpSessionRepository::new(pool.clone()));
    let conversation_svc = Arc::new(ConversationService::new(
        std::env::temp_dir(),
        Arc::new(TestBroadcaster::new()),
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager),
        conversation_repo_trait,
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        acp_session_repo,
    ));

    let pref_repo = Arc::new(SqliteClientPreferenceRepository::new(pool.clone()));
    let definition_repo = Arc::new(SqliteAssistantDefinitionRepository::new(pool.clone()));
    let overlay_repo = Arc::new(SqliteAssistantOverlayRepository::new(pool.clone()));
    let assistant_preference_repo = Arc::new(SqliteAssistantPreferenceRepository::new(pool.clone()));
    conversation_svc.with_assistant_definition_repo(definition_repo.clone());
    conversation_svc.with_assistant_state_repo(overlay_repo.clone());
    conversation_svc.with_assistant_preference_repo(assistant_preference_repo);
    definition_repo
        .upsert(&bare_assistant_definition_params(
            "asstdef-channel-aionrs",
            "bare-aionrs",
            "aionrs",
        ))
        .await
        .unwrap();

    let settings = Arc::new(ChannelSettingsService::new(pref_repo).with_assistant_repos(definition_repo, overlay_repo));
    let message_svc = ChannelMessageService::new(conversation_svc, Arc::clone(&task_manager), settings);

    let session = AssistantSessionRow {
        id: "session-assisted-default-aionrs".to_owned(),
        user_id: "channel-user-default".to_owned(),
        agent_type: "aionrs".to_owned(),
        conversation_id: None,
        workspace: None,
        chat_id: Some("7088048018".to_owned()),
        created_at: 1,
        last_activity: 1,
    };

    let result = message_svc
        .send_to_agent(TEST_OWNER_USER_ID, &session, "hello", vec![], PluginType::Telegram)
        .await
        .unwrap();

    let snapshot = conversation_repo
        .get_assistant_snapshot(TEST_OWNER_USER_ID, &result.conversation_id)
        .await
        .unwrap()
        .expect("channel-created conversation should default to a bare assistant snapshot");
    let conversation = conversation_repo
        .get(TEST_OWNER_USER_ID, &result.conversation_id)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(snapshot.assistant_id, "bare-aionrs");
    assert_eq!(snapshot.agent_id, "632f31d2");
    assert_eq!(conversation.r#type, AgentType::Aionrs.serde_name());
    assert_eq!(conversation.name, "tg-aionrs-70880480");
}

#[tokio::test]
async fn send_to_agent_without_assistant_name_falls_back_to_legacy_channel_name() {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();

    let task_manager: Arc<dyn IWorkerTaskManager> = Arc::new(RecordingTaskManager::new());
    let conversation_repo = Arc::new(SqliteConversationRepository::new(pool.clone()));
    let conversation_repo_trait: Arc<dyn IConversationRepository> = conversation_repo.clone();
    let acp_session_repo = Arc::new(SqliteAcpSessionRepository::new(pool.clone()));
    let conversation_svc = Arc::new(ConversationService::new(
        std::env::temp_dir(),
        Arc::new(TestBroadcaster::new()),
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager),
        conversation_repo_trait,
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        acp_session_repo,
    ));

    let pref_repo = Arc::new(SqliteClientPreferenceRepository::new(pool.clone()));
    let definition_repo = Arc::new(SqliteAssistantDefinitionRepository::new(pool.clone()));
    let overlay_repo = Arc::new(SqliteAssistantOverlayRepository::new(pool.clone()));
    let assistant_preference_repo = Arc::new(SqliteAssistantPreferenceRepository::new(pool.clone()));
    conversation_svc.with_assistant_definition_repo(definition_repo.clone());
    conversation_svc.with_assistant_state_repo(overlay_repo.clone());
    conversation_svc.with_assistant_preference_repo(assistant_preference_repo);
    definition_repo
        .upsert(&bare_assistant_definition_params(
            "asstdef-channel-codex",
            "bare-codex",
            "codex",
        ))
        .await
        .unwrap();
    pref_repo
        .upsert_batch(
            TEST_OWNER_USER_ID,
            &[("assistant.telegram.agent", r#"{"assistant_id":"bare-codex"}"#)],
        )
        .await
        .unwrap();

    let settings = Arc::new(ChannelSettingsService::new(pref_repo).with_assistant_repos(definition_repo, overlay_repo));
    let message_svc = ChannelMessageService::new(conversation_svc, Arc::clone(&task_manager), settings);

    let session = AssistantSessionRow {
        id: "session-assisted-fallback-name".to_owned(),
        user_id: "channel-user-2".to_owned(),
        agent_type: "aionrs".to_owned(),
        conversation_id: None,
        workspace: None,
        chat_id: Some("7088048016".to_owned()),
        created_at: 1,
        last_activity: 1,
    };

    let result = message_svc
        .send_to_agent(TEST_OWNER_USER_ID, &session, "hello", vec![], PluginType::Telegram)
        .await
        .unwrap();

    let conversation = conversation_repo
        .get(TEST_OWNER_USER_ID, &result.conversation_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(conversation.name, "tg-acp-codex-70880480");
}

struct MidturnScriptedAgent {
    conversation_id: String,
    workspace: String,
    event_tx: broadcast::Sender<AgentStreamEvent>,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    midturn_messages: Arc<Mutex<Vec<String>>>,
}

impl MidturnScriptedAgent {
    fn new(
        conversation_id: &str,
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        midturn_messages: Arc<Mutex<Vec<String>>>,
    ) -> Self {
        let (event_tx, _) = broadcast::channel(32);
        Self {
            conversation_id: conversation_id.to_owned(),
            workspace: std::env::temp_dir().to_string_lossy().into_owned(),
            event_tx,
            started,
            release,
            midturn_messages,
        }
    }
}

#[async_trait]
impl IAgentTask for MidturnScriptedAgent {
    fn agent_type(&self) -> AgentType {
        AgentType::Aionrs
    }

    fn conversation_id(&self) -> &str {
        &self.conversation_id
    }

    fn workspace(&self) -> &str {
        &self.workspace
    }

    fn status(&self) -> Option<ConversationStatus> {
        Some(ConversationStatus::Running)
    }

    fn last_activity_at(&self) -> TimestampMs {
        0
    }

    fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
        self.event_tx.subscribe()
    }

    fn supports_midturn_delivery(&self) -> bool {
        true
    }

    async fn send_message(&self, _data: SendMessageData) -> Result<(), AgentSendError> {
        self.started.notify_one();
        self.release.notified().await;
        let _ = self.event_tx.send(AgentStreamEvent::Text(
            aionui_ai_agent::protocol::events::TextEventData {
                content: "hello once".to_owned(),
            },
        ));
        let _ = self.event_tx.send(AgentStreamEvent::Finish(FinishEventData::default()));
        Ok(())
    }

    async fn cancel(&self) -> Result<(), AgentError> {
        Ok(())
    }

    fn kill(&self, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        Ok(())
    }
}

#[async_trait]
impl IMockAgent for MidturnScriptedAgent {
    async fn deliver_midturn(&self, data: SendMessageData) -> Result<(), AgentSendError> {
        self.midturn_messages.lock().unwrap().push(data.content);
        Ok(())
    }
}

struct MidturnTaskManager {
    agents: Mutex<std::collections::HashMap<String, AgentInstance>>,
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    midturn_messages: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl IWorkerTaskManager for MidturnTaskManager {
    fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
        self.agents.lock().unwrap().get(conversation_id).cloned()
    }

    async fn get_or_build_task(
        &self,
        conversation_id: &str,
        _options: BuildTaskOptions,
    ) -> Result<AgentInstance, AgentError> {
        let mut agents = self.agents.lock().unwrap();
        if let Some(agent) = agents.get(conversation_id) {
            return Ok(agent.clone());
        }

        let agent = AgentInstance::Mock(Arc::new(MidturnScriptedAgent::new(
            conversation_id,
            Arc::clone(&self.started),
            Arc::clone(&self.release),
            Arc::clone(&self.midturn_messages),
        )));
        agents.insert(conversation_id.to_owned(), agent.clone());
        Ok(agent)
    }

    fn kill(&self, conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        self.agents.lock().unwrap().remove(conversation_id);
        Ok(())
    }

    fn kill_and_wait(
        &self,
        conversation_id: &str,
        reason: Option<AgentKillReason>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        let _ = self.kill(conversation_id, reason);
        Box::pin(std::future::ready(()))
    }

    async fn clear(&self) {
        self.agents.lock().unwrap().clear();
    }

    fn active_count(&self) -> usize {
        self.agents.lock().unwrap().len()
    }

    fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
        Vec::new()
    }
}

#[tokio::test]
async fn send_to_agent_omits_stream_rx_on_midturn_delivery_preventing_duplicate_replies() {
    use aionui_channel::stream_relay::{ChannelStreamRelay, MessageRecorder, RelayConfig};

    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();

    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let midturn_messages = Arc::new(Mutex::new(Vec::new()));

    let task_manager: Arc<dyn IWorkerTaskManager> = Arc::new(MidturnTaskManager {
        agents: Mutex::new(std::collections::HashMap::new()),
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        midturn_messages: Arc::clone(&midturn_messages),
    });
    let broadcaster = Arc::new(TestBroadcaster::new());
    let conversation_svc = Arc::new(ConversationService::new(
        std::env::temp_dir(),
        Arc::clone(&broadcaster) as Arc<dyn EventBroadcaster>,
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager),
        Arc::new(SqliteConversationRepository::new(pool.clone())),
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        Arc::new(SqliteAcpSessionRepository::new(pool.clone())),
    ));

    let settings = Arc::new(ChannelSettingsService::new(Arc::new(
        SqliteClientPreferenceRepository::new(pool),
    )));
    let message_svc = ChannelMessageService::new(conversation_svc, Arc::clone(&task_manager), settings);

    let initial_session = AssistantSessionRow {
        id: "session-midturn".to_owned(),
        user_id: "channel-user-midturn".to_owned(),
        agent_type: "aionrs".to_owned(),
        conversation_id: None,
        workspace: None,
        chat_id: Some("wx-chat-midturn".to_owned()),
        created_at: 1,
        last_activity: 1,
    };

    // 1. First message starts the turn and owns the stream relay.
    let first = message_svc
        .send_to_agent(
            TEST_OWNER_USER_ID,
            &initial_session,
            "first message",
            vec![],
            PluginType::Weixin,
        )
        .await
        .unwrap();
    let rx1 = first.stream_rx.expect("first turn must return a stream receiver");

    let recorder = Arc::new(MessageRecorder::new());
    let relay_config = RelayConfig {
        owner_user_id: TEST_OWNER_USER_ID.to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".to_owned(),
        chat_id: "wx-chat-midturn".to_owned(),
        throttle_ms: 500,
        workspace: first.workspace.clone(),
    };
    let relay_handle = tokio::spawn(ChannelStreamRelay::new(relay_config, recorder.clone()).run(rx1));

    let wait_timeout = std::time::Duration::from_secs(5);

    // Wait until the background turn has entered agent.send_message.
    tokio::time::timeout(wait_timeout, started.notified())
        .await
        .expect("background turn should enter agent.send_message");

    // 2. Second message arrives mid-turn on the same conversation.
    let active_session = AssistantSessionRow {
        conversation_id: Some(first.conversation_id.clone()),
        ..initial_session
    };
    let second = tokio::time::timeout(
        wait_timeout,
        message_svc.send_to_agent(
            TEST_OWNER_USER_ID,
            &active_session,
            "second message",
            vec![],
            PluginType::Weixin,
        ),
    )
    .await
    .expect("second send_to_agent should not block")
    .unwrap();
    assert_eq!(second.conversation_id, first.conversation_id);
    assert!(
        second.stream_rx.is_none(),
        "mid-turn delivery must reuse the existing turn's stream relay instead of returning a second receiver"
    );
    assert!(
        second.midturn_msg_id.is_some(),
        "mid-turn delivery must return the minted msg_id so the active relay can track follow-up turns"
    );
    assert_eq!(midturn_messages.lock().unwrap().as_slice(), &["second message"]);

    // 3. Finish the turn and confirm only a single reply was delivered.
    release.notify_one();
    tokio::time::timeout(wait_timeout, relay_handle)
        .await
        .expect("relay should finish after Finish event")
        .unwrap();

    let sent = recorder.take_sends();
    assert_eq!(
        sent.len(),
        1,
        "only the original relay should deliver the reply (no duplicate): {sent:?}"
    );
    assert_eq!(sent[0].text.as_deref(), Some("hello once"));
}

type RecordedAskAnswers = Arc<Mutex<Vec<(String, Option<Vec<aionui_api_types::AskQuestionAnswer>>)>>>;

struct AskPendingAgent {
    conversation_id: String,
    event_tx: broadcast::Sender<AgentStreamEvent>,
    confirmations: Vec<aionui_common::Confirmation>,
    answered: RecordedAskAnswers,
}

impl AskPendingAgent {
    fn new(conversation_id: &str, questions: serde_json::Value, answered: RecordedAskAnswers) -> Self {
        let (event_tx, _) = broadcast::channel(16);
        Self {
            conversation_id: conversation_id.to_owned(),
            event_tx,
            confirmations: vec![aionui_common::Confirmation {
                id: "ask-1".into(),
                call_id: "call-ask-1".into(),
                title: Some("Form Input".into()),
                action: None,
                description: String::new(),
                command_type: None,
                options: vec![],
                questions: Some(questions),
            }],
            answered,
        }
    }
}

#[async_trait]
impl IAgentTask for AskPendingAgent {
    fn agent_type(&self) -> AgentType {
        AgentType::Acp
    }

    fn conversation_id(&self) -> &str {
        &self.conversation_id
    }

    fn workspace(&self) -> &str {
        "/tmp/aionui-channel-ask-test"
    }

    fn status(&self) -> Option<ConversationStatus> {
        Some(ConversationStatus::Running)
    }

    fn last_activity_at(&self) -> TimestampMs {
        0
    }

    fn subscribe(&self) -> broadcast::Receiver<AgentStreamEvent> {
        self.event_tx.subscribe()
    }

    async fn send_message(&self, _data: SendMessageData) -> Result<(), AgentSendError> {
        Ok(())
    }

    async fn cancel(&self) -> Result<(), AgentError> {
        Ok(())
    }

    fn kill(&self, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        Ok(())
    }
}

#[async_trait]
impl IMockAgent for AskPendingAgent {
    fn get_confirmations(&self) -> Vec<aionui_common::Confirmation> {
        self.confirmations.clone()
    }

    fn answer_ask(
        &self,
        request_id: &str,
        answers: Option<Vec<aionui_api_types::AskQuestionAnswer>>,
    ) -> Result<(), AgentError> {
        self.answered.lock().unwrap().push((request_id.to_owned(), answers));
        Ok(())
    }
}

struct AskPendingTaskManager {
    agents: Mutex<std::collections::HashMap<String, AgentInstance>>,
}

#[async_trait]
impl IWorkerTaskManager for AskPendingTaskManager {
    fn get_task(&self, conversation_id: &str) -> Option<AgentInstance> {
        self.agents.lock().unwrap().get(conversation_id).cloned()
    }

    async fn get_or_build_task(
        &self,
        conversation_id: &str,
        _options: BuildTaskOptions,
    ) -> Result<AgentInstance, AgentError> {
        self.agents
            .lock()
            .unwrap()
            .get(conversation_id)
            .cloned()
            .ok_or_else(|| AgentError::NotFound(conversation_id.to_owned()))
    }

    fn kill(&self, conversation_id: &str, _reason: Option<AgentKillReason>) -> Result<(), AgentError> {
        self.agents.lock().unwrap().remove(conversation_id);
        Ok(())
    }

    fn kill_and_wait(
        &self,
        conversation_id: &str,
        reason: Option<AgentKillReason>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        let _ = self.kill(conversation_id, reason);
        Box::pin(std::future::ready(()))
    }

    async fn clear(&self) {
        self.agents.lock().unwrap().clear();
    }

    fn active_count(&self) -> usize {
        self.agents.lock().unwrap().len()
    }

    fn collect_idle(&self, _idle_threshold_ms: TimestampMs) -> Vec<String> {
        Vec::new()
    }
}

#[tokio::test]
async fn send_to_agent_answers_pending_single_question_ask_on_lark() {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();

    let answered = Arc::new(Mutex::new(Vec::new()));
    let task_manager = Arc::new(AskPendingTaskManager {
        agents: Mutex::new(std::collections::HashMap::new()),
    });
    let task_manager_trait: Arc<dyn IWorkerTaskManager> = task_manager.clone();

    let conversation_svc = Arc::new(ConversationService::new(
        std::env::temp_dir(),
        Arc::new(TestBroadcaster::new()),
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager_trait),
        Arc::new(SqliteConversationRepository::new(pool.clone())),
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        Arc::new(SqliteAcpSessionRepository::new(pool.clone())),
    ));
    let settings = Arc::new(ChannelSettingsService::new(Arc::new(
        SqliteClientPreferenceRepository::new(pool),
    )));
    let message_svc =
        ChannelMessageService::new(Arc::clone(&conversation_svc), Arc::clone(&task_manager_trait), settings);

    let conv = conversation_svc
        .create(
            TEST_OWNER_USER_ID,
            aionui_api_types::CreateConversationRequest {
                r#type: Some(AgentType::Aionrs),
                name: Some("lark-ask".into()),
                model: None,
                assistant: None,
                source: Some(aionui_common::ConversationSource::Lark),
                channel_chat_id: Some("oc_lark_1".into()),
                extra: serde_json::json!({}),
            },
        )
        .await
        .unwrap();

    task_manager.agents.lock().unwrap().insert(
        conv.id.clone(),
        AgentInstance::Mock(Arc::new(AskPendingAgent::new(
            &conv.id,
            serde_json::json!([{"question": "Which format?", "options": [{"label": "Markdown"}]}]),
            Arc::clone(&answered),
        ))),
    );

    let session = AssistantSessionRow {
        id: "session-lark-ask".to_owned(),
        user_id: "channel-user-lark".to_owned(),
        agent_type: "acp".to_owned(),
        conversation_id: Some(conv.id.clone()),
        workspace: None,
        chat_id: Some("oc_lark_1".to_owned()),
        created_at: 1,
        last_activity: 1,
    };

    let result = message_svc
        .send_to_agent(TEST_OWNER_USER_ID, &session, "Markdown", vec![], PluginType::Lark)
        .await
        .unwrap();

    assert_eq!(result.conversation_id, conv.id);
    assert!(
        result.stream_rx.is_none(),
        "answering a pending ask must reuse the original turn's stream relay"
    );
    let recorded = answered.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].0, "call-ask-1");
    let answers = recorded[0].1.as_ref().expect("answers should be Some");
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].question, "Which format?");
    assert_eq!(answers[0].labels, vec!["Markdown"]);
}

#[tokio::test]
async fn send_to_agent_rejects_text_reply_for_multi_question_ask_on_lark() {
    let db = init_database_memory().await.unwrap();
    let pool = db.pool().clone();

    let answered = Arc::new(Mutex::new(Vec::new()));
    let task_manager = Arc::new(AskPendingTaskManager {
        agents: Mutex::new(std::collections::HashMap::new()),
    });
    let task_manager_trait: Arc<dyn IWorkerTaskManager> = task_manager.clone();

    let conversation_svc = Arc::new(ConversationService::new(
        std::env::temp_dir(),
        Arc::new(TestBroadcaster::new()),
        Arc::new(NoopSkillResolver),
        Arc::clone(&task_manager_trait),
        Arc::new(SqliteConversationRepository::new(pool.clone())),
        Arc::new(SqliteAgentMetadataRepository::new(pool.clone())),
        Arc::new(SqliteAcpSessionRepository::new(pool.clone())),
    ));
    let settings = Arc::new(ChannelSettingsService::new(Arc::new(
        SqliteClientPreferenceRepository::new(pool),
    )));
    let message_svc =
        ChannelMessageService::new(Arc::clone(&conversation_svc), Arc::clone(&task_manager_trait), settings);

    let conv = conversation_svc
        .create(
            TEST_OWNER_USER_ID,
            aionui_api_types::CreateConversationRequest {
                r#type: Some(AgentType::Aionrs),
                name: Some("lark-multi-ask".into()),
                model: None,
                assistant: None,
                source: Some(aionui_common::ConversationSource::Lark),
                channel_chat_id: Some("oc_lark_2".into()),
                extra: serde_json::json!({}),
            },
        )
        .await
        .unwrap();

    task_manager.agents.lock().unwrap().insert(
        conv.id.clone(),
        AgentInstance::Mock(Arc::new(AskPendingAgent::new(
            &conv.id,
            serde_json::json!([
                {"question": "Q1", "options": [{"label": "A"}]},
                {"question": "Q2", "options": [{"label": "B"}]}
            ]),
            Arc::clone(&answered),
        ))),
    );

    let session = AssistantSessionRow {
        id: "session-lark-multi-ask".to_owned(),
        user_id: "channel-user-lark".to_owned(),
        agent_type: "acp".to_owned(),
        conversation_id: Some(conv.id.clone()),
        workspace: None,
        chat_id: Some("oc_lark_2".to_owned()),
        created_at: 1,
        last_activity: 1,
    };

    let err = message_svc
        .send_to_agent(TEST_OWNER_USER_ID, &session, "A", vec![], PluginType::Lark)
        .await
        .unwrap_err();
    assert!(matches!(err, ChannelError::MessageSendFailed(_)));
    assert!(
        err.to_string().contains("请在 Studio 中提交这一组问题，再继续对话。"),
        "multi-question reply on Lark should surface the same Studio guidance as WeChat, got: {err}"
    );
    assert!(answered.lock().unwrap().is_empty());
}
