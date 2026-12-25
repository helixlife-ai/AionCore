use std::sync::Arc;

use aionui_ai_agent::AgentStreamEvent;
use aionui_ai_agent::protocol::events::{
    ErrorEventData, FinishEventData, TextEventData, ToolCallEventData, ToolCallStatus,
};
use aionui_channel::stream_relay::{ChannelStreamRelay, MessageRecorder, RelayConfig, throttle_ms_for_platform};
use aionui_channel::types::{OutgoingMessageType, PluginType};
use tokio::sync::broadcast;

// ── RelayConfig construction ─────────────────────────────────────

#[test]
fn slack_uses_larger_throttle_than_others() {
    // Slack's chat.update is rate-limited harder, so it gets a wider interval;
    // the other editable platforms must stay at the original 500 ms.
    assert_eq!(throttle_ms_for_platform(PluginType::Slack), 1200);
    assert_eq!(throttle_ms_for_platform(PluginType::Discord), 1000);
    assert_eq!(throttle_ms_for_platform(PluginType::Telegram), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Lark), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Dingtalk), 500);
    assert_eq!(throttle_ms_for_platform(PluginType::Weixin), 500);
}

#[test]
fn relay_config_fields() {
    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "123".into(),
        throttle_ms: 500,
        workspace: None,
    };
    assert_eq!(config.throttle_ms, 500);
    assert_eq!(config.plugin_id, "telegram");
}

// ── Full relay run with mock ChannelSender ───────────────────────

#[tokio::test]
async fn relay_strips_channel_send_block_and_dispatches_media() {
    let temp = std::env::temp_dir().join(format!(
        "aionui-relay-media-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&temp).unwrap();
    std::fs::write(temp.join("chart.png"), b"png-bytes").unwrap();

    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
        workspace: Some(temp.to_string_lossy().into_owned()),
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    let reply = "Here is your chart.\n\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"image\",\"path\":\"chart.png\",\"caption\":\"Chart\"}\n[/AIONUI_CHANNEL_SEND]";
    event_tx
        .send(AgentStreamEvent::Text(TextEventData { content: reply.into() }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    // The visible text must not leak the protocol marker.
    let edits = recorder.take_edits();
    let final_edit = edits.last().expect("final edit");
    let text = final_edit.text.as_deref().unwrap();
    assert!(text.contains("Here is your chart."));
    assert!(!text.contains("AIONUI_CHANNEL_SEND"));

    // The image rides as its own outgoing message with the caption.
    let sends = recorder.take_sends();
    let media = sends
        .iter()
        .find(|m| m.message_type == OutgoingMessageType::Image)
        .expect("image message dispatched");
    assert_eq!(media.message_type, OutgoingMessageType::Image);
    assert_eq!(media.text.as_deref(), Some("Chart"));
    assert!(media.image_url.as_deref().unwrap().ends_with("chart.png"));

    std::fs::remove_dir_all(&temp).ok();
}

#[tokio::test]
async fn lark_and_weixin_relay_one_generated_document() {
    let dir = std::env::temp_dir().join(format!("channel-document-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("summary.md");
    std::fs::write(&file, "# Summary").unwrap();
    for platform in [PluginType::Lark, PluginType::Weixin] {
        let recorder = Arc::new(MessageRecorder::new());
        let relay = ChannelStreamRelay::new(
            RelayConfig {
                owner_user_id: "owner".into(),
                platform,
                plugin_id: platform.to_string(),
                chat_id: "chat".into(),
                throttle_ms: 10,
                workspace: Some(dir.to_string_lossy().into_owned()),
            },
            recorder.clone(),
        );
        let (tx, rx) = broadcast::channel(8);
        tx.send(AgentStreamEvent::Text(TextEventData {
            content: "Summary attached.\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"summary.md\"}\n[/AIONUI_CHANNEL_SEND]".into(),
        })).unwrap();
        tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
            .unwrap();
        relay.run(rx).await;
        let sends = recorder.take_sends();
        let files: Vec<_> = sends
            .iter()
            .filter(|msg| msg.message_type == OutgoingMessageType::File)
            .collect();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].file_name.as_deref(), Some("summary.md"));
        assert_eq!(
            std::fs::read_to_string(files[0].file_url.as_ref().unwrap()).unwrap(),
            "# Summary"
        );
    }
    std::fs::remove_file(file).unwrap();
    std::fs::remove_dir(dir).unwrap();
}

#[tokio::test]
async fn weixin_forwards_a_pending_question_before_turn_completion() {
    let recorder = Arc::new(MessageRecorder::new());
    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: None,
        },
        recorder.clone(),
    );
    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Ask(
        serde_json::json!({"questions":[{"question":"Which format?", "options":[{"label":"Markdown"}]}]}),
    ))
    .unwrap();
    drop(tx);
    relay.run(rx).await;
    assert!(recorder.take_sends().iter().any(|m| {
        m.text
            .as_deref()
            .is_some_and(|s| s.contains("Which format?") && s.contains("Markdown"))
    }));
}

#[tokio::test]
async fn lark_forwards_single_question_ask_matching_weixin_and_continues_in_new_message() {
    let ask_payload = serde_json::json!({
        "questions": [{
            "question": "Which format?",
            "options": [{"label": "Markdown"}, {"label": "Word"}]
        }]
    });

    // Capture the exact WeChat prompt for parity comparison.
    let wx_recorder = Arc::new(MessageRecorder::new());
    let wx_relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: None,
        },
        wx_recorder.clone(),
    );
    let (wx_tx, wx_rx) = broadcast::channel(8);
    wx_tx.send(AgentStreamEvent::Ask(ask_payload.clone())).unwrap();
    drop(wx_tx);
    wx_relay.run(wx_rx).await;
    let wx_prompt = wx_recorder
        .take_sends()
        .into_iter()
        .find_map(|m| m.text)
        .expect("weixin should send ask prompt");

    // Verify Lark emits the exact same prompt text, and posts subsequent
    // text/finish in a fresh message rather than overwriting the ask card.
    let lark_recorder = Arc::new(MessageRecorder::new());
    let lark_relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: None,
        },
        lark_recorder.clone(),
    );
    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Ask(ask_payload)).unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Task created.".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    lark_relay.run(rx).await;

    let edits = lark_recorder.take_edits();
    assert!(
        edits.iter().any(|m| m.text.as_deref() == Some(wx_prompt.as_str())),
        "Lark should render the exact same ask prompt as WeChat ({wx_prompt:?}), got edits={edits:?}"
    );
    let sends = lark_recorder.take_sends();
    assert!(
        sends.iter().any(|m| m.text.as_deref() == Some("Task created.")),
        "post-ask continuation should be sent as a new message below the ask prompt, got sends={sends:?}"
    );
}

#[tokio::test]
async fn lark_forwards_multi_question_ask_matching_weixin() {
    let ask_payload = serde_json::json!({
        "questions": [
            {"question": "Title?", "options": [{"label": "A"}]},
            {"question": "Language?", "options": [{"label": "zh"}]}
        ]
    });

    let wx_recorder = Arc::new(MessageRecorder::new());
    let wx_relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: None,
        },
        wx_recorder.clone(),
    );
    let (wx_tx, wx_rx) = broadcast::channel(8);
    wx_tx.send(AgentStreamEvent::Ask(ask_payload.clone())).unwrap();
    drop(wx_tx);
    wx_relay.run(wx_rx).await;
    let wx_prompt = wx_recorder
        .take_sends()
        .into_iter()
        .find_map(|m| m.text)
        .expect("weixin should send multi-question prompt");

    let lark_recorder = Arc::new(MessageRecorder::new());
    let lark_relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: None,
        },
        lark_recorder.clone(),
    );
    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Ask(ask_payload)).unwrap();
    drop(tx);
    lark_relay.run(rx).await;

    let edits = lark_recorder.take_edits();
    assert!(
        edits.iter().any(|m| m.text.as_deref() == Some(wx_prompt.as_str())),
        "Lark multi-question ask prompt must match WeChat ({wx_prompt:?}), got edits={edits:?}"
    );
}

#[tokio::test]
async fn lark_flushes_pre_ask_text_before_sending_ask_prompt() {
    let lark_recorder = Arc::new(MessageRecorder::new());
    let lark_relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "chat".into(),
            throttle_ms: 10_000, // large throttle so pre-ask text is only buffered until Ask
            workspace: None,
        },
        lark_recorder.clone(),
    );
    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Preparing form fields...".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Ask(serde_json::json!({
        "questions": [{
            "question": "Pick a topic",
            "options": [{"label": "AI"}]
        }]
    })))
    .unwrap();
    drop(tx);
    lark_relay.run(rx).await;

    let edits = lark_recorder.take_edits();
    assert!(
        edits
            .iter()
            .any(|m| m.text.as_deref() == Some("Preparing form fields...")),
        "pre-ask text should be flushed into the placeholder, got edits={edits:?}"
    );
    let sends = lark_recorder.take_sends();
    assert!(
        sends.iter().any(|m| {
            m.text
                .as_deref()
                .is_some_and(|s| s.contains("Pick a topic") && s.contains("AI"))
        }),
        "ask prompt should be sent as a separate message after flushing pre-ask text, got sends={sends:?}"
    );
}

#[tokio::test]
async fn relay_sends_thinking_then_final_message() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
        workspace: None,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());

    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Hello".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: " World".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    assert!(!sends.is_empty());
    assert!(sends[0].text.as_deref().unwrap().contains("Thinking"));

    let edits = recorder.take_edits();
    let last = edits.last().unwrap();
    assert!(last.text.as_deref().unwrap().contains("Hello World"));
    assert!(last.buttons.is_some());
}

#[tokio::test]
async fn relay_handles_error_event() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
        workspace: None,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Error(ErrorEventData::legacy("timeout", None)))
        .unwrap();

    relay.run(rx).await;

    let edits = recorder.take_edits();
    let last = edits.last().unwrap();
    assert!(last.text.as_deref().unwrap().contains("timeout"));
}

#[tokio::test]
async fn weixin_flushes_pending_text_before_tool_call() {
    // Port of AionUi TS fix `406a62665` to the backend relay layer. On
    // WeChat, in-place editing is not supported, so a tool-status update
    // would otherwise overwrite any assistant text the user hasn't yet
    // seen. The relay should flush buffered text as an independent
    // send_message before rendering the tool-call indicator, matching the
    // TS WeixinPlugin.sendTextNow draft-flush behaviour.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000, // large throttle so the mid-stream edit doesn't fire
        workspace: None,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Here is the plan:".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // WeChat relay does NOT send a "Thinking..." placeholder. The first
    // send_message should be the flushed assistant text triggered by the
    // ToolCall event.
    assert!(!sends.is_empty(), "expected flush send_message, got {:?}", sends);
    let flushed = &sends[0];
    assert!(
        flushed.text.as_deref().unwrap().contains("Here is the plan"),
        "expected flushed text, got {:?}",
        flushed.text
    );
}

#[tokio::test]
async fn telegram_does_not_flush_text_before_tool_call() {
    // Non-WeChat platforms support edit_message, so the TS flush rule does
    // not apply — the relay should continue to edit the placeholder in
    // place without issuing a new send_message for the buffered text.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000,
        workspace: None,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "Here is the plan:".into(),
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // Only the "Thinking..." placeholder is sent — no flush on non-WeChat.
    assert_eq!(sends.len(), 1, "unexpected extra sends: {:?}", sends);
}

#[tokio::test]
async fn weixin_skips_flush_when_buffer_is_empty() {
    // Tool call before any assistant text should not trigger a blank flush.
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Weixin,
        plugin_id: "weixin".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10_000,
        workspace: None,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::ToolCall(ToolCallEventData {
            call_id: "call-1".into(),
            name: "read_file".into(),
            args: serde_json::Value::Null,
            status: ToolCallStatus::Running,
            description: None,
            parent_call_id: None,
            input: None,
            output: None,
        }))
        .unwrap();
    event_tx
        .send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    // WeChat relay does NOT send Thinking placeholder, and with no buffered
    // text there should be zero sends (no flush needed).
    assert_eq!(sends.len(), 0, "no sends expected for empty buffer: {:?}", sends);
}

#[tokio::test]
async fn relay_handles_channel_closed() {
    let (event_tx, _) = broadcast::channel::<AgentStreamEvent>(64);
    let recorder = Arc::new(MessageRecorder::new());

    let config = RelayConfig {
        owner_user_id: "system_default_user".to_owned(),
        platform: PluginType::Telegram,
        plugin_id: "telegram".into(),
        chat_id: "chat_1".into(),
        throttle_ms: 10,
        workspace: None,
    };
    let relay = ChannelStreamRelay::new(config, recorder.clone());
    let rx = event_tx.subscribe();

    event_tx
        .send(AgentStreamEvent::Text(TextEventData {
            content: "partial".into(),
        }))
        .unwrap();
    drop(event_tx);

    relay.run(rx).await;

    let edits = recorder.take_edits();
    assert!(!edits.is_empty());
    assert!(edits.last().unwrap().text.as_deref().unwrap().contains("partial"));
}

#[tokio::test(start_paused = true)]
async fn weixin_delivers_all_files_in_large_batch() {
    let dir = std::env::temp_dir().join(format!("aionui-weixin-batch-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();

    let mut reply = String::from("Sending 15 files:\n");
    for i in 0..15 {
        let name = format!("report-{i:02}.docx");
        std::fs::write(dir.join(&name), format!("doc-{i}")).unwrap();
        reply.push_str(&format!(
            "\n[AIONUI_CHANNEL_SEND]\n{{\"type\":\"file\",\"path\":\"./{name}\",\"fileName\":\"{name}\",\"caption\":\"Report {i}\"}}\n[/AIONUI_CHANNEL_SEND]\n"
        ));
    }

    let recorder = Arc::new(MessageRecorder::new());
    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: Some(dir.to_string_lossy().into_owned()),
        },
        recorder.clone(),
    );

    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Text(TextEventData { content: reply }))
        .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    let files: Vec<_> = sends
        .iter()
        .filter(|m| m.message_type == OutgoingMessageType::File)
        .collect();
    assert_eq!(files.len(), 15, "all 15 files must be delivered");
    for (i, msg) in files.iter().enumerate() {
        assert_eq!(msg.file_name.as_deref(), Some(format!("report-{i:02}.docx").as_str()));
    }

    std::fs::remove_dir_all(&dir).ok();
}

struct FailingMediaSender {
    fail_file_name: String,
    fail_with_not_ready: bool,
    sends: std::sync::Mutex<Vec<aionui_channel::types::UnifiedOutgoingMessage>>,
}

#[async_trait::async_trait]
impl aionui_channel::stream_relay::ChannelSender for FailingMediaSender {
    async fn send_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        message: aionui_channel::types::UnifiedOutgoingMessage,
    ) -> Result<String, aionui_channel::error::ChannelError> {
        let is_target = message.file_name.as_deref() == Some(self.fail_file_name.as_str());
        self.sends.lock().unwrap().push(message);
        if is_target {
            if self.fail_with_not_ready {
                return Err(aionui_channel::error::ChannelError::PeerSessionNotReady(
                    "not ready".into(),
                ));
            }
            return Err(aionui_channel::error::ChannelError::MessageSendFailed(
                "CDN upload timed out".into(),
            ));
        }
        Ok("ok".into())
    }

    async fn edit_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        _message_id: &str,
        _message: aionui_channel::types::UnifiedOutgoingMessage,
    ) -> Result<(), aionui_channel::error::ChannelError> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn relay_continues_sending_and_reports_failed_media() {
    let dir = std::env::temp_dir().join(format!("aionui-weixin-partial-fail-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["a.docx", "b.docx", "c.docx"] {
        std::fs::write(dir.join(name), b"data").unwrap();
    }

    let sender = Arc::new(FailingMediaSender {
        fail_file_name: "b.docx".into(),
        fail_with_not_ready: false,
        sends: std::sync::Mutex::new(Vec::new()),
    });
    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: Some(dir.to_string_lossy().into_owned()),
        },
        sender.clone(),
    );

    let reply = "Batch:\n\
        [AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"a.docx\"}\n[/AIONUI_CHANNEL_SEND]\n\
        [AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"b.docx\"}\n[/AIONUI_CHANNEL_SEND]\n\
        [AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"c.docx\"}\n[/AIONUI_CHANNEL_SEND]";

    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Text(TextEventData { content: reply.into() }))
        .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    relay.run(rx).await;

    let sends = sender.sends.lock().unwrap();
    let file_names: Vec<_> = sends
        .iter()
        .filter(|m| m.message_type == OutgoingMessageType::File)
        .filter_map(|m| m.file_name.as_deref())
        .collect();
    assert_eq!(file_names, vec!["a.docx", "b.docx", "c.docx"]);
    assert!(
        sends.iter().any(|m| {
            m.text
                .as_deref()
                .is_some_and(|t| t.contains("b.docx") && t.contains("CDN upload timed out"))
        }),
        "user must be notified about the failed file"
    );

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test(start_paused = true)]
async fn relay_does_not_spam_error_notice_when_peer_session_not_ready() {
    let dir = std::env::temp_dir().join(format!("aionui-weixin-not-ready-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["a.docx", "b.docx", "c.docx"] {
        std::fs::write(dir.join(name), b"data").unwrap();
    }

    let sender = Arc::new(FailingMediaSender {
        fail_file_name: "b.docx".into(),
        fail_with_not_ready: true,
        sends: std::sync::Mutex::new(Vec::new()),
    });
    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: Some(dir.to_string_lossy().into_owned()),
        },
        sender.clone(),
    );

    let reply = "Batch:\n\
        [AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"a.docx\"}\n[/AIONUI_CHANNEL_SEND]\n\
        [AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"b.docx\"}\n[/AIONUI_CHANNEL_SEND]\n\
        [AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"c.docx\"}\n[/AIONUI_CHANNEL_SEND]";

    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Text(TextEventData { content: reply.into() }))
        .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    relay.run(rx).await;

    let sends = sender.sends.lock().unwrap();
    let file_names: Vec<_> = sends
        .iter()
        .filter(|m| m.message_type == OutgoingMessageType::File)
        .filter_map(|m| m.file_name.as_deref())
        .collect();
    assert_eq!(file_names, vec!["a.docx", "b.docx", "c.docx"]);
    assert!(
        !sends
            .iter()
            .any(|m| m.text.as_deref().is_some_and(|t| t.contains("Couldn't send"))),
        "queued PeerSessionNotReady items must not emit an error notice"
    );

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn weixin_delivers_channel_send_media_on_stream_closed() {
    let dir = std::env::temp_dir().join(format!("aionui-weixin-closed-media-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("out.docx"), b"doc").unwrap();

    let recorder = Arc::new(MessageRecorder::new());
    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: Some(dir.to_string_lossy().into_owned()),
        },
        recorder.clone(),
    );

    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Done.\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"out.docx\"}\n[/AIONUI_CHANNEL_SEND]"
            .into(),
    }))
    .unwrap();
    drop(tx);

    relay.run(rx).await;

    let sends = recorder.take_sends();
    assert!(
        sends
            .iter()
            .any(|m| m.message_type == OutgoingMessageType::File && m.file_name.as_deref() == Some("out.docx")),
        "stream close without Finish must still deliver [AIONUI_CHANNEL_SEND] files"
    );
    assert!(
        !sends
            .iter()
            .any(|m| m.text.as_deref().is_some_and(|t| t.contains("AIONUI_CHANNEL_SEND"))),
        "protocol markers must not leak on stream close"
    );

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn weixin_delivers_channel_send_media_before_tool_call() {
    let dir = std::env::temp_dir().join(format!("aionui-weixin-tool-media-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("part1.docx"), b"doc").unwrap();

    let recorder = Arc::new(MessageRecorder::new());
    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "chat".into(),
            throttle_ms: 10,
            workspace: Some(dir.to_string_lossy().into_owned()),
        },
        recorder.clone(),
    );

    let (tx, rx) = broadcast::channel(8);
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Batch 1:\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"part1.docx\"}\n[/AIONUI_CHANNEL_SEND]"
            .into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        call_id: "c1".into(),
        name: "bash".into(),
        args: serde_json::Value::Null,
        status: ToolCallStatus::Running,
        description: None,
        parent_call_id: None,
        input: None,
        output: None,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    assert!(
        sends
            .iter()
            .any(|m| m.message_type == OutgoingMessageType::File && m.file_name.as_deref() == Some("part1.docx")),
        "tool-call flush must deliver completed [AIONUI_CHANNEL_SEND] blocks"
    );

    std::fs::remove_dir_all(&dir).ok();
}

#[tokio::test]
async fn lark_seals_first_card_and_sends_new_card_on_midturn_boundary() {
    use tokio::sync::Notify;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let recorder = Arc::new(MessageRecorder::new());
    let boundary = Arc::new(Notify::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_turn_boundary(Arc::clone(&boundary));

    let handle = tokio::spawn(relay.run(rx));

    // Turn 1 streams text then enters a long tool call (still active).
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "First turn reply.".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        call_id: "c1".into(),
        name: "Write".into(),
        args: serde_json::Value::Null,
        status: ToolCallStatus::Running,
        description: None,
        parent_call_id: None,
        input: None,
        output: None,
    }))
    .unwrap();

    // Yield so the relay processes Turn 1 events before the mid-turn signal.
    tokio::task::yield_now().await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // User sends a mid-turn follow-up message in Feishu.
    boundary.notify_one();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Agent answers the mid-turn message and finishes.
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Second turn reply.".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    handle.await.unwrap();

    let edits = recorder.take_edits();
    assert!(
        edits.iter().any(|m| m.text.as_deref() == Some("First turn reply.")),
        "first card should be sealed with Turn 1 text, got edits={edits:?}"
    );
    assert!(
        !edits.iter().any(|m| m
            .text
            .as_deref()
            .is_some_and(|t| t.contains("Second turn reply.") && t.contains("First turn reply."))),
        "mid-turn reply must not be merged into the first card, got edits={edits:?}"
    );

    let sends = recorder.take_sends();
    assert!(
        sends.iter().any(|m| m.text.as_deref() == Some("Second turn reply.")),
        "mid-turn reply must be sent as a new card below the user's message, got sends={sends:?}"
    );
}

#[tokio::test]
async fn lark_seals_card_on_message_lifecycle_started() {
    use aionui_ai_agent::protocol::events::{MessageLifecycleData, MessageLifecyclePhase};

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    );

    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Part 1".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "user-msg-2".into(),
        phase: MessageLifecyclePhase::Started,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Part 2".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let edits = recorder.take_edits();
    assert!(
        edits.iter().any(|m| m.text.as_deref() == Some("Part 1")),
        "Part 1 should be flushed into the first card, got edits={edits:?}"
    );
    let sends = recorder.take_sends();
    assert!(
        sends.iter().any(|m| m.text.as_deref() == Some("Part 2")),
        "Part 2 should be sent as a fresh card after MessageLifecycle::Started, got sends={sends:?}"
    );
}

#[tokio::test]
async fn lark_seals_card_on_segment_break() {
    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    );

    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Launching...".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::SegmentBreak).unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Done!".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let edits = recorder.take_edits();
    assert!(
        edits.iter().any(|m| m.text.as_deref() == Some("Launching...")),
        "first segment should be sealed on SegmentBreak, got edits={edits:?}"
    );
    let sends = recorder.take_sends();
    assert!(
        sends.iter().any(|m| m.text.as_deref() == Some("Done!")),
        "second segment should be sent as a new card after SegmentBreak, got sends={sends:?}"
    );
}

#[tokio::test]
async fn weixin_flushes_buffered_text_on_midturn_boundary() {
    use tokio::sync::Notify;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let recorder = Arc::new(MessageRecorder::new());
    let boundary = Arc::new(Notify::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "wx_chat".into(),
            throttle_ms: 10,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_turn_boundary(Arc::clone(&boundary));

    let handle = tokio::spawn(relay.run(rx));

    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "First reply".into(),
    }))
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    boundary.notify_one();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Second reply".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    handle.await.unwrap();

    let texts: Vec<_> = recorder.take_sends().into_iter().filter_map(|m| m.text).collect();
    assert_eq!(texts, vec!["First reply", "Second reply"]);
}

#[tokio::test]
async fn lark_reuses_thinking_placeholder_after_initial_message_lifecycle_started() {
    use aionui_ai_agent::protocol::events::{MessageLifecycleData, MessageLifecyclePhase};

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    );

    // Claude CLI emits MessageLifecycle::Started for the user's initial prompt
    // before any assistant text arrives. The relay must keep editing the
    // initial "⏳ Thinking..." card rather than abandoning it.
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "user-msg-1".into(),
        phase: MessageLifecyclePhase::Started,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Hello from Lark!".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    assert_eq!(
        sends.len(),
        1,
        "only the initial Thinking placeholder should be sent, got sends={sends:?}"
    );
    assert!(
        sends[0].text.as_deref().is_some_and(|t| t.contains("Thinking")),
        "first send should be the Thinking placeholder, got sends={sends:?}"
    );

    let edits = recorder.take_edits();
    assert!(
        edits.iter().any(|m| m.text.as_deref() == Some("Hello from Lark!")),
        "Thinking placeholder should be edited in place with the reply, got edits={edits:?}"
    );
}

#[tokio::test]
async fn lark_reuses_thinking_placeholder_after_leading_segment_break() {
    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    );

    tx.send(AgentStreamEvent::SegmentBreak).unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Done!".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    relay.run(rx).await;

    let sends = recorder.take_sends();
    assert_eq!(
        sends.len(),
        1,
        "leading SegmentBreak must not orphan the Thinking placeholder, got sends={sends:?}"
    );
    let edits = recorder.take_edits();
    assert!(
        edits.iter().any(|m| m.text.as_deref() == Some("Done!")),
        "Thinking placeholder should be edited in place with the reply, got edits={edits:?}"
    );
}

#[tokio::test]
async fn lark_reuses_thinking_placeholder_when_midturn_boundary_fires_before_text() {
    use tokio::sync::Notify;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let recorder = Arc::new(MessageRecorder::new());
    let boundary = Arc::new(Notify::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_turn_boundary(Arc::clone(&boundary));

    let handle = tokio::spawn(relay.run(rx));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Mid-turn boundary fires before any assistant text has been produced.
    boundary.notify_one();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Combined reply".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    handle.await.unwrap();

    let sends = recorder.take_sends();
    assert_eq!(
        sends.len(),
        1,
        "mid-turn boundary before text must not orphan the Thinking placeholder, got sends={sends:?}"
    );
    let edits = recorder.take_edits();
    assert!(
        edits.iter().any(|m| m.text.as_deref() == Some("Combined reply")),
        "Thinking placeholder should be edited in place with the reply, got edits={edits:?}"
    );
}

#[tokio::test]
async fn lark_delivers_queued_midturn_followup_turn_after_first_finish() {
    use aionui_ai_agent::protocol::events::{MessageLifecycleData, MessageLifecyclePhase};
    use tokio::sync::mpsc;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let (midturn_tx, midturn_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_midturn_receiver(midturn_rx)
    .with_followup_timeout(std::time::Duration::from_secs(2));

    let handle = tokio::spawn(relay.run(rx));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Turn 1 starts and runs a tool call (exact Lark workstation scenario).
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "msg-1".into(),
        phase: MessageLifecyclePhase::Started,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        call_id: "c1".into(),
        name: "Inspect MediationMR form schema".into(),
        args: serde_json::Value::Null,
        status: ToolCallStatus::Running,
        description: None,
        parent_call_id: None,
        input: None,
        output: None,
    }))
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // User sends message 2 while Turn 1 is still running; backend queues it.
    midturn_tx.send(Some("msg-2".into())).unwrap();
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "msg-2".into(),
        phase: MessageLifecyclePhase::Queued,
    }))
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Turn 1 answers message 1 and finishes.
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "First turn reply: MediationMR needs 3 fields.".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;

    // Turn 2 opens for the queued message 2 and finishes.
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "msg-2".into(),
        phase: MessageLifecyclePhase::Started,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::ToolCall(ToolCallEventData {
        call_id: "c2".into(),
        name: "List recent tasks".into(),
        args: serde_json::Value::Null,
        status: ToolCallStatus::Running,
        description: None,
        parent_call_id: None,
        input: None,
        output: None,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Second turn reply: current workstation task status.".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "msg-2".into(),
        phase: MessageLifecyclePhase::Completed,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(2), handle)
        .await
        .expect("relay should finish cleanly after Turn 2 Finish")
        .unwrap();

    let edits = recorder.take_edits();
    assert!(
        edits
            .iter()
            .any(|m| m.text.as_deref() == Some("First turn reply: MediationMR needs 3 fields.")),
        "Turn 1 reply must be delivered into the first card, got edits={edits:?}"
    );
    assert!(
        edits
            .iter()
            .any(|m| m.text.as_deref() == Some("Second turn reply: current workstation task status.")),
        "Turn 2 reply must be delivered into the second card, got edits={edits:?}"
    );
    let sends = recorder.take_sends();
    assert!(
        sends.len() >= 2,
        "Turn 2 must open a fresh card below Turn 1's card, got sends={sends:?}"
    );
}

#[tokio::test]
async fn weixin_delivers_queued_midturn_followup_turn_after_first_finish() {
    use aionui_ai_agent::protocol::events::{MessageLifecycleData, MessageLifecyclePhase};
    use tokio::sync::mpsc;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let (midturn_tx, midturn_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Weixin,
            plugin_id: "weixin".into(),
            chat_id: "wx_chat".into(),
            throttle_ms: 10,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_midturn_receiver(midturn_rx)
    .with_followup_timeout(std::time::Duration::from_secs(2));

    let handle = tokio::spawn(relay.run(rx));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    midturn_tx.send(Some("msg-2".into())).unwrap();
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "msg-2".into(),
        phase: MessageLifecyclePhase::Queued,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Reply 1".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "msg-2".into(),
        phase: MessageLifecyclePhase::Started,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Reply 2".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(2), handle)
        .await
        .expect("weixin relay should finish after Turn 2 Finish")
        .unwrap();

    let texts: Vec<_> = recorder.take_sends().into_iter().filter_map(|m| m.text).collect();
    assert_eq!(texts, vec!["Reply 1", "Reply 2"]);
}

#[tokio::test]
async fn lark_delivers_multiple_queued_midturn_followup_turns() {
    use aionui_ai_agent::protocol::events::{MessageLifecycleData, MessageLifecyclePhase};
    use tokio::sync::mpsc;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let (midturn_tx, midturn_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_midturn_receiver(midturn_rx)
    .with_followup_timeout(std::time::Duration::from_secs(2));

    let handle = tokio::spawn(relay.run(rx));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Two follow-up messages queued during Turn 1.
    midturn_tx.send(Some("msg-2".into())).unwrap();
    midturn_tx.send(Some("msg-3".into())).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Turn 1
    tx.send(AgentStreamEvent::Text(TextEventData { content: "A1".into() }))
        .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Turn 2
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "msg-2".into(),
        phase: MessageLifecyclePhase::Started,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData { content: "A2".into() }))
        .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Turn 3
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "msg-3".into(),
        phase: MessageLifecyclePhase::Started,
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData { content: "A3".into() }))
        .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(2), handle)
        .await
        .expect("relay should finish after Turn 3 Finish")
        .unwrap();

    let all_texts: Vec<_> = recorder
        .take_edits()
        .into_iter()
        .chain(recorder.take_sends())
        .filter_map(|m| m.text)
        .collect();
    assert!(all_texts.iter().any(|t| t == "A1"), "missing A1: {all_texts:?}");
    assert!(all_texts.iter().any(|t| t == "A2"), "missing A2: {all_texts:?}");
    assert!(all_texts.iter().any(|t| t == "A3"), "missing A3: {all_texts:?}");
}

#[tokio::test]
async fn lark_exits_immediately_when_midturn_completed_before_orchestrator_notify() {
    use aionui_ai_agent::protocol::events::{MessageLifecycleData, MessageLifecyclePhase};
    use tokio::sync::mpsc;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let (midturn_tx, midturn_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_midturn_receiver(midturn_rx)
    // Long timeout so this test fails if the relay wrongly waits for a follow-up turn.
    .with_followup_timeout(std::time::Duration::from_secs(10));

    let handle = tokio::spawn(relay.run(rx));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Codex-style steer: Completed arrives on the stream BEFORE orchestrator sends msg_id.
    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "codex-steer-1".into(),
        phase: MessageLifecyclePhase::Completed,
    }))
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    midturn_tx.send(Some("codex-steer-1".into())).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Steered reply".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(1), handle)
        .await
        .expect("relay must exit immediately on Finish when steered message already completed")
        .unwrap();
}

#[tokio::test]
async fn lark_exits_on_followup_timeout_if_no_second_turn_arrives() {
    use tokio::sync::mpsc;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let (midturn_tx, midturn_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_midturn_receiver(midturn_rx)
    .with_followup_timeout(std::time::Duration::from_millis(50));

    let handle = tokio::spawn(relay.run(rx));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    midturn_tx.send(Some("orphan-msg".into())).unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Only turn".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(1), handle)
        .await
        .expect("relay should exit after followup_timeout if no second turn starts")
        .unwrap();
}

#[tokio::test]
async fn lark_exits_immediately_when_queued_midturn_is_cancelled_after_first_finish() {
    use aionui_ai_agent::protocol::events::{MessageLifecycleData, MessageLifecyclePhase};
    use tokio::sync::mpsc;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let (midturn_tx, midturn_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(MessageRecorder::new());

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_midturn_receiver(midturn_rx)
    .with_followup_timeout(std::time::Duration::from_secs(10));

    let handle = tokio::spawn(relay.run(rx));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    midturn_tx.send(Some("cancelled-msg".into())).unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Turn 1".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    tx.send(AgentStreamEvent::MessageLifecycle(MessageLifecycleData {
        client_msg_id: "cancelled-msg".into(),
        phase: MessageLifecyclePhase::Cancelled,
    }))
    .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(1), handle)
        .await
        .expect("relay should exit immediately once queued message is cancelled")
        .unwrap();
}

#[tokio::test]
async fn on_stream_detached_fires_only_on_terminal_finish_not_queued_followup() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc;

    let (tx, rx) = broadcast::channel::<AgentStreamEvent>(32);
    let (midturn_tx, midturn_rx) = mpsc::unbounded_channel();
    let recorder = Arc::new(MessageRecorder::new());
    let detached_calls = Arc::new(AtomicUsize::new(0));
    let detached_counter = Arc::clone(&detached_calls);

    let relay = ChannelStreamRelay::new(
        RelayConfig {
            owner_user_id: "owner".into(),
            platform: PluginType::Lark,
            plugin_id: "lark".into(),
            chat_id: "oc_chat".into(),
            throttle_ms: 10_000,
            workspace: None,
        },
        recorder.clone(),
    )
    .with_midturn_receiver(midturn_rx)
    .with_followup_timeout(std::time::Duration::from_secs(5))
    .with_on_stream_detached(move || {
        detached_counter.fetch_add(1, Ordering::SeqCst);
    });

    let handle = tokio::spawn(relay.run(rx));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Queue a mid-turn follow-up so Turn 1's Finish keeps the relay alive.
    midturn_tx.send(Some("midturn-1".into())).unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Turn 1".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    assert_eq!(
        detached_calls.load(Ordering::SeqCst),
        0,
        "relay staying alive for queued follow-up must not detach yet"
    );

    // Now the follow-up turn starts and finishes: relay must detach once.
    tx.send(AgentStreamEvent::MessageLifecycle(
        aionui_ai_agent::protocol::events::MessageLifecycleData {
            client_msg_id: "midturn-1".into(),
            phase: aionui_ai_agent::protocol::events::MessageLifecyclePhase::Started,
        },
    ))
    .unwrap();
    tx.send(AgentStreamEvent::Text(TextEventData {
        content: "Turn 2".into(),
    }))
    .unwrap();
    tx.send(AgentStreamEvent::Finish(FinishEventData { session_id: None }))
        .unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(1), handle)
        .await
        .expect("relay should exit after follow-up Finish")
        .unwrap();
    assert_eq!(detached_calls.load(Ordering::SeqCst), 1);
}
