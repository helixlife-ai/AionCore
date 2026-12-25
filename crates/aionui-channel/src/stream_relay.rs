use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aionui_ai_agent::AgentStreamEvent;
use aionui_ai_agent::protocol::events::MessageLifecyclePhase;
use async_trait::async_trait;
use tokio::sync::{Notify, broadcast, mpsc};
use tracing::{debug, error, info, warn};

use crate::error::ChannelError;
use crate::formatter::format_text_for_platform;
use crate::message_service::{ChannelMessageService, StreamAction};
use crate::types::{OutgoingMessageType, PluginType, UnifiedOutgoingMessage};

/// Configuration for a stream relay session.
#[derive(Debug, Clone)]
pub struct RelayConfig {
    pub owner_user_id: String,
    pub platform: PluginType,
    pub plugin_id: String,
    pub chat_id: String,
    pub throttle_ms: u64,
    /// Workspace the agent's reply `[AIONUI_CHANNEL_SEND]` paths resolve
    /// against. `None` disables media delivery (relative paths are rejected).
    pub workspace: Option<String>,
}

/// Per-platform minimum interval between streaming `edit_message` calls.
///
/// Slack's `chat.update` is rate-limited more aggressively than the other
/// editable platforms, so it uses a larger interval; Telegram/Lark/DingTalk
/// keep the original 500 ms cadence.
pub fn throttle_ms_for_platform(platform: PluginType) -> u64 {
    match platform {
        PluginType::Slack => 1200,
        PluginType::Discord => 1000,
        _ => 500,
    }
}

/// Abstraction for sending/editing messages through a channel plugin.
///
/// Decouples ChannelStreamRelay from ChannelManager for testability.
#[async_trait]
pub trait ChannelSender: Send + Sync {
    async fn send_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<String, ChannelError>;

    async fn edit_message(
        &self,
        owner_user_id: &str,
        plugin_id: &str,
        chat_id: &str,
        message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError>;
}

/// Default maximum time to wait between an earlier turn's `Finish` and the
/// start of a queued mid-turn follow-up turn before exiting the relay.
///
/// Matches `PENDING_STARTED_TTL` in `aionui-conversation`: real Claude CLI
/// follow-up turns open immediately after the current turn's `result`, so 30s
/// gives ample headroom while preventing a leaked relay if a terminal echo is
/// lost or a backend never opens a second turn.
const DEFAULT_MIDTURN_FOLLOWUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Tracks mid-turn user messages delivered into an active relay so that when
/// the current turn emits `Finish` while queued follow-up messages are still
/// waiting for their own turn (e.g. Claude CLI's queued follow-up turn after
/// `result`), the relay seals the finished turn's output and stays alive to
/// deliver the follow-up turn's reply instead of exiting early and dropping it.
#[derive(Default)]
struct MidturnTracker {
    /// Messages delivered mid-turn or announced as `Queued`, not yet started
    /// in a turn. While non-empty, `Finish` ends an earlier turn and the relay
    /// must stay alive for the follow-up turn.
    queued: HashSet<String>,
    /// Messages whose `Started` lifecycle echo arrived. The currently running
    /// turn is serving them, so the next `Finish` completes them.
    started: HashSet<String>,
    /// Messages that already reached a terminal lifecycle phase (`Completed`
    /// or `Cancelled`) or were completed by a `Finish` after `Started`, so a
    /// late mid-turn delivery notification from the orchestrator cannot re-arm
    /// them as `Queued`.
    finished: HashSet<String>,
}

impl MidturnTracker {
    fn on_midturn_delivered(&mut self, msg_id: String) {
        if !self.started.contains(&msg_id) && !self.finished.contains(&msg_id) {
            self.queued.insert(msg_id);
        }
    }

    fn on_lifecycle(&mut self, client_msg_id: &str, phase: MessageLifecyclePhase) {
        match phase {
            MessageLifecyclePhase::Queued => {
                if !self.started.contains(client_msg_id) && !self.finished.contains(client_msg_id) {
                    self.queued.insert(client_msg_id.to_owned());
                }
            }
            MessageLifecyclePhase::Started => {
                self.queued.remove(client_msg_id);
                if !self.finished.contains(client_msg_id) {
                    self.started.insert(client_msg_id.to_owned());
                }
            }
            MessageLifecyclePhase::Completed | MessageLifecyclePhase::Cancelled => {
                self.queued.remove(client_msg_id);
                self.started.remove(client_msg_id);
                self.finished.insert(client_msg_id.to_owned());
            }
        }
    }

    /// Called when a turn emits `Finish`. Any messages that had `Started` were
    /// served by the turn that just ended; returns `true` if queued follow-up
    /// messages remain and the relay must stay alive for the next turn.
    fn on_turn_finished(&mut self) -> bool {
        for id in self.started.drain() {
            self.finished.insert(id);
        }
        !self.queued.is_empty()
    }

    fn has_pending(&self) -> bool {
        !self.queued.is_empty() || !self.started.is_empty()
    }

    fn queued_len(&self) -> usize {
        self.queued.len()
    }
}

/// Relays agent stream events to an IM platform.
///
/// Responsibilities:
/// - Send "Thinking..." placeholder on start
/// - Accumulate text, throttled editMessage every N ms
/// - Send final message with action buttons on Finish
/// - Send error message on Error
pub struct ChannelStreamRelay {
    config: RelayConfig,
    sender: Arc<dyn ChannelSender>,
    /// Optional signal fired when the user sends a mid-turn follow-up message
    /// into the same active turn so editable platforms seal the card above the
    /// user's message and start a new card below it.
    turn_boundary: Option<Arc<Notify>>,
    /// Optional channel delivering mid-turn notifications from the
    /// orchestrator. `Some(msg_id)` tracks a mid-turn user message across turn
    /// boundaries; `None` signals a plain segment boundary (e.g. an Ask reply).
    midturn_rx: Option<mpsc::UnboundedReceiver<Option<String>>>,
    /// Safety timeout when waiting between a finished turn and a queued
    /// mid-turn follow-up turn.
    followup_timeout: Duration,
    /// Optional one-shot callback invoked the moment this relay commits to
    /// exiting and will read no further stream events (before performing any
    /// final outbound edit/send), so the orchestrator can clear its
    /// `active_relays` slot without a race against an immediately following
    /// background continuation turn.
    on_stream_detached: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl ChannelStreamRelay {
    pub fn new(config: RelayConfig, sender: Arc<dyn ChannelSender>) -> Self {
        Self {
            config,
            sender,
            turn_boundary: None,
            midturn_rx: None,
            followup_timeout: DEFAULT_MIDTURN_FOLLOWUP_TIMEOUT,
            on_stream_detached: None,
        }
    }

    /// Attach a notification handle that fires whenever a mid-turn user
    /// message is injected into this relay's active turn.
    pub fn with_turn_boundary(mut self, notify: Arc<Notify>) -> Self {
        self.turn_boundary = Some(notify);
        self
    }

    /// Attach a channel receiving mid-turn delivery notifications (`Some(msg_id)`
    /// for a queued/steered user message, `None` for a plain boundary such as
    /// answering an `Ask` prompt).
    pub fn with_midturn_receiver(mut self, rx: mpsc::UnboundedReceiver<Option<String>>) -> Self {
        self.midturn_rx = Some(rx);
        self
    }

    /// Override the safety timeout for awaiting a queued mid-turn follow-up
    /// turn after an earlier turn's `Finish` (primarily for tests).
    pub fn with_followup_timeout(mut self, timeout: Duration) -> Self {
        self.followup_timeout = timeout;
        self
    }

    /// Attach a one-shot callback fired as soon as the relay commits to
    /// leaving its receive loop (before final outbound edits/sends).
    pub fn with_on_stream_detached(mut self, callback: impl FnOnce() + Send + Sync + 'static) -> Self {
        self.on_stream_detached = Some(Box::new(callback));
        self
    }

    fn notify_stream_detached(&mut self) {
        if let Some(cb) = self.on_stream_detached.take() {
            cb();
        }
    }

    /// Deliver a reply that is already complete, outside any live stream.
    pub async fn deliver_reply(&self, raw_text: &str) {
        self.deliver_final(raw_text, None).await;
    }

    /// Deliver one finished assistant reply.
    ///
    /// The reply may carry `[AIONUI_CHANNEL_SEND]` blocks; those are stripped
    /// from the text and their files sent as separate image/file messages.
    /// Rejected actions (missing file, path outside the workspace, too large)
    /// are reported inline so the user is never left guessing.
    async fn deliver_final(&self, raw_text: &str, edit_message_id: Option<&str>) {
        let extract = crate::channel_send_protocol::extract_channel_send_protocol(raw_text);

        let (accepted, rejected) = if extract.actions.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let extra_roots = default_media_allowed_roots();
            crate::channel_send_protocol::resolve_channel_send_media(
                extract.actions,
                self.config.workspace.as_deref().map(std::path::Path::new),
                &extra_roots,
            )
        };

        let mut visible = extract.visible_text.clone();
        for rejection in &rejected {
            let notice = format_rejection_notice(rejection);
            if visible.is_empty() {
                visible = notice;
            } else {
                visible.push_str("\n\n");
                visible.push_str(&notice);
            }
        }

        let formatted = format_text_for_platform(&visible, self.config.platform);
        if !formatted.trim().is_empty() {
            let final_msg = ChannelMessageService::build_final_message(&formatted);
            match edit_message_id {
                Some(msg_id) => {
                    if let Err(e) = self
                        .sender
                        .edit_message(
                            &self.config.owner_user_id,
                            &self.config.plugin_id,
                            &self.config.chat_id,
                            msg_id,
                            final_msg,
                        )
                        .await
                    {
                        warn!(error = %e, "failed to edit the final reply");
                    }
                }
                None => {
                    if let Err(e) = self
                        .sender
                        .send_message(
                            &self.config.owner_user_id,
                            &self.config.plugin_id,
                            &self.config.chat_id,
                            final_msg,
                        )
                        .await
                    {
                        warn!(error = %e, "failed to send the final reply");
                    }
                }
            }
        }

        let total_media = accepted.len();
        let mut sent_count = 0usize;
        let mut queued_count = 0usize;
        let mut failed_files: Vec<(String, String)> = Vec::new();

        for (idx, media) in accepted.into_iter().enumerate() {
            // Pace consecutive media uploads on WeChat so large multi-file
            // batches don't burst-flood the iLink API. Skip the sleep once the
            // peer session is already parked (remaining items queue locally).
            if idx > 0 && queued_count == 0 && is_weixin_platform(self.config.platform) {
                tokio::time::sleep(crate::constants::WEIXIN_MEDIA_SEND_PACING).await;
            }

            let file_name = media.file_name.clone();
            let file_path = media.path.clone();
            let message = build_media_message(&media);
            match self
                .sender
                .send_message(
                    &self.config.owner_user_id,
                    &self.config.plugin_id,
                    &self.config.chat_id,
                    message,
                )
                .await
            {
                Ok(_) => {
                    sent_count += 1;
                }
                Err(e) if e.is_peer_session_not_ready() => {
                    queued_count += 1;
                    if queued_count == 1 {
                        warn!(
                            error = %e,
                            file = %file_path.display(),
                            "channel media send deferred: peer session not ready"
                        );
                    }
                }
                Err(e) => {
                    warn!(error = %e, file = %file_path.display(), "channel media send failed");
                    failed_files.push((file_name, e.to_string()));
                }
            }
        }

        if total_media > 0 {
            info!(
                plugin_id = %self.config.plugin_id,
                chat_id = %self.config.chat_id,
                total = total_media,
                sent = sent_count,
                queued = queued_count,
                failed = failed_files.len(),
                "channel media delivery finished"
            );
        }

        if !failed_files.is_empty() && queued_count == 0 {
            let notice = failed_files
                .iter()
                .map(|(name, reason)| format!("\u{26a0}\u{fe0f} Couldn't send {name}: {reason}"))
                .collect::<Vec<_>>()
                .join("\n\n");
            let formatted_notice = format_text_for_platform(&notice, self.config.platform);
            let notice_msg = ChannelMessageService::build_streaming_message(&formatted_notice);
            if let Err(e) = self
                .sender
                .send_message(
                    &self.config.owner_user_id,
                    &self.config.plugin_id,
                    &self.config.chat_id,
                    notice_msg,
                )
                .await
            {
                warn!(error = %e, "failed to send media failure notice");
            }
        }
    }

    /// Run the relay loop until the agent stream ends.
    pub async fn run(self, rx: broadcast::Receiver<AgentStreamEvent>) {
        if is_weixin_platform(self.config.platform) {
            self.run_weixin(rx).await;
        } else {
            self.run_editable(rx).await;
        }
    }

    /// WeChat-specific relay: no edit support, accumulate text then send once.
    async fn run_weixin(mut self, mut rx: broadcast::Receiver<AgentStreamEvent>) {
        let mut text_buffer = String::new();
        let mut has_content = false;
        let mut tracker = MidturnTracker::default();
        let mut awaiting_followup = false;
        let mut followup_deadline: Option<tokio::time::Instant> = None;
        let mut midturn_rx = self.midturn_rx.take();

        loop {
            let next_event = tokio::select! {
                biased;
                msg = async {
                    match midturn_rx.as_mut() {
                        Some(ch) => ch.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match msg {
                        Some(midturn_msg_id) => {
                            if let Some(id) = midturn_msg_id {
                                tracker.on_midturn_delivered(id);
                            }
                            if has_content && !text_buffer.trim().is_empty() {
                                self.deliver_final(&text_buffer, None).await;
                                text_buffer.clear();
                                has_content = false;
                            }
                        }
                        None => {
                            midturn_rx = None;
                        }
                    }
                    continue;
                }
                _ = async {
                    match self.turn_boundary.as_ref() {
                        Some(notify) => notify.notified().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if has_content && !text_buffer.trim().is_empty() {
                        self.deliver_final(&text_buffer, None).await;
                        text_buffer.clear();
                        has_content = false;
                    }
                    continue;
                }
                _ = async {
                    match followup_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.notify_stream_detached();
                    warn!(
                        plugin_id = %self.config.plugin_id,
                        chat_id = %self.config.chat_id,
                        queued_midturn = tracker.queued_len(),
                        "timed out waiting for queued mid-turn follow-up turn (weixin); exiting relay"
                    );
                    break;
                }
                ev = rx.recv() => ev,
            };

            match next_event {
                Ok(AgentStreamEvent::SegmentBreak) => {
                    if has_content && !text_buffer.trim().is_empty() {
                        self.deliver_final(&text_buffer, None).await;
                        text_buffer.clear();
                        has_content = false;
                    }
                }
                Ok(AgentStreamEvent::MessageLifecycle(data)) => {
                    tracker.on_lifecycle(&data.client_msg_id, data.phase);
                    match data.phase {
                        MessageLifecyclePhase::Started => {
                            awaiting_followup = false;
                            followup_deadline = None;
                            if has_content && !text_buffer.trim().is_empty() {
                                self.deliver_final(&text_buffer, None).await;
                                text_buffer.clear();
                                has_content = false;
                            }
                        }
                        MessageLifecyclePhase::Completed | MessageLifecyclePhase::Cancelled => {
                            if awaiting_followup && !tracker.has_pending() {
                                self.notify_stream_detached();
                                info!(
                                    plugin_id = %self.config.plugin_id,
                                    chat_id = %self.config.chat_id,
                                    "queued mid-turn messages resolved while awaiting follow-up (weixin); exiting relay"
                                );
                                break;
                            }
                        }
                        MessageLifecyclePhase::Queued => {}
                    }
                }
                Ok(AgentStreamEvent::Ask(payload)) => {
                    awaiting_followup = false;
                    followup_deadline = None;
                    if let Some(prompt) = format_ask_prompt(&payload)
                        && let Err(e) = self
                            .sender
                            .send_message(
                                &self.config.owner_user_id,
                                &self.config.plugin_id,
                                &self.config.chat_id,
                                ChannelMessageService::build_streaming_message(&prompt),
                            )
                            .await
                    {
                        warn!(error = %e, "failed to send the question prompt");
                    }
                }
                Ok(event) => match ChannelMessageService::process_stream_event(&event) {
                    Some(StreamAction::AppendText(chunk)) => {
                        awaiting_followup = false;
                        followup_deadline = None;
                        text_buffer.push_str(&chunk);
                        has_content = true;
                    }
                    Some(StreamAction::Thinking(_)) => {
                        awaiting_followup = false;
                        followup_deadline = None;
                    }
                    Some(StreamAction::ToolCall { .. }) if has_content && !text_buffer.trim().is_empty() => {
                        awaiting_followup = false;
                        followup_deadline = None;
                        if text_buffer.contains(crate::channel_send_protocol::CHANNEL_SEND_START)
                            && text_buffer.contains(crate::channel_send_protocol::CHANNEL_SEND_END)
                        {
                            self.deliver_final(&text_buffer, None).await;
                        } else {
                            let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                            let flush_msg = ChannelMessageService::build_streaming_message(&formatted);
                            if let Err(e) = self
                                .sender
                                .send_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    flush_msg,
                                )
                                .await
                            {
                                warn!(error = %e, "failed to send the partial reply");
                            }
                        }
                        text_buffer.clear();
                        has_content = false;
                    }
                    Some(StreamAction::ToolCall { .. }) => {
                        awaiting_followup = false;
                        followup_deadline = None;
                    }
                    Some(StreamAction::Finish) => {
                        // WeChat has no edit: deliver the final reply (and any
                        // protocol media) as new sends.
                        let delivered_len = text_buffer.len();
                        let stay_alive = tracker.on_turn_finished();
                        if !stay_alive {
                            self.notify_stream_detached();
                        }
                        if has_content {
                            self.deliver_final(&text_buffer, None).await;
                            text_buffer.clear();
                            has_content = false;
                        }
                        if stay_alive {
                            info!(
                                plugin_id = %self.config.plugin_id,
                                chat_id = %self.config.chat_id,
                                text_len = delivered_len,
                                queued_midturn = tracker.queued_len(),
                                "channel stream relay finished turn (weixin); staying alive for queued mid-turn follow-up"
                            );
                            awaiting_followup = true;
                            followup_deadline = Some(tokio::time::Instant::now() + self.followup_timeout);
                        } else {
                            info!(
                                plugin_id = %self.config.plugin_id,
                                chat_id = %self.config.chat_id,
                                text_len = delivered_len,
                                "channel stream relay finished (weixin)"
                            );
                            break;
                        }
                    }
                    Some(StreamAction::Error(msg)) => {
                        self.notify_stream_detached();
                        let error_msg = UnifiedOutgoingMessage {
                            message_type: OutgoingMessageType::Text,
                            text: Some(format!("\u{274c} {msg}")),
                            parse_mode: None,
                            buttons: None,
                            keyboard: None,
                            image_url: None,
                            file_url: None,
                            file_name: None,
                            media_actions: None,
                            reply_to_message_id: None,
                            silent: None,
                        };
                        if let Err(e) = self
                            .sender
                            .send_message(
                                &self.config.owner_user_id,
                                &self.config.plugin_id,
                                &self.config.chat_id,
                                error_msg,
                            )
                            .await
                        {
                            warn!(error = %e, "failed to send the error notice");
                        }
                        break;
                    }
                    None => {}
                },
                Err(broadcast::error::RecvError::Closed) => {
                    self.notify_stream_detached();
                    if has_content && !text_buffer.trim().is_empty() {
                        self.deliver_final(&text_buffer, None).await;
                    }
                    break;
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!(lagged = n, "channel stream relay lagged (weixin)");
                }
            }
        }

        debug!(
            plugin_id = %self.config.plugin_id,
            chat_id = %self.config.chat_id,
            "channel stream relay exited (weixin)"
        );
    }

    /// Standard relay for platforms that support edit (Telegram, Lark, DingTalk).
    async fn run_editable(mut self, mut rx: broadcast::Receiver<AgentStreamEvent>) {
        let throttle = Duration::from_millis(self.config.throttle_ms);

        let thinking_msg = ChannelMessageService::build_thinking_message();
        let thinking_msg_id = match self
            .sender
            .send_message(
                &self.config.owner_user_id,
                &self.config.plugin_id,
                &self.config.chat_id,
                thinking_msg,
            )
            .await
        {
            Ok(id) => id,
            Err(e) => {
                error!(error = %e, "failed to send thinking message");
                return;
            }
        };

        let mut active_msg_id = Some(thinking_msg_id);
        let mut text_buffer = String::new();
        let mut last_edit = Instant::now() - throttle;
        let mut has_content = false;
        let mut tracker = MidturnTracker::default();
        let mut awaiting_followup = false;
        let mut followup_deadline: Option<tokio::time::Instant> = None;
        let mut midturn_rx = self.midturn_rx.take();

        loop {
            let next_event = tokio::select! {
                biased;
                msg = async {
                    match midturn_rx.as_mut() {
                        Some(ch) => ch.recv().await,
                        None => std::future::pending().await,
                    }
                } => {
                    match msg {
                        Some(midturn_msg_id) => {
                            if let Some(id) = midturn_msg_id {
                                tracker.on_midturn_delivered(id);
                            }
                            self.seal_editable_segment(
                                &mut text_buffer,
                                &mut has_content,
                                &mut active_msg_id,
                                &mut last_edit,
                                throttle,
                            )
                            .await;
                        }
                        None => {
                            midturn_rx = None;
                        }
                    }
                    continue;
                }
                _ = async {
                    match self.turn_boundary.as_ref() {
                        Some(notify) => notify.notified().await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.seal_editable_segment(
                        &mut text_buffer,
                        &mut has_content,
                        &mut active_msg_id,
                        &mut last_edit,
                        throttle,
                    )
                    .await;
                    continue;
                }
                _ = async {
                    match followup_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending().await,
                    }
                } => {
                    self.notify_stream_detached();
                    warn!(
                        plugin_id = %self.config.plugin_id,
                        chat_id = %self.config.chat_id,
                        queued_midturn = tracker.queued_len(),
                        "timed out waiting for queued mid-turn follow-up turn; exiting relay"
                    );
                    break;
                }
                ev = rx.recv() => ev,
            };

            match next_event {
                Ok(AgentStreamEvent::SegmentBreak) => {
                    self.seal_editable_segment(
                        &mut text_buffer,
                        &mut has_content,
                        &mut active_msg_id,
                        &mut last_edit,
                        throttle,
                    )
                    .await;
                }
                Ok(AgentStreamEvent::MessageLifecycle(data)) => {
                    tracker.on_lifecycle(&data.client_msg_id, data.phase);
                    match data.phase {
                        MessageLifecyclePhase::Started => {
                            awaiting_followup = false;
                            followup_deadline = None;
                            self.seal_editable_segment(
                                &mut text_buffer,
                                &mut has_content,
                                &mut active_msg_id,
                                &mut last_edit,
                                throttle,
                            )
                            .await;
                        }
                        MessageLifecyclePhase::Completed | MessageLifecyclePhase::Cancelled => {
                            if awaiting_followup && !tracker.has_pending() {
                                self.notify_stream_detached();
                                info!(
                                    plugin_id = %self.config.plugin_id,
                                    chat_id = %self.config.chat_id,
                                    "queued mid-turn messages resolved while awaiting follow-up; exiting relay"
                                );
                                break;
                            }
                        }
                        MessageLifecyclePhase::Queued => {}
                    }
                }
                Ok(AgentStreamEvent::Ask(payload)) => {
                    awaiting_followup = false;
                    followup_deadline = None;
                    if let Some(prompt) = format_ask_prompt(&payload) {
                        let prompt_msg = ChannelMessageService::build_streaming_message(&prompt);
                        if has_content && !text_buffer.trim().is_empty() {
                            let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                            let text_msg = ChannelMessageService::build_streaming_message(&formatted);
                            match active_msg_id.take() {
                                Some(msg_id) => {
                                    if let Err(e) = self
                                        .sender
                                        .edit_message(
                                            &self.config.owner_user_id,
                                            &self.config.plugin_id,
                                            &self.config.chat_id,
                                            &msg_id,
                                            text_msg,
                                        )
                                        .await
                                    {
                                        warn!(error = %e, "failed to flush pre-ask text");
                                    }
                                }
                                None => {
                                    if let Err(e) = self
                                        .sender
                                        .send_message(
                                            &self.config.owner_user_id,
                                            &self.config.plugin_id,
                                            &self.config.chat_id,
                                            text_msg,
                                        )
                                        .await
                                    {
                                        warn!(error = %e, "failed to send pre-ask text");
                                    }
                                }
                            }
                            text_buffer.clear();
                            has_content = false;
                            if let Err(e) = self
                                .sender
                                .send_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    prompt_msg,
                                )
                                .await
                            {
                                warn!(error = %e, "failed to send the question prompt");
                            }
                        } else if let Some(msg_id) = active_msg_id.take() {
                            if let Err(e) = self
                                .sender
                                .edit_message(
                                    &self.config.owner_user_id,
                                    &self.config.plugin_id,
                                    &self.config.chat_id,
                                    &msg_id,
                                    prompt_msg.clone(),
                                )
                                .await
                            {
                                warn!(
                                    error = %e,
                                    "failed to edit placeholder with question prompt; falling back to send"
                                );
                                if let Err(send_err) = self
                                    .sender
                                    .send_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        prompt_msg,
                                    )
                                    .await
                                {
                                    warn!(error = %send_err, "failed to send the question prompt");
                                }
                            }
                        } else if let Err(e) = self
                            .sender
                            .send_message(
                                &self.config.owner_user_id,
                                &self.config.plugin_id,
                                &self.config.chat_id,
                                prompt_msg,
                            )
                            .await
                        {
                            warn!(error = %e, "failed to send the question prompt");
                        }
                        last_edit = Instant::now() - throttle;
                    }
                }
                Ok(event) => match ChannelMessageService::process_stream_event(&event) {
                    Some(StreamAction::AppendText(chunk)) => {
                        awaiting_followup = false;
                        followup_deadline = None;
                        text_buffer.push_str(&chunk);
                        has_content = true;
                        if last_edit.elapsed() >= throttle {
                            let formatted = format_text_for_platform(&text_buffer, self.config.platform);
                            let msg = ChannelMessageService::build_streaming_message(&formatted);
                            match active_msg_id.as_deref() {
                                Some(msg_id) => {
                                    let _ = self
                                        .sender
                                        .edit_message(
                                            &self.config.owner_user_id,
                                            &self.config.plugin_id,
                                            &self.config.chat_id,
                                            msg_id,
                                            msg,
                                        )
                                        .await;
                                }
                                None => {
                                    if let Ok(new_id) = self
                                        .sender
                                        .send_message(
                                            &self.config.owner_user_id,
                                            &self.config.plugin_id,
                                            &self.config.chat_id,
                                            msg,
                                        )
                                        .await
                                    {
                                        active_msg_id = Some(new_id);
                                    }
                                }
                            }
                            last_edit = Instant::now();
                        }
                    }
                    Some(StreamAction::Thinking(_)) => {
                        awaiting_followup = false;
                        followup_deadline = None;
                    }
                    Some(StreamAction::ToolCall { name, .. }) => {
                        awaiting_followup = false;
                        followup_deadline = None;
                        let msg = ChannelMessageService::build_streaming_message(&format!("\u{23f3} {name}..."));
                        match active_msg_id.as_deref() {
                            Some(msg_id) => {
                                let _ = self
                                    .sender
                                    .edit_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        msg_id,
                                        msg,
                                    )
                                    .await;
                            }
                            None => {
                                if let Ok(new_id) = self
                                    .sender
                                    .send_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        msg,
                                    )
                                    .await
                                {
                                    active_msg_id = Some(new_id);
                                }
                            }
                        }
                    }
                    Some(StreamAction::Finish) => {
                        let delivered_len = text_buffer.len();
                        let stay_alive = tracker.on_turn_finished();
                        if !stay_alive {
                            self.notify_stream_detached();
                        }
                        self.seal_editable_segment(
                            &mut text_buffer,
                            &mut has_content,
                            &mut active_msg_id,
                            &mut last_edit,
                            throttle,
                        )
                        .await;
                        if stay_alive {
                            info!(
                                plugin_id = %self.config.plugin_id,
                                chat_id = %self.config.chat_id,
                                text_len = delivered_len,
                                queued_midturn = tracker.queued_len(),
                                "channel stream relay finished turn; staying alive for queued mid-turn follow-up"
                            );
                            awaiting_followup = true;
                            followup_deadline = Some(tokio::time::Instant::now() + self.followup_timeout);
                        } else {
                            info!(
                                plugin_id = %self.config.plugin_id,
                                chat_id = %self.config.chat_id,
                                text_len = delivered_len,
                                "channel stream relay finished"
                            );
                            break;
                        }
                    }
                    Some(StreamAction::Error(msg)) => {
                        self.notify_stream_detached();
                        let error_msg = UnifiedOutgoingMessage {
                            message_type: OutgoingMessageType::Text,
                            text: Some(format!("\u{274c} {msg}")),
                            parse_mode: None,
                            buttons: None,
                            keyboard: None,
                            image_url: None,
                            file_url: None,
                            file_name: None,
                            media_actions: None,
                            reply_to_message_id: None,
                            silent: None,
                        };
                        match active_msg_id.as_deref() {
                            Some(msg_id) => {
                                let _ = self
                                    .sender
                                    .edit_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        msg_id,
                                        error_msg,
                                    )
                                    .await;
                            }
                            None => {
                                let _ = self
                                    .sender
                                    .send_message(
                                        &self.config.owner_user_id,
                                        &self.config.plugin_id,
                                        &self.config.chat_id,
                                        error_msg,
                                    )
                                    .await;
                            }
                        }
                        break;
                    }
                    None => {}
                },
                Err(broadcast::error::RecvError::Closed) => {
                    self.notify_stream_detached();
                    warn!("channel stream relay: broadcast closed without terminal event");
                    self.send_final_edit(&text_buffer, has_content, active_msg_id.as_deref())
                        .await;
                    break;
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!(lagged = n, "channel stream relay lagged");
                }
            }
        }

        debug!(
            plugin_id = %self.config.plugin_id,
            chat_id = %self.config.chat_id,
            "channel stream relay exited"
        );
    }

    /// Seal the current editable message so subsequent stream output opens a
    /// fresh message below any mid-turn user message or segment boundary.
    ///
    /// When no assistant text has been accumulated yet (for example, the
    /// initial `MessageLifecycle::Started` echo emitted at the start of a
    /// turn, or a boundary arriving before any visible output), keep the
    /// existing `active_msg_id` so the upcoming reply edits the `⏳ Thinking...`
    /// placeholder in place instead of stranding it as an orphaned card.
    async fn seal_editable_segment(
        &self,
        text_buffer: &mut String,
        has_content: &mut bool,
        active_msg_id: &mut Option<String>,
        last_edit: &mut Instant,
        throttle: Duration,
    ) {
        if *has_content && !text_buffer.trim().is_empty() {
            self.deliver_final(text_buffer, active_msg_id.take().as_deref()).await;
            text_buffer.clear();
            *has_content = false;
            *last_edit = Instant::now() - throttle;
        }
    }

    async fn send_final_edit(&self, text_buffer: &str, has_content: bool, msg_id: Option<&str>) {
        if !has_content {
            return;
        }
        // Edit the streaming placeholder into the final reply text (or send a
        // fresh message if the placeholder was consumed by an Ask prompt or
        // sealed at a turn boundary), then
        // send any `[AIONUI_CHANNEL_SEND]` media as follow-up messages.
        self.deliver_final(text_buffer, msg_id).await;
    }
}

/// Format an `AgentStreamEvent::Ask` payload into a plain-text prompt shared
/// across all IM platforms (WeChat, Lark, Telegram, DingTalk, etc.).
pub(crate) fn format_ask_prompt(payload: &serde_json::Value) -> Option<String> {
    let questions = payload["questions"].as_array()?;
    let prompt = if questions.len() == 1 {
        let q = &questions[0];
        let labels: Vec<_> = q["options"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|o| o["label"].as_str())
            .collect();
        format!(
            "{}\n{}\n请直接回复你的选择或要求。",
            q["question"].as_str().unwrap_or("请选择处理方式"),
            labels.join(" / ")
        )
    } else {
        "请在 Studio 中提交这一组问题，再继续对话。".to_owned()
    };
    Some(prompt)
}

/// Extra directories allowed for `[AIONUI_CHANNEL_SEND]` media beyond the
/// conversation's own workspace.
///
/// Honors `AIONUI_FS_ROOT` (e.g. `/agent_hub` in container deployments) so
/// files saved into the user's shared document root can be delivered back to
/// IM channels without widening the allowlist to internal data directories.
fn default_media_allowed_roots() -> Vec<std::path::PathBuf> {
    allowed_roots_from_fs_root(std::env::var("AIONUI_FS_ROOT").ok().as_deref())
}

fn allowed_roots_from_fs_root(fs_root: Option<&str>) -> Vec<std::path::PathBuf> {
    fs_root
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(|path| vec![std::path::PathBuf::from(path)])
        .unwrap_or_default()
}

/// WeChat / WeCom channels cannot edit messages in place — each reply must be
/// a new send. The relay uses this predicate to flush pending assistant text
/// before rendering silent/non-text events (tool calls etc.) to avoid either
/// overwriting it with a tool-status indicator or deferring it until Finish.
fn is_weixin_platform(platform: PluginType) -> bool {
    matches!(platform, PluginType::Weixin)
}

/// Human-facing notice for a channel-send action we refused to deliver.
fn format_rejection_notice(rejection: &crate::channel_send_protocol::RejectedChannelMedia) -> String {
    use crate::channel_send_protocol::ChannelMediaRejectReason;

    let name = rejection
        .file_name
        .clone()
        .or_else(|| {
            std::path::Path::new(&rejection.path)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| rejection.path.clone());

    match rejection.reason {
        ChannelMediaRejectReason::OutsideAllowed => {
            format!("\u{26a0}\u{fe0f} Couldn't send {name}: the file is outside the allowed send directories.")
        }
        ChannelMediaRejectReason::TooLarge => format!("\u{26a0}\u{fe0f} Couldn't send {name}: the file is too large."),
        ChannelMediaRejectReason::NotFound => format!("\u{26a0}\u{fe0f} Couldn't send {name}: the file was not found."),
        ChannelMediaRejectReason::NotFile => {
            format!("\u{26a0}\u{fe0f} Couldn't send {name}: it is not a regular file.")
        }
        ChannelMediaRejectReason::WorkspaceUnavailable => {
            format!("\u{26a0}\u{fe0f} Couldn't send {name}: no workspace is available for relative paths.")
        }
    }
}

/// Build an outgoing image/file message for a resolved media action.
///
/// The plugin reads the local path from `file_url` / `image_url`; the caption
/// (when present) travels in `text`.
fn build_media_message(media: &crate::channel_send_protocol::ResolvedChannelMedia) -> UnifiedOutgoingMessage {
    use crate::channel_send_protocol::ChannelMediaKind;

    let path = media.path.to_string_lossy().into_owned();
    let (message_type, image_url, file_url) = match media.kind {
        ChannelMediaKind::Image => (OutgoingMessageType::Image, Some(path), None),
        ChannelMediaKind::File => (OutgoingMessageType::File, None, Some(path)),
    };

    UnifiedOutgoingMessage {
        message_type,
        text: media.caption.clone(),
        parse_mode: None,
        buttons: None,
        keyboard: None,
        image_url,
        file_url,
        file_name: Some(media.file_name.clone()),
        media_actions: None,
        reply_to_message_id: None,
        silent: None,
    }
}

// ── Test helpers (pub so integration tests can use them) ─────────

/// Records send/edit calls for test assertions.
pub struct MessageRecorder {
    sends: std::sync::Mutex<Vec<UnifiedOutgoingMessage>>,
    edits: std::sync::Mutex<Vec<UnifiedOutgoingMessage>>,
}

impl MessageRecorder {
    pub fn new() -> Self {
        Self {
            sends: std::sync::Mutex::new(Vec::new()),
            edits: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub fn take_sends(&self) -> Vec<UnifiedOutgoingMessage> {
        std::mem::take(&mut self.sends.lock().unwrap())
    }

    pub fn take_edits(&self) -> Vec<UnifiedOutgoingMessage> {
        std::mem::take(&mut self.edits.lock().unwrap())
    }
}

impl Default for MessageRecorder {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ChannelSender for MessageRecorder {
    async fn send_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<String, ChannelError> {
        self.sends.lock().unwrap().push(message);
        Ok("msg-1".into())
    }

    async fn edit_message(
        &self,
        _owner_user_id: &str,
        _plugin_id: &str,
        _chat_id: &str,
        _message_id: &str,
        message: UnifiedOutgoingMessage,
    ) -> Result<(), ChannelError> {
        self.edits.lock().unwrap().push(message);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel_send_protocol::{
        ChannelMediaKind, ChannelMediaRejectReason, ChannelMediaRequest, resolve_channel_send_media,
    };

    #[test]
    fn allowed_roots_from_fs_root_parses_non_empty_path() {
        assert!(allowed_roots_from_fs_root(None).is_empty());
        assert!(allowed_roots_from_fs_root(Some("   ")).is_empty());
        assert_eq!(
            allowed_roots_from_fs_root(Some(" /agent_hub ")),
            vec![std::path::PathBuf::from("/agent_hub")]
        );
    }

    #[test]
    fn fs_root_allows_shared_files_while_blocking_outside_and_traversal() {
        let base = std::env::temp_dir().join(format!(
            "aionui-fs-root-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let workspace = base.join("conversations").join("claude-temp-1");
        let fs_root = base.join("agent_hub");
        let shared_dir = fs_root.join("studio 原版");
        let outside_dir = base.join("data");
        std::fs::create_dir_all(&workspace).unwrap();
        std::fs::create_dir_all(&shared_dir).unwrap();
        std::fs::create_dir_all(&outside_dir).unwrap();

        let shared_file = shared_dir.join("report.docx");
        let secret_file = outside_dir.join("aionui-backend.db");
        std::fs::write(&shared_file, b"docx").unwrap();
        std::fs::write(&secret_file, b"db").unwrap();

        let extra_roots = allowed_roots_from_fs_root(Some(fs_root.to_str().unwrap()));
        let traversal_path = shared_dir.join("..").join("..").join("data").join("aionui-backend.db");

        let (accepted, rejected) = resolve_channel_send_media(
            vec![
                ChannelMediaRequest {
                    kind: ChannelMediaKind::File,
                    path: shared_file.to_string_lossy().into_owned(),
                    file_name: Some("report.docx".into()),
                    caption: None,
                },
                ChannelMediaRequest {
                    kind: ChannelMediaKind::File,
                    path: secret_file.to_string_lossy().into_owned(),
                    file_name: Some("aionui-backend.db".into()),
                    caption: None,
                },
                ChannelMediaRequest {
                    kind: ChannelMediaKind::File,
                    path: traversal_path.to_string_lossy().into_owned(),
                    file_name: Some("escape.db".into()),
                    caption: None,
                },
            ],
            Some(workspace.as_path()),
            &extra_roots,
        );

        assert_eq!(accepted.len(), 1);
        assert_eq!(accepted[0].file_name, "report.docx");
        assert_eq!(rejected.len(), 2);
        assert_eq!(rejected[0].reason, ChannelMediaRejectReason::OutsideAllowed);
        assert_eq!(rejected[1].reason, ChannelMediaRejectReason::OutsideAllowed);

        std::fs::remove_dir_all(&base).ok();
    }
}
