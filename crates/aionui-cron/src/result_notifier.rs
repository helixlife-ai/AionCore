//! Pushes cron results to the external chat a conversation belongs to.
//!
//! A cron turn has no inbound channel message, so nothing relays its reply to
//! the IM platform. The executor reports the finished turn through
//! [`CronResultNotifier`], which the app layer implements on the channel stack.

use aionui_common::TimestampMs;
use aionui_db::models::MessageRow;
use aionui_db::{DbError, IConversationRepository, MessagePageCursor, MessagePageDirection, MessagePageParams};
use async_trait::async_trait;

/// Line the agent appends when a run produced nothing worth a push.
///
/// It stays in the stored reply, so it is written to read naturally in the app.
pub const NO_PUSH_MARKER: &str = "[无新进展，本次不推送到手机]";

const REPLY_PAGE_SIZE: u32 = 100;
const REPLY_MAX_PAGES: usize = 20;

/// Outbound port for delivering cron results to an external chat.
#[async_trait]
pub trait CronResultNotifier: Send + Sync {
    /// Whether the conversation is bound to a reachable external chat.
    async fn has_target(&self, user_id: &str, conversation_id: &str) -> bool;

    /// Deliver a result. Failures are the implementation's to log: a run that
    /// already finished must not turn into an error because a push failed.
    async fn notify(&self, user_id: &str, conversation_id: &str, text: &str);
}

/// Extend a cron prompt with the push rules for channel-bound conversations.
pub(crate) fn append_push_rules(prompt: &str) -> String {
    format!(
        "{prompt}\n\n[Channel Delivery]\nThis conversation belongs to a messaging app. Your reply to this run is pushed to the user's phone automatically.\n1. Reply normally when the task produced a result, finished, failed, or needs the user to act. Also reply normally when the task itself asks for a message on every run (for example a reminder or a daily report).\n2. Only when this run was a routine check and nothing changed (for example the monitored work is still running), end your reply with this exact line so the user is not interrupted:\n{NO_PUSH_MARKER}\n3. Never write that line together with a completion, a failure, or a question for the user.\n[/Channel Delivery]"
    )
}

pub(crate) fn failure_notice(job_name: &str, message: &str) -> String {
    format!("\u{274c} 定时任务「{job_name}」执行失败：{message}")
}

/// Decide what to push from the reply segments of one turn.
///
/// Only the closing segment can silence the run: the marker appearing earlier
/// means the agent went on to do more work after a first check.
pub(crate) fn pushable_reply(segments: &[String]) -> Option<String> {
    if segments
        .last()
        .is_some_and(|last| last.trim_end().ends_with(NO_PUSH_MARKER))
    {
        return None;
    }
    let text = segments
        .iter()
        .map(|segment| segment.replace(NO_PUSH_MARKER, "").trim().to_owned())
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    (!text.is_empty()).then_some(text)
}

/// Load the visible assistant text written since `started_at`, oldest first.
pub(crate) async fn load_reply_segments(
    repo: &dyn IConversationRepository,
    user_id: &str,
    conversation_id: &str,
    started_at: TimestampMs,
) -> Result<Vec<String>, DbError> {
    let mut direction = MessagePageDirection::InitialLatest;
    let mut pages: Vec<Vec<String>> = Vec::new();

    for _ in 0..REPLY_MAX_PAGES {
        let page = repo
            .list_messages_page(
                user_id,
                conversation_id,
                &MessagePageParams {
                    limit: REPLY_PAGE_SIZE,
                    direction,
                },
            )
            .await?;
        pages.push(
            page.items
                .iter()
                .filter(|row| row.created_at >= started_at)
                .filter_map(assistant_text)
                .collect(),
        );
        match page.items.first() {
            Some(oldest) if page.items.len() >= REPLY_PAGE_SIZE as usize && oldest.created_at >= started_at => {
                direction = MessagePageDirection::Before {
                    cursor: MessagePageCursor::from(oldest),
                };
            }
            _ => break,
        }
    }

    Ok(pages.into_iter().rev().flatten().collect())
}

fn assistant_text(row: &MessageRow) -> Option<String> {
    if row.hidden || row.r#type != "text" || row.position.as_deref() != Some("left") {
        return None;
    }
    serde_json::from_str::<serde_json::Value>(&row.content)
        .ok()?
        .get("content")?
        .as_str()
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segments(items: &[&str]) -> Vec<String> {
        items.iter().map(|item| (*item).to_owned()).collect()
    }

    #[test]
    fn joins_every_segment_of_a_finished_run() {
        assert_eq!(
            pushable_reply(&segments(&["任务已完成", "  ", "已清除轮询"])).as_deref(),
            Some("任务已完成\n\n已清除轮询")
        );
    }

    #[test]
    fn marker_on_the_closing_line_silences_the_run() {
        let reply = format!("仍在运行，进度 0%\n\n{NO_PUSH_MARKER}\n");
        assert_eq!(pushable_reply(&segments(&["检查中", &reply])), None);
    }

    #[test]
    fn marker_before_later_output_does_not_hide_the_result() {
        let first = format!("仍在运行\n{NO_PUSH_MARKER}");
        assert_eq!(
            pushable_reply(&segments(&[&first, "任务已完成"])).as_deref(),
            Some("仍在运行\n\n任务已完成")
        );
    }

    #[test]
    fn empty_reply_is_not_pushed() {
        assert_eq!(pushable_reply(&[]), None);
        assert_eq!(pushable_reply(&segments(&[" \n"])), None);
    }

    #[test]
    fn push_rules_keep_the_original_prompt_and_name_the_marker() {
        let prompt = append_push_rules("check the task");
        assert!(prompt.starts_with("check the task\n\n"));
        assert!(prompt.contains(NO_PUSH_MARKER));
    }
}
