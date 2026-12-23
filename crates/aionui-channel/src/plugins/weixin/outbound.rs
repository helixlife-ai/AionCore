//! Outbound delivery for the WeChat (iLink) platform.
//!
//! The iLink API only accepts bot-initiated sends once the peer session is
//! ready; until then it reports a terminal error. A reply that hits that
//! error is parked in a per-chat queue and flushed when the peer messages
//! the bot again.

use std::collections::VecDeque;

use dashmap::DashMap;
use tracing::warn;

use crate::error::ChannelError;
use crate::types::UnifiedOutgoingMessage;

use super::api::WeixinApi;

/// Maximum number of outbound operations kept per chat while the peer session
/// refuses to accept them.
///
/// Each file with a caption uses two operations (caption text + media upload),
/// so 128 accommodates up to 64 captioned files without silently dropping early
/// files during a large batch transfer.
pub(super) const PENDING_OUTBOUND_MAX: usize = 128;

/// The operations that did not reach the peer, plus the failure that stopped
/// them.
pub(super) type DeliveryFailure = (ChannelError, Vec<PendingSend>);

/// One outbound operation that still has to reach the peer.
///
/// WeChat sends a caption and its media as two separate messages, so a
/// partially delivered reply has to be tracked per operation: re-sending a
/// caption that already landed would look like a duplicate message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum PendingSend {
    /// A plain text message.
    Text(String),
    /// A media file that is uploaded from disk before it is sent.
    Media { path: String, file_name: String },
}

/// Split an outgoing message into the platform operations it needs.
pub(super) fn plan_outbound(message: &UnifiedOutgoingMessage) -> Result<Vec<PendingSend>, ChannelError> {
    let media_path: Option<&str> = match message.message_type {
        crate::types::OutgoingMessageType::Image => {
            let path = message
                .image_url
                .as_deref()
                .or(message.file_url.as_deref())
                .ok_or_else(|| ChannelError::MessageSendFailed("WeChat image message has no path".into()))?;
            Some(path)
        }
        crate::types::OutgoingMessageType::File => {
            let path = message
                .file_url
                .as_deref()
                .ok_or_else(|| ChannelError::MessageSendFailed("WeChat file message has no path".into()))?;
            Some(path)
        }
        _ => None,
    };

    let Some(path) = media_path else {
        return Ok(vec![PendingSend::Text(
            message.text.as_deref().unwrap_or("").to_owned(),
        )]);
    };

    let file_name = message.file_name.clone().unwrap_or_else(|| file_name_from_path(path));
    let mut plan = Vec::new();
    // The caption goes first so the media lands as the last bubble.
    if let Some(caption) = message.text.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
        plan.push(PendingSend::Text(caption.to_owned()));
    }
    plan.push(PendingSend::Media {
        path: path.to_owned(),
        file_name,
    });
    Ok(plan)
}

/// Deliver one outbound operation through the iLink API.
pub(super) async fn deliver_pending_send(
    api: &WeixinApi,
    chat_id: &str,
    send: &PendingSend,
    context_token: Option<&str>,
) -> Result<(), ChannelError> {
    match send {
        PendingSend::Text(text) => api.send_message(chat_id, text, context_token).await,
        PendingSend::Media { path, file_name } => api.send_media_file(chat_id, path, file_name, context_token).await,
    }
}

/// Deliver an outbound plan, stopping at the first failure.
///
/// On failure the operations that did not go out are returned, so the caller
/// can park exactly the part the peer did not receive.
pub(super) async fn deliver_plan(
    api: &WeixinApi,
    chat_id: &str,
    plan: Vec<PendingSend>,
    context_token: Option<&str>,
) -> Result<(), DeliveryFailure> {
    let mut remaining: VecDeque<PendingSend> = plan.into();
    while let Some(send) = remaining.pop_front() {
        if let Err(e) = deliver_pending_send(api, chat_id, &send, context_token).await {
            let mut failed = vec![send];
            failed.extend(remaining);
            return Err((e, failed));
        }
    }
    Ok(())
}

/// Park a message that the peer session refused to accept.
///
/// The queue is bounded: once it is full the oldest entry is dropped so a
/// long outage cannot grow the process memory without limit.
pub(super) fn queue_outbound(pending: &DashMap<String, Vec<PendingSend>>, chat_id: &str, sends: Vec<PendingSend>) {
    let mut entry = pending.entry(chat_id.to_owned()).or_default();
    entry.extend(sends);
    if entry.len() > PENDING_OUTBOUND_MAX {
        let excess = entry.len() - PENDING_OUTBOUND_MAX;
        entry.drain(0..excess);
    }
}

/// Deliver every message queued for `chat_id`, re-queueing the failures.
///
/// The iLink API only accepts bot-initiated sends once the peer session is
/// ready again, and an inbound message is the signal that it is. Returns the
/// number of messages delivered.
pub(super) async fn flush_pending_outbound<F, Fut>(
    pending: &DashMap<String, Vec<PendingSend>>,
    chat_id: &str,
    mut deliver: F,
) -> usize
where
    F: FnMut(PendingSend) -> Fut,
    Fut: std::future::Future<Output = Result<(), ChannelError>>,
{
    let Some((_, queued)) = pending.remove(chat_id) else {
        return 0;
    };
    let mut queue: VecDeque<PendingSend> = queued.into();
    let mut failed: Vec<PendingSend> = Vec::new();
    let mut delivered = 0usize;
    while let Some(send) = queue.pop_front() {
        match deliver(send.clone()).await {
            Ok(()) => delivered += 1,
            Err(e) => {
                warn!(error = %e, "queued WeChat message could not be delivered");
                // The session is not ready again: keep this operation and
                // everything behind it queued.
                failed.push(send);
                failed.extend(queue);
                break;
            }
        }
    }
    if !failed.is_empty() {
        // Prepend remaining failed sends ahead of any new sends that arrived
        // while this flush was awaiting I/O, preserving delivery order.
        let mut entry = pending.entry(chat_id.to_owned()).or_default();
        let newly_queued = std::mem::take(&mut *entry);
        entry.extend(failed);
        entry.extend(newly_queued);
        if entry.len() > PENDING_OUTBOUND_MAX {
            let excess = entry.len() - PENDING_OUTBOUND_MAX;
            entry.drain(0..excess);
        }
    }
    delivered
}

fn file_name_from_path(path: &str) -> String {
    std::path::Path::new(path)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_outgoing(message_type: crate::types::OutgoingMessageType) -> UnifiedOutgoingMessage {
        UnifiedOutgoingMessage {
            message_type,
            text: None,
            parse_mode: None,
            buttons: None,
            keyboard: None,
            image_url: None,
            file_url: None,
            file_name: None,
            media_actions: None,
            reply_to_message_id: None,
            silent: None,
        }
    }

    // -- pending outbound queue -------------------------------------------------

    #[test]
    fn plan_outbound_returns_the_text_of_a_plain_message() {
        let mut message = make_outgoing(crate::types::OutgoingMessageType::Text);
        message.text = Some("hello".into());
        let plan = plan_outbound(&message).expect("a text message is always deliverable");
        assert_eq!(plan, vec![PendingSend::Text("hello".into())]);
    }

    #[test]
    fn plan_outbound_splits_a_media_message_into_caption_and_file() {
        let mut message = make_outgoing(crate::types::OutgoingMessageType::File);
        message.text = Some("网络对比测试报告".into());
        message.file_url = Some("/tmp/report.pdf".into());
        message.file_name = Some("report.pdf".into());

        let plan = plan_outbound(&message).expect("the file path is present");
        assert_eq!(
            plan,
            vec![
                PendingSend::Text("网络对比测试报告".into()),
                PendingSend::Media {
                    path: "/tmp/report.pdf".into(),
                    file_name: "report.pdf".into(),
                },
            ]
        );
    }

    #[test]
    fn plan_outbound_keeps_a_media_message_without_caption_to_one_operation() {
        let mut message = make_outgoing(crate::types::OutgoingMessageType::Image);
        message.image_url = Some("/tmp/chart.png".into());

        let plan = plan_outbound(&message).expect("the image path is present");
        assert_eq!(plan.len(), 1);
        assert_eq!(
            plan[0],
            PendingSend::Media {
                path: "/tmp/chart.png".into(),
                file_name: "chart.png".into(),
            }
        );
    }

    #[test]
    fn plan_outbound_rejects_a_media_message_without_path() {
        let message = make_outgoing(crate::types::OutgoingMessageType::File);
        assert!(plan_outbound(&message).is_err());
    }

    #[test]
    fn queue_outbound_keeps_the_queue_bounded() {
        let pending: DashMap<String, Vec<PendingSend>> = DashMap::new();
        for i in 0..(PENDING_OUTBOUND_MAX + 3) {
            queue_outbound(&pending, "chat", vec![PendingSend::Text(format!("m{i}"))]);
        }
        let queued = pending.get("chat").expect("the queue exists");
        assert_eq!(queued.len(), PENDING_OUTBOUND_MAX);
        // The oldest entries are dropped first.
        assert_eq!(queued[0], PendingSend::Text("m3".into()));
    }

    #[tokio::test]
    async fn flush_pending_outbound_delivers_and_requeues_the_failures() {
        let pending: DashMap<String, Vec<PendingSend>> = DashMap::new();
        queue_outbound(&pending, "chat", vec![PendingSend::Text("first".into())]);
        queue_outbound(&pending, "chat", vec![PendingSend::Text("second".into())]);

        let delivered = flush_pending_outbound(&pending, "chat", |send| async move {
            if send == PendingSend::Text("second".into()) {
                Err(ChannelError::MessageSendFailed("boom".into()))
            } else {
                Ok(())
            }
        })
        .await;

        assert_eq!(delivered, 1);
        let queued = pending.get("chat").expect("the failed message stays queued");
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0], PendingSend::Text("second".into()));
    }

    #[tokio::test]
    async fn flush_pending_outbound_keeps_everything_behind_a_failure() {
        let pending: DashMap<String, Vec<PendingSend>> = DashMap::new();
        queue_outbound(
            &pending,
            "chat",
            vec![
                PendingSend::Text("caption".into()),
                PendingSend::Media {
                    path: "/tmp/report.pdf".into(),
                    file_name: "report.pdf".into(),
                },
            ],
        );

        let delivered = flush_pending_outbound(&pending, "chat", |_send| async {
            Err::<(), ChannelError>(ChannelError::PeerSessionNotReady("not ready".into()))
        })
        .await;

        assert_eq!(delivered, 0);
        let queued = pending.get("chat").expect("the whole plan stays queued");
        assert_eq!(queued.len(), 2);
    }

    #[tokio::test]
    async fn flush_pending_outbound_does_nothing_without_queued_messages() {
        let pending: DashMap<String, Vec<PendingSend>> = DashMap::new();
        let delivered = flush_pending_outbound(&pending, "chat", |_message| async { Ok::<(), ChannelError>(()) }).await;
        assert_eq!(delivered, 0);
    }

    #[test]
    fn queue_outbound_holds_large_multi_file_batch_without_dropping() {
        let pending: DashMap<String, Vec<PendingSend>> = DashMap::new();
        // 25 captioned files = 50 operations; none should be dropped.
        for i in 0..25 {
            queue_outbound(
                &pending,
                "chat",
                vec![
                    PendingSend::Text(format!("caption-{i}")),
                    PendingSend::Media {
                        path: format!("/tmp/file-{i}.docx"),
                        file_name: format!("file-{i}.docx"),
                    },
                ],
            );
        }
        let queued = pending.get("chat").expect("the queue exists");
        assert_eq!(queued.len(), 50);
        assert_eq!(queued[0], PendingSend::Text("caption-0".into()));
    }

    #[tokio::test]
    async fn flush_pending_outbound_preserves_items_queued_during_flush() {
        let pending: DashMap<String, Vec<PendingSend>> = DashMap::new();
        queue_outbound(&pending, "chat", vec![PendingSend::Text("first".into())]);

        let delivered = flush_pending_outbound(&pending, "chat", |_send| {
            // Simulate another send arriving while the flush is in flight.
            queue_outbound(&pending, "chat", vec![PendingSend::Text("arrived-later".into())]);
            async { Err::<(), ChannelError>(ChannelError::PeerSessionNotReady("not ready".into())) }
        })
        .await;

        assert_eq!(delivered, 0);
        let queued = pending.get("chat").expect("both old and new items stay queued");
        assert_eq!(
            queued.as_slice(),
            &[
                PendingSend::Text("first".into()),
                PendingSend::Text("arrived-later".into()),
            ]
        );
    }
}
