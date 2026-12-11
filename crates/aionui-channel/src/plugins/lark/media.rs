//! Media transfer for the Lark (Feishu) platform.
//!
//! Covers both directions: downloading inbound message resources (images and
//! files attached to a message) into the managed inbound directory, and
//! uploading a local file the agent asked to send back to the chat.

use crate::constants::LARK_MESSAGE_LIMIT;
use crate::error::ChannelError;
use crate::types::UnifiedAttachment;

use super::api::LarkApi;
use super::plugin::truncate_message;
use super::types::build_interactive_card;

/// Pick the Lark file-upload `file_type` from a file name.
///
/// Lark only accepts `opus`/`mp4`/`pdf`/`doc`/`xls`/`ppt`/`stream`; everything
/// else (including `.docx`/`.xlsx`/`.pptx`/`.zip`) maps to `stream`.
pub(super) fn lark_file_type(file_name: &str) -> &'static str {
    let lower = file_name.to_ascii_lowercase();
    let ext = lower.rsplit('.').next().unwrap_or("");
    match ext {
        "opus" => "opus",
        "mp4" => "mp4",
        "pdf" => "pdf",
        "doc" => "doc",
        "xls" => "xls",
        "ppt" => "ppt",
        _ => "stream",
    }
}

/// Read a local file the agent asked to send, with a size guard.
pub(super) async fn read_media_file(path: &str) -> Result<Vec<u8>, ChannelError> {
    let meta = tokio::fs::metadata(path)
        .await
        .map_err(|e| ChannelError::MessageSendFailed(format!("send file {path} not readable: {e}")))?;
    if !meta.is_file() {
        return Err(ChannelError::MessageSendFailed(format!(
            "send path {path} is not a file"
        )));
    }
    if meta.len() > crate::channel_send_protocol::MAX_MEDIA_BYTES {
        return Err(ChannelError::MessageSendFailed(format!(
            "send file {path} is too large"
        )));
    }
    tokio::fs::read(path)
        .await
        .map_err(|e| ChannelError::MessageSendFailed(format!("send file {path} read failed: {e}")))
}

#[derive(Debug, Clone)]
pub(super) struct AttachmentFailure {
    /// Best-known name of the file, for the notice and the agent note.
    pub(super) file_name: String,
    /// Raw platform error, used to classify the failure.
    pub(super) detail: String,
}

/// Build the user-facing notice for attachments that failed to download.
///
/// A missing Lark scope is not the user's fault and re-sending the file
/// cannot fix it, so the notice names the scope instead of asking for a retry.
pub(super) fn build_download_failure_notice(api: &LarkApi, failures: &[AttachmentFailure]) -> String {
    let scope_failure = failures
        .iter()
        .find(|failure| super::api::is_scope_denied(&failure.detail));
    if let Some(failure) = scope_failure {
        let scopes = super::api::required_scopes(&failure.detail);
        let scope_list = if scopes.is_empty() {
            "消息读取权限".to_owned()
        } else {
            scopes.join(" / ")
        };
        let url = super::api::grant_url(&failure.detail)
            .unwrap_or_else(|| format!("https://open.feishu.cn/app/{}/auth", api.app_id()));
        return format!(
            "附件下载失败：飞书应用尚未开通所需的消息读取权限（{scope_list}），重新发送文件也无法解决。\n请在飞书开放平台开通上述权限后再发送：\n{url}"
        );
    }
    "附件下载失败，请重新发送文件。".to_owned()
}

/// Tell the agent that an attachment never arrived.
///
/// Without this the agent answers the caption from earlier context — the
/// symptom being a reply about a *previous* file instead of this one.
pub(super) fn annotate_failed_attachments(text: String, failures: &[AttachmentFailure]) -> String {
    let names = failures
        .iter()
        .map(|failure| failure.file_name.as_str())
        .collect::<Vec<_>>()
        .join("、");
    let reasons = failures
        .iter()
        .map(|failure| {
            if super::api::is_scope_denied(&failure.detail) {
                "飞书应用缺少消息读取权限".to_owned()
            } else {
                failure.detail.chars().take(120).collect()
            }
        })
        .collect::<Vec<_>>()
        .join("；");
    let note =
        format!("[附件下载失败：{names}（{reasons}）。请勿猜测该附件内容；若用户询问该附件，请说明下载失败及原因。]");
    if text.trim().is_empty() {
        note
    } else {
        format!("{text}\n{note}")
    }
}

/// Download an inbound Lark resource into the managed inbound directory.
///
/// Returns the absolute path of the written file. The directory is
/// `<tmp>/aionui/channel-inbound/<message_id>/<file_key>`; the agent reads it
/// through its own filesystem tools.
pub(super) async fn download_lark_attachment(
    api: &LarkApi,
    message_id: &str,
    file_key: &str,
    resource_type: &str,
    attachment: &UnifiedAttachment,
) -> Result<String, ChannelError> {
    let bytes = api
        .download_message_resource(message_id, file_key, resource_type)
        .await?;
    if bytes.len() as u64 > crate::channel_send_protocol::MAX_MEDIA_BYTES {
        return Err(ChannelError::PlatformApi(format!(
            "inbound attachment {file_key} is too large ({} bytes)",
            bytes.len()
        )));
    }

    let dir = std::env::temp_dir()
        .join("aionui")
        .join("channel-inbound")
        .join(sanitize_path_segment(message_id));
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| ChannelError::PlatformApi(format!("inbound dir create failed: {e}")))?;

    let file_name = attachment
        .file_name
        .clone()
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| sanitize_path_segment(file_key));
    let path = dir.join(sanitize_path_segment(&file_name));
    tokio::fs::write(&path, &bytes)
        .await
        .map_err(|e| ChannelError::PlatformApi(format!("inbound file write failed: {e}")))?;

    Ok(path.to_string_lossy().into_owned())
}

/// Reduce an arbitrary id/file name to a safe single path segment.
pub(super) fn sanitize_path_segment(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '\0' => '_',
            other => other,
        })
        .collect();
    let trimmed = cleaned.trim().trim_matches('.').to_owned();
    if trimmed.is_empty() { "file".to_owned() } else { trimmed }
}

/// Upload and send a local image as a Lark image message.
pub(super) async fn send_local_image(
    api: &LarkApi,
    chat_id: &str,
    path: &str,
    caption: Option<&str>,
) -> Result<String, ChannelError> {
    let data = read_media_file(path).await?;
    let file_name = std::path::Path::new(path)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "image.png".to_owned());
    let image_key = api.upload_image(&file_name, data).await?;
    let sent = api
        .send_raw_message(chat_id, "image", serde_json::json!({ "image_key": image_key }))
        .await?;
    if let Some(caption) = caption.map(str::trim).filter(|c| !c.is_empty()) {
        let card_content = build_interactive_card(&truncate_message(caption, LARK_MESSAGE_LIMIT), None);
        let _ = api.send_card(chat_id, &card_content).await;
    }
    Ok(sent.message_id)
}

/// Upload and send a local file as a Lark file message.
pub(super) async fn send_local_file(
    api: &LarkApi,
    chat_id: &str,
    path: &str,
    file_name: Option<&str>,
    caption: Option<&str>,
) -> Result<String, ChannelError> {
    let data = read_media_file(path).await?;
    let name = file_name
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            std::path::Path::new(path)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| "file".to_owned());
    let file_key = api.upload_file(&name, lark_file_type(&name), data).await?;
    let sent = api
        .send_raw_message(chat_id, "file", serde_json::json!({ "file_key": file_key }))
        .await?;
    if let Some(caption) = caption.map(str::trim).filter(|c| !c.is_empty()) {
        let card_content = build_interactive_card(&truncate_message(caption, LARK_MESSAGE_LIMIT), None);
        let _ = api.send_card(chat_id, &card_content).await;
    }
    Ok(sent.message_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::Client;

    // -- download failure reporting ----------------------------------------

    fn scope_denied_failure() -> AttachmentFailure {
        AttachmentFailure {
            file_name: "bewly-settings.json".into(),
            detail: "Platform API error: Lark resource download failed (http=400 Bad Request, code=99991672): Access denied. One of the following scopes is required: [im:message.history:readonly, im:message:readonly, im:message].应用尚未开通所需的应用身份权限：[im:message.history:readonly, im:message:readonly, im:message]，点击链接申请并开通任一权限即可：https://open.feishu.cn/app/cli_aae2db787e799bd3/auth?q=im:message.history:readonly,im:message:readonly,im:message".into(),
        }
    }

    #[test]
    fn scope_failure_notice_names_the_missing_scope() {
        let api = LarkApi::new(Client::new(), "cli_test_app", "secret");
        let notice = build_download_failure_notice(&api, &[scope_denied_failure()]);
        assert!(notice.contains("im:message"));
        assert!(notice.contains("https://open.feishu.cn/app/cli_aae2db787e799bd3/auth?q=im:message.history:readonly,im:message:readonly,im:message"));
    }

    #[test]
    fn transient_failure_notice_asks_for_a_resend() {
        let api = LarkApi::new(Client::new(), "cli_test_app", "secret");
        let failure = AttachmentFailure {
            file_name: "a.json".into(),
            detail: "Platform API error: Lark resource download failed (http=500, code=500): boom".into(),
        };
        let notice = build_download_failure_notice(&api, &[failure]);
        assert_eq!(notice, "附件下载失败，请重新发送文件。");
    }

    #[test]
    fn failed_attachment_is_annotated_for_the_agent() {
        let annotated = annotate_failed_attachments("这是啥".into(), &[scope_denied_failure()]);
        assert!(annotated.contains("这是啥"));
        assert!(annotated.contains("bewly-settings.json"));
        assert!(annotated.contains("请勿猜测"));
    }

    #[test]
    fn failed_attachment_annotation_survives_empty_text() {
        let annotated = annotate_failed_attachments(String::new(), &[scope_denied_failure()]);
        assert!(annotated.contains("bewly-settings.json"));
        assert!(!annotated.trim().is_empty());
    }

    #[test]
    fn lark_file_type_maps_supported_and_streams_the_rest() {
        assert_eq!(lark_file_type("a.pdf"), "pdf");
        assert_eq!(lark_file_type("a.doc"), "doc");
        assert_eq!(lark_file_type("a.xls"), "xls");
        assert_eq!(lark_file_type("a.ppt"), "ppt");
        assert_eq!(lark_file_type("a.mp4"), "mp4");
        assert_eq!(lark_file_type("a.opus"), "opus");
        // Everything else — including modern OOXML and archives — is `stream`.
        assert_eq!(lark_file_type("report.xlsx"), "stream");
        assert_eq!(lark_file_type("deck.pptx"), "stream");
        assert_eq!(lark_file_type("bundle.zip"), "stream");
        assert_eq!(lark_file_type("no_extension"), "stream");
    }

    #[test]
    fn sanitize_path_segment_strips_separators() {
        assert_eq!(sanitize_path_segment("a/b"), "a_b");
        // Traversal-ish inputs never keep a separator, so they cannot escape
        // the inbound directory.
        let traversal = sanitize_path_segment("..\\..\\etc");
        assert!(!traversal.contains('/') && !traversal.contains('\\'));
        assert_ne!(traversal, "..");
        assert_eq!(sanitize_path_segment(".."), "file");
        assert_eq!(sanitize_path_segment(""), "file");
    }
}
