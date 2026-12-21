//! Inbound media handling for the WeChat (iLink) platform.
//!
//! Media items on an inbound message are fetched from the CDN, decrypted when
//! the platform stored them encrypted, and written to disk so the
//! orchestrator can hand them to the agent as chat file references.

use tracing::{debug, warn};

use crate::types::{MessageContentType, UnifiedAttachment};

use super::api::WeixinApi;
use super::plugin::chrono_now;
use super::types::{
    ITEM_TYPE_FILE, ITEM_TYPE_IMAGE, MediaEncryptInfo, WeixinRawItem, WeixinRawMessage,
};

/// Download and decrypt every media item on an inbound WeChat message.
///
/// Saved files go to `<tmp>/aionui/channel-inbound/<msg_id>/`; their absolute
/// paths ride in `UnifiedAttachment.url` so the orchestrator can hand them to
/// the agent as chat file refs.
pub(super) async fn download_inbound_media(
    api: &WeixinApi,
    msg: &WeixinRawMessage,
    items: &[WeixinRawItem],
) -> Vec<UnifiedAttachment> {
    let message_id = msg.msg_id.clone().unwrap_or_else(|| chrono_now().to_string());
    let dir = std::env::temp_dir()
        .join("aionui")
        .join("channel-inbound")
        .join(sanitize_segment(&message_id));

    let mut attachments = Vec::new();
    let mut index = 0usize;
    for item in items {
        let is_image = item.item_type == Some(ITEM_TYPE_IMAGE);
        let (kind, data) = match item.item_type {
            Some(ITEM_TYPE_IMAGE) => (MessageContentType::Photo, item.image_item.as_ref()),
            Some(ITEM_TYPE_FILE) => (MessageContentType::Document, item.file_item.as_ref()),
            _ => continue,
        };
        let Some(data) = data else { continue };
        let Some(media) = data.media.as_ref() else { continue };
        let Some((encrypt_query_param, full_url)) = media_download_reference(media) else {
            warn!(
                item_type = item.item_type,
                "WeChat inbound media has no download URL or encrypted query parameter"
            );
            continue;
        };

        // Images may carry the raw key as hex in `aeskey`; every other media
        // type carries a base64 key in `media.aes_key`. `encrypt_type == 0`
        // marks payloads where only the file id is encrypted, so the stored
        // body is the file itself.
        let media_key = media.aes_key.clone().filter(|k| !k.is_empty());
        let (key_b64, key_source) = match data.aeskey.as_deref().filter(|k| !k.is_empty()) {
            Some(hex_key) if is_image => match decode_hex_base64(hex_key) {
                Ok(encoded) => (Some(encoded), "image.aeskey"),
                Err(_) => (media_key, "media.aes_key"),
            },
            _ => (media_key, "media.aes_key"),
        };
        let encrypt_type = media.encrypt_type.unwrap_or(1);

        let bytes = match api.fetch_media_bytes(encrypt_query_param, full_url).await {
            Ok(bytes) => bytes,
            Err(e) => {
                warn!(
                    error = %e,
                    item_type = item.item_type,
                    param_len = encrypt_query_param.len(),
                    full_url = full_url.is_some(),
                    "WeChat inbound media download failed"
                );
                continue;
            }
        };

        let plain = if encrypt_type == 0 {
            debug!(bytes = bytes.len(), "WeChat inbound media is stored unencrypted");
            bytes
        } else {
            match key_b64
                .as_deref()
                .map(|key| WeixinApi::decrypt_media_bytes(&bytes, key))
            {
                Some(Ok(plain)) => plain,
                Some(Err(e)) if looks_like_plain_media(&bytes) => {
                    warn!(
                        error = %e,
                        item_type = item.item_type,
                        key_source,
                        key_len = key_b64.as_deref().map(str::len).unwrap_or(0),
                        bytes = bytes.len(),
                        prefix = %hex_prefix(&bytes),
                        "WeChat inbound media did not decrypt; using stored payload"
                    );
                    bytes
                }
                Some(Err(e)) => {
                    warn!(
                        error = %e,
                        item_type = item.item_type,
                        key_source,
                        key_len = key_b64.as_deref().map(str::len).unwrap_or(0),
                        bytes = bytes.len(),
                        prefix = %hex_prefix(&bytes),
                        "WeChat inbound media download failed"
                    );
                    continue;
                }
                None => {
                    warn!(
                        item_type = item.item_type,
                        param_len = encrypt_query_param.len(),
                        "WeChat inbound media has no AES key"
                    );
                    continue;
                }
            }
        };

        let file_name = data
            .file_name
            .clone()
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| format!("weixin-{index}.{}", default_ext(kind)));
        if let Err(e) = tokio::fs::create_dir_all(&dir).await {
            warn!(error = %e, "WeChat inbound dir create failed");
            continue;
        }
        let path = dir.join(sanitize_segment(&file_name));
        if let Err(e) = tokio::fs::write(&path, &plain).await {
            warn!(error = %e, "WeChat inbound file write failed");
            continue;
        }

        let mime_type = guess_mime_from_name(&file_name);
        attachments.push(UnifiedAttachment {
            file_id: None,
            file_name: Some(file_name),
            mime_type: Some(mime_type),
            file_size: Some(plain.len() as u64),
            url: Some(path.to_string_lossy().into_owned()),
        });
        index += 1;
    }
    attachments
}

/// Heuristic for payloads that are already usable as a file.
///
/// Guards the decrypt fallback so a CDN error document is never written out
/// as if it were the user's attachment.
fn looks_like_plain_media(bytes: &[u8]) -> bool {
    const MAGIC: [&[u8]; 7] = [
        b"%PDF",
        b"PK\x03\x04",
        b"\x89PNG\r\n",
        b"\xff\xd8\xff",
        b"GIF8",
        b"RIFF",
        b"OggS",
    ];
    if MAGIC.iter().any(|magic| bytes.starts_with(magic)) {
        return true;
    }

    let head = &bytes[..bytes.len().min(256)];
    let first = head.iter().copied().find(|b| !b.is_ascii_whitespace());
    if matches!(first, None | Some(b'{') | Some(b'<')) {
        return false;
    }
    head.iter()
        .all(|b| b.is_ascii_graphic() || b.is_ascii_whitespace() || *b >= 0x80)
}

fn hex_prefix(bytes: &[u8]) -> String {
    bytes.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

/// Return the CDN download arguments accepted by the iLink media protocol.
///
/// Some messages provide only `full_url`; requiring `encrypt_query_param` as
/// well makes those otherwise valid attachments look like missing media.
fn media_download_reference(media: &MediaEncryptInfo) -> Option<(&str, Option<&str>)> {
    let encrypt_query_param = media
        .encrypt_query_param
        .as_deref()
        .map(str::trim)
        .filter(|p| !p.is_empty());
    let full_url = media.full_url.as_deref().map(str::trim).filter(|u| !u.is_empty());
    (encrypt_query_param.is_some() || full_url.is_some())
        .then_some((encrypt_query_param.unwrap_or_default(), full_url))
}

fn default_ext(kind: MessageContentType) -> &'static str {
    match kind {
        MessageContentType::Photo => "jpg",
        _ => "bin",
    }
}

fn guess_mime_from_name(file_name: &str) -> String {
    let ext = file_name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "pdf" => "application/pdf",
        _ => "application/octet-stream",
    }
    .to_owned()
}

/// Encode a raw hex key the way the API expects: base64 of the hex string.
///
/// The reference implementation feeds `Buffer.from(aeskey, "hex").toString("base64")`
/// into the same base64 parse path, so mirror that here.
fn decode_hex_base64(hex_key: &str) -> Result<String, ()> {
    if !hex_key.len().is_multiple_of(2) || !hex_key.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(());
    }
    let raw: Vec<u8> = (0..hex_key.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex_key[i..i + 2], 16).map_err(|_| ()))
        .collect::<Result<_, _>>()?;
    use base64::Engine;
    Ok(base64::engine::general_purpose::STANDARD.encode(raw))
}

/// Reduce an id/file name to a safe single path segment.
fn sanitize_segment(raw: &str) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_url_is_a_valid_download_reference_without_query_param() {
        let media = super::super::types::MediaEncryptInfo {
            full_url: Some(" https://cdn.example.test/file?id=1 ".into()),
            ..Default::default()
        };

        assert_eq!(
            media_download_reference(&media),
            Some(("", Some("https://cdn.example.test/file?id=1")))
        );
    }

    #[test]
    fn media_without_download_reference_is_rejected() {
        assert!(media_download_reference(&Default::default()).is_none());
    }

    // -- looks_like_plain_media ------------------------------------------------

    #[test]
    fn plain_media_accepts_documents_and_text() {
        assert!(looks_like_plain_media(b"%PDF-1.7\n"));
        assert!(looks_like_plain_media(b"PK\x03\x04rest"));
        assert!(looks_like_plain_media(b"# note\nplain body\n"));
    }

    #[test]
    fn plain_media_rejects_error_documents() {
        assert!(!looks_like_plain_media(br#"{"ret":-1,"errcode":-5102008}"#));
        assert!(!looks_like_plain_media(b"<html><body>error</body></html>"));
        assert!(!looks_like_plain_media(b""));
    }
}
