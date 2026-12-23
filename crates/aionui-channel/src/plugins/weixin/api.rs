use std::time::Duration;

use aes::cipher::{BlockDecryptMut, BlockEncryptMut, KeyInit, block_padding::Pkcs7};
use base64::Engine;
use md5::{Digest, Md5};
use reqwest::Client;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::constants::{WEIXIN_API_TIMEOUT, WEIXIN_MEDIA_TIMEOUT, WEIXIN_POLL_TIMEOUT};
use crate::error::ChannelError;

use super::types::{
    GetUpdatesRequest, GetUpdatesResponse, GetUploadUrlRequest, GetUploadUrlResponse, ILinkResponse, ITEM_TYPE_FILE,
    ITEM_TYPE_IMAGE, ITEM_TYPE_TEXT, ITEM_TYPE_VIDEO, QrCodeData, QrCodeStatusData, SendCdnMedia, SendFileItem,
    SendMediaItem, SendMessageItem, SendMessageMsg, SendMessageRequest, SendTextItem, UPLOAD_MEDIA_TYPE_FILE,
    UPLOAD_MEDIA_TYPE_IMAGE, UPLOAD_MEDIA_TYPE_VIDEO,
};

const WEIXIN_CDN_BASE: &str = "https://novac2c.cdn.weixin.qq.com/c2c";

/// Maximum attempts for a single CDN upload. The official iLink SDK retries
/// server errors; client errors abort immediately.
const CDN_UPLOAD_MAX_ATTEMPTS: usize = 3;

/// `ret`/`errcode` value the iLink API returns when the peer session cannot
/// accept a bot-initiated message yet.
const SEND_ERR_SESSION_NOT_READY: i64 = -2;

/// `errmsg` marker the iLink API pairs with `ret=-2`.
const SEND_ERR_PREPARE_FAILED: &str = "prepare failed";

/// HTTP client for the WeChat iLink Bot API.
pub(crate) struct WeixinApi {
    client: Client,
    base_url: String,
    bot_token: String,
    wechat_uin: String,
}

impl WeixinApi {
    pub fn new(client: Client, base_url: &str, bot_token: &str) -> Self {
        let base = base_url.trim_end_matches('/');

        let mut uin_bytes = [0u8; 4];
        getrandom::getrandom(&mut uin_bytes).expect("RNG failure");
        let wechat_uin = base64::engine::general_purpose::STANDARD.encode(uin_bytes);

        Self {
            client,
            base_url: base.to_string(),
            bot_token: bot_token.to_string(),
            wechat_uin,
        }
    }

    #[cfg(test)]
    pub fn bot_token(&self) -> &str {
        &self.bot_token
    }

    #[cfg(test)]
    pub fn wechat_uin(&self) -> &str {
        &self.wechat_uin
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    async fn authenticated_post<T: DeserializeOwned>(
        &self,
        endpoint: &str,
        body: &impl Serialize,
        timeout: Duration,
    ) -> Result<T, ChannelError> {
        let url = format!("{}/{}", self.base_url, endpoint);

        let resp = self
            .client
            .post(&url)
            .header("Content-Type", "application/json")
            .header("AuthorizationType", "ilink_bot_token")
            .header("Authorization", format!("Bearer {}", self.bot_token))
            .header("X-WECHAT-UIN", &self.wechat_uin)
            .timeout(timeout)
            .json(body)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} request failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!("{endpoint} HTTP {status}: {text}")));
        }

        resp.json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} parse failed: {e}")))
    }

    async fn ilink_get<T: DeserializeOwned>(&self, endpoint: &str, query: &[(&str, &str)]) -> Result<T, ChannelError> {
        let url = format!("{}/{}", self.base_url, endpoint);

        let resp = self
            .client
            .get(&url)
            .header("iLink-App-ClientVersion", "1")
            .query(query)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} request failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(ChannelError::PlatformApi(format!("{endpoint} HTTP {status}: {text}")));
        }

        resp.json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("{endpoint} parse failed: {e}")))
    }

    // -----------------------------------------------------------------------
    // QR code login
    // -----------------------------------------------------------------------

    /// Fetch a QR code for bot login.
    ///
    /// `GET /ilink/bot/get_bot_qrcode?bot_type=3`
    pub async fn get_bot_qrcode(&self) -> Result<QrCodeData, ChannelError> {
        debug!("Fetching WeChat QR code");

        // Try direct response first, then wrapped
        let result: Result<QrCodeData, _> = self.ilink_get("ilink/bot/get_bot_qrcode", &[("bot_type", "3")]).await;

        match result {
            Ok(data) if data.qrcode.is_some() => Ok(data),
            _ => {
                let wrapped: ILinkResponse<QrCodeData> =
                    self.ilink_get("ilink/bot/get_bot_qrcode", &[("bot_type", "3")]).await?;
                wrapped
                    .data
                    .ok_or_else(|| ChannelError::PlatformApi("get_bot_qrcode returned no data".into()))
            }
        }
    }

    /// Check the status of a QR code scan.
    ///
    /// `GET /ilink/bot/get_qrcode_status?qrcode=<ticket>`
    pub async fn get_qrcode_status(&self, qrcode: &str) -> Result<QrCodeStatusData, ChannelError> {
        // Try direct response first, then wrapped
        let result: Result<QrCodeStatusData, _> = self
            .ilink_get("ilink/bot/get_qrcode_status", &[("qrcode", qrcode)])
            .await;

        match result {
            Ok(data) if data.status.is_some() => Ok(data),
            _ => {
                let wrapped: ILinkResponse<QrCodeStatusData> = self
                    .ilink_get("ilink/bot/get_qrcode_status", &[("qrcode", qrcode)])
                    .await?;
                wrapped
                    .data
                    .ok_or_else(|| ChannelError::PlatformApi("get_qrcode_status returned no data".into()))
            }
        }
    }

    // -----------------------------------------------------------------------
    // Long-polling
    // -----------------------------------------------------------------------

    /// Long-poll for new updates using buffer-based protocol.
    ///
    /// `POST /ilink/bot/getupdates`
    pub async fn get_updates(&self, buf: &str) -> Result<GetUpdatesResponse, ChannelError> {
        let body = GetUpdatesRequest {
            get_updates_buf: buf.to_string(),
            base_info: serde_json::json!({}),
        };

        let timeout = WEIXIN_POLL_TIMEOUT + Duration::from_secs(10);

        self.authenticated_post("ilink/bot/getupdates", &body, timeout).await
    }

    // -----------------------------------------------------------------------
    // Send message
    // -----------------------------------------------------------------------

    /// Send a text message.
    ///
    /// `POST /ilink/bot/sendmessage`
    pub async fn send_message(
        &self,
        to_user_id: &str,
        text: &str,
        context_token: Option<&str>,
    ) -> Result<(), ChannelError> {
        debug!(to_user_id, "Sending WeChat message");

        let item = SendMessageItem {
            item_type: ITEM_TYPE_TEXT,
            text_item: Some(SendTextItem { text: text.to_string() }),
            image_item: None,
            file_item: None,
            video_item: None,
        };

        self.send_items(to_user_id, vec![item], context_token).await
    }

    /// Push one `SendMessageItem` (text or media) downstream.
    async fn send_items(
        &self,
        to_user_id: &str,
        items: Vec<SendMessageItem>,
        context_token: Option<&str>,
    ) -> Result<(), ChannelError> {
        if items.is_empty() {
            return Ok(());
        }
        let body = SendMessageRequest {
            msg: SendMessageMsg {
                to_user_id: to_user_id.to_string(),
                client_id: Uuid::new_v4().to_string(),
                message_type: 2,
                message_state: 2,
                item_list: items,
                context_token: context_token.map(String::from),
            },
            base_info: serde_json::json!({}),
        };

        let resp: serde_json::Value = self
            .authenticated_post("ilink/bot/sendmessage", &body, WEIXIN_API_TIMEOUT)
            .await
            .map_err(|e| {
                warn!(to_user_id, error = %e, "sendmessage failed");
                ChannelError::MessageSendFailed(format!("sendmessage failed: {e}"))
            })?;

        if let Some(err) = classify_send_failure(&resp) {
            warn!(to_user_id, error = %err, "WeChat sendmessage rejected the message");
            return Err(err);
        }
        Ok(())
    }

    /// Upload a local media file and send it as an image/file/video message.
    pub async fn send_media_file(
        &self,
        to_user_id: &str,
        path: &str,
        file_name: &str,
        context_token: Option<&str>,
    ) -> Result<(), ChannelError> {
        // Guard before reading: the whole file is loaded into memory and
        // encrypted in place, so an unbounded file would spike memory.
        let meta = tokio::fs::metadata(path)
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("weixin media stat failed: {e}")))?;
        if !meta.is_file() {
            return Err(ChannelError::MessageSendFailed(format!(
                "weixin media path is not a file: {path}"
            )));
        }
        if meta.len() > crate::channel_send_protocol::MAX_MEDIA_BYTES {
            return Err(ChannelError::MessageSendFailed(format!(
                "weixin media file is too large: {path}"
            )));
        }

        let plaintext = tokio::fs::read(path)
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("weixin media read failed: {e}")))?;
        if plaintext.is_empty() {
            return Err(ChannelError::MessageSendFailed("weixin media file is empty".into()));
        }

        let mime = guess_mime(file_name);
        let media_type = upload_media_type_for_mime(&mime);
        let uploaded = self
            .upload_media(plaintext, to_user_id, media_type, context_token)
            .await?;

        let item = match media_type {
            UPLOAD_MEDIA_TYPE_IMAGE => SendMessageItem {
                item_type: ITEM_TYPE_IMAGE,
                text_item: None,
                image_item: Some(SendMediaItem {
                    media: uploaded.cdn.clone(),
                    mid_size: Some(uploaded.cipher_len),
                    video_size: None,
                }),
                file_item: None,
                video_item: None,
            },
            UPLOAD_MEDIA_TYPE_VIDEO => SendMessageItem {
                item_type: ITEM_TYPE_VIDEO,
                text_item: None,
                image_item: None,
                file_item: None,
                video_item: Some(SendMediaItem {
                    media: uploaded.cdn.clone(),
                    mid_size: None,
                    video_size: Some(uploaded.cipher_len),
                }),
            },
            _ => SendMessageItem {
                item_type: ITEM_TYPE_FILE,
                text_item: None,
                image_item: None,
                file_item: Some(SendFileItem {
                    media: uploaded.cdn.clone(),
                    file_name: file_name.to_owned(),
                    len: uploaded.plain_len.to_string(),
                }),
                video_item: None,
            },
        };

        self.send_items(to_user_id, vec![item], context_token).await
    }

    /// Run the getuploadurl → CDN-upload → return-download-param pipeline.
    async fn upload_media(
        &self,
        plaintext: Vec<u8>,
        to_user_id: &str,
        media_type: i32,
        _context_token: Option<&str>,
    ) -> Result<UploadedMedia, ChannelError> {
        let plain_len = plaintext.len() as u64;
        let raw_md5 = hex_md5(&plaintext);
        let cipher_len = aes_ecb_padded_len(plaintext.len()) as u64;

        let mut filekey_bytes = [0u8; 16];
        getrandom::getrandom(&mut filekey_bytes).expect("RNG failure");
        let filekey = hex_encode(&filekey_bytes);

        let mut aes_key_bytes = [0u8; 16];
        getrandom::getrandom(&mut aes_key_bytes).expect("RNG failure");
        let aes_key_hex = hex_encode(&aes_key_bytes);

        let req = GetUploadUrlRequest {
            filekey: filekey.clone(),
            media_type,
            to_user_id: to_user_id.to_string(),
            rawsize: plain_len,
            rawfilemd5: raw_md5,
            filesize: cipher_len,
            no_need_thumb: true,
            aeskey: aes_key_hex.clone(),
            base_info: serde_json::json!({}),
        };

        let resp: GetUploadUrlResponse = self
            .authenticated_post("ilink/bot/getuploadurl", &req, WEIXIN_API_TIMEOUT)
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("getuploadurl failed: {e}")))?;

        let ciphertext = aes_ecb_encrypt(&plaintext, &aes_key_bytes)?;
        let download_param = self.upload_ciphertext_to_cdn(resp, &filekey, ciphertext).await?;

        let aes_key_b64 = base64::engine::general_purpose::STANDARD.encode(aes_key_hex.as_bytes());
        Ok(UploadedMedia {
            cdn: SendCdnMedia {
                encrypt_query_param: download_param,
                aes_key: aes_key_b64,
                encrypt_type: 1,
            },
            plain_len,
            cipher_len,
        })
    }

    /// POST the AES-128-ECB ciphertext to the CDN; read back the download param.
    async fn upload_ciphertext_to_cdn(
        &self,
        resp: GetUploadUrlResponse,
        filekey: &str,
        ciphertext: Vec<u8>,
    ) -> Result<String, ChannelError> {
        let url = match resp.upload_full_url.as_deref().map(str::trim).filter(|u| !u.is_empty()) {
            Some(full) => full.to_owned(),
            None => {
                let upload_param = resp
                    .upload_param
                    .as_deref()
                    .filter(|p| !p.is_empty())
                    .ok_or_else(|| ChannelError::MessageSendFailed("getuploadurl returned no upload url".into()))?;
                format!(
                    "{}/upload?encrypted_query_param={}&filekey={}",
                    WEIXIN_CDN_BASE,
                    urlencode(upload_param),
                    urlencode(filekey)
                )
            }
        };

        let mut last_error: Option<ChannelError> = None;

        for attempt in 1..=CDN_UPLOAD_MAX_ATTEMPTS {
            if attempt > 1 {
                tokio::time::sleep(Duration::from_millis((attempt as u64 - 1) * 500)).await;
            }
            let result = self
                .client
                .post(&url)
                .header("Content-Type", "application/octet-stream")
                .body(ciphertext.clone())
                .timeout(WEIXIN_MEDIA_TIMEOUT)
                .send()
                .await;

            let http = match result {
                Ok(http) => http,
                Err(e) => {
                    let err = ChannelError::MessageSendFailed(format!("CDN upload failed: {e}"));
                    warn!(attempt, error = %e, "WeChat CDN upload attempt failed");
                    last_error = Some(err);
                    continue;
                }
            };

            let status = http.status();
            let download_param = http
                .headers()
                .get("x-encrypted-param")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);

            if !status.is_success() {
                let body = http.text().await.unwrap_or_default();
                let err = ChannelError::MessageSendFailed(format!("CDN upload HTTP {status}: {body}"));
                // A 4xx is a client error: the request itself is wrong, so a
                // retry would fail the same way.
                if status.is_client_error() {
                    return Err(err);
                }
                warn!(attempt, %status, "WeChat CDN upload server error");
                last_error = Some(err);
                continue;
            }

            return download_param
                .filter(|p| !p.is_empty())
                .ok_or_else(|| ChannelError::MessageSendFailed("CDN upload returned no x-encrypted-param".into()));
        }

        Err(last_error.unwrap_or_else(|| ChannelError::MessageSendFailed("CDN upload failed after retries".into())))
    }

    /// Fetch the raw bytes of an inbound CDN media file.
    ///
    /// The payload is whatever the CDN stores for the item: AES-128-ECB
    /// ciphertext when the item is encrypted, plaintext when it is not.
    pub async fn fetch_media_bytes(
        &self,
        encrypt_query_param: &str,
        full_url: Option<&str>,
    ) -> Result<Vec<u8>, ChannelError> {
        let url = match full_url.map(str::trim).filter(|u| !u.is_empty()) {
            Some(full) => full.to_owned(),
            None => format!(
                "{}/download?encrypted_query_param={}",
                WEIXIN_CDN_BASE,
                urlencode(encrypt_query_param)
            ),
        };

        let resp = self
            .client
            .get(&url)
            .timeout(WEIXIN_MEDIA_TIMEOUT)
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("WeChat CDN download failed: {e}")))?;

        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("WeChat CDN read failed: {e}")))?;
        if !status.is_success() {
            return Err(ChannelError::PlatformApi(format!("WeChat CDN download HTTP {status}")));
        }
        if bytes.len() as u64 > crate::channel_send_protocol::MAX_MEDIA_BYTES {
            return Err(ChannelError::PlatformApi("WeChat inbound media is too large".into()));
        }

        Ok(bytes.to_vec())
    }

    /// AES-128-ECB decrypt CDN media with the key carried by the message payload.
    pub fn decrypt_media_bytes(ciphertext: &[u8], aes_key_b64: &str) -> Result<Vec<u8>, ChannelError> {
        let key = parse_aes_key(aes_key_b64)?;
        aes_ecb_decrypt(ciphertext, &key)
    }
}

/// Result of a completed media upload.
struct UploadedMedia {
    cdn: SendCdnMedia,
    plain_len: u64,
    cipher_len: u64,
}

/// Best-effort MIME guess from a file extension.
fn guess_mime(file_name: &str) -> String {
    let ext = file_name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        "mp4" => "video/mp4",
        "mov" => "video/quicktime",
        "pdf" => "application/pdf",
        _ => "application/octet-stream",
    }
    .to_owned()
}

fn upload_media_type_for_mime(mime: &str) -> i32 {
    if mime.starts_with("image/") {
        UPLOAD_MEDIA_TYPE_IMAGE
    } else if mime.starts_with("video/") {
        UPLOAD_MEDIA_TYPE_VIDEO
    } else {
        UPLOAD_MEDIA_TYPE_FILE
    }
}

// -----------------------------------------------------------------------
// Send failure classification
// -----------------------------------------------------------------------

/// Whether a `sendmessage` failure means the peer session is not ready.
///
/// The iLink API answers a bot-initiated send with `ret=-2` and
/// `errmsg="prepare failed"` while the peer session is still unavailable.
/// Retrying such a send right away escalates the platform-side send
/// penalty, so it has to be treated as terminal for the current attempt.
fn is_session_not_ready(code: i64, errmsg: &str) -> bool {
    code == SEND_ERR_SESSION_NOT_READY || errmsg.to_ascii_lowercase().contains(SEND_ERR_PREPARE_FAILED)
}

/// Read a numeric `ret`/`errcode` field.
///
/// The iLink API sends these as JSON numbers, but some gateways stringify
/// them, so both shapes are accepted.
fn numeric_field(resp: &serde_json::Value, field: &str) -> Option<i64> {
    match resp.get(field) {
        Some(serde_json::Value::Number(n)) => n.as_i64(),
        Some(serde_json::Value::String(s)) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

/// Classify a `sendmessage` response body.
///
/// `None` means the platform accepted the message.
fn classify_send_failure(resp: &serde_json::Value) -> Option<ChannelError> {
    let errmsg = resp.get("errmsg").and_then(|v| v.as_str()).unwrap_or_default().trim();
    for field in ["ret", "errcode"] {
        let Some(code) = numeric_field(resp, field) else {
            continue;
        };
        if code == 0 {
            continue;
        }
        if is_session_not_ready(code, errmsg) {
            let detail = if errmsg.is_empty() {
                format!("{field}={code}")
            } else {
                format!("{field}={code} {errmsg}")
            };
            return Some(ChannelError::PeerSessionNotReady(format!(
                "微信会话未就绪（{detail}），本次发送未送达。"
            )));
        }
        return Some(ChannelError::MessageSendFailed(if errmsg.is_empty() {
            format!("WeChat sendmessage {field}={code}")
        } else {
            format!("WeChat sendmessage {field}={code}（{errmsg}）")
        }));
    }
    None
}

/// AES-128-ECB PKCS7 ciphertext length for a plaintext of `len` bytes.
fn aes_ecb_padded_len(len: usize) -> usize {
    (len + 16) / 16 * 16
}

fn aes_ecb_encrypt(plaintext: &[u8], key: &[u8; 16]) -> Result<Vec<u8>, ChannelError> {
    let cipher = <aes::Aes128 as KeyInit>::new(key.into());
    Ok(cipher.encrypt_padded_vec_mut::<Pkcs7>(plaintext))
}

fn aes_ecb_decrypt(ciphertext: &[u8], key: &[u8; 16]) -> Result<Vec<u8>, ChannelError> {
    let cipher = <aes::Aes128 as KeyInit>::new(key.into());
    cipher
        .decrypt_padded_vec_mut::<Pkcs7>(ciphertext)
        .map_err(|e| ChannelError::PlatformApi(format!("WeChat CDN decrypt failed: {e}")))
}

/// Parse a base64 `aes_key` into a raw 16-byte key.
///
/// Two encodings appear in the wild: base64 of the raw 16 bytes (images), and
/// base64 of a 32-char hex string (file/voice/video).
fn parse_aes_key(aes_key_b64: &str) -> Result<[u8; 16], ChannelError> {
    let trimmed = aes_key_b64.trim();
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(trimmed)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(trimmed))
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(trimmed));

    if let Ok(decoded) = decoded {
        if decoded.len() == 16 {
            let mut key = [0u8; 16];
            key.copy_from_slice(&decoded);
            return Ok(key);
        }
        if decoded.len() == 32 && decoded.iter().all(|b| b.is_ascii_hexdigit()) {
            let text = String::from_utf8_lossy(&decoded);
            return parse_hex16(text.trim());
        }
    }

    // Some senders put the raw key in the payload as plain hex instead of
    // base64-wrapping it, so accept that form before giving up.
    if trimmed.len() == 32 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return parse_hex16(trimmed);
    }

    Err(ChannelError::PlatformApi(format!(
        "WeChat aes_key must decode to 16 bytes or 32 hex chars, got {} chars",
        trimmed.len()
    )))
}

fn parse_hex16(hex: &str) -> Result<[u8; 16], ChannelError> {
    let bytes = hex_decode(hex).map_err(|e| ChannelError::PlatformApi(format!("WeChat aes_key hex invalid: {e}")))?;
    if bytes.len() != 16 {
        return Err(ChannelError::PlatformApi("WeChat aes_key hex must be 16 bytes".into()));
    }
    let mut key = [0u8; 16];
    key.copy_from_slice(&bytes);
    Ok(key)
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn hex_decode(hex: &str) -> Result<Vec<u8>, String> {
    if !hex.len().is_multiple_of(2) {
        return Err("odd length".into());
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).map_err(|e| e.to_string()))
        .collect()
}

fn hex_md5(bytes: &[u8]) -> String {
    let mut hasher = Md5::new();
    hasher.update(bytes);
    hex_encode(&hasher.finalize())
}

/// Minimal percent-encoding for query values (RFC 3986 unreserved set).
fn urlencode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(byte as char),
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn api_stores_credentials() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://ilinkai.weixin.qq.com/", "tok_abc");
        assert_eq!(api.base_url, "https://ilinkai.weixin.qq.com");
        assert_eq!(api.bot_token(), "tok_abc");
    }

    #[test]
    fn api_normalizes_trailing_slash() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://ilinkai.weixin.qq.com///", "tok");
        assert!(api.base_url.ends_with("com"));
    }

    #[test]
    fn api_generates_wechat_uin() {
        let client = Client::new();
        let api = WeixinApi::new(client, "https://example.com", "tok");
        // base64 of 4 bytes should be 8 chars (with padding)
        assert_eq!(api.wechat_uin().len(), 8);
        // Should be valid base64
        let decoded = base64::engine::general_purpose::STANDARD.decode(api.wechat_uin());
        assert!(decoded.is_ok());
        assert_eq!(decoded.unwrap().len(), 4);
    }

    #[test]
    fn api_generates_different_uin_each_time() {
        let client1 = Client::new();
        let api1 = WeixinApi::new(client1, "https://example.com", "tok");
        let client2 = Client::new();
        let api2 = WeixinApi::new(client2, "https://example.com", "tok");
        // Extremely unlikely to collide (2^32 space)
        assert_ne!(api1.wechat_uin(), api2.wechat_uin());
    }

    #[test]
    fn aes_ecb_round_trip_recovers_plaintext() {
        let key = [0x11u8; 16];
        let plaintext = b"the quick brown fox jumps over".to_vec();
        let ciphertext = aes_ecb_encrypt(&plaintext, &key).unwrap();
        // PKCS7 always pads to a 16-byte boundary and adds a full block on
        // exact multiples.
        assert_eq!(ciphertext.len() % 16, 0);
        assert_eq!(ciphertext.len(), aes_ecb_padded_len(plaintext.len()));
        let recovered = aes_ecb_decrypt(&ciphertext, &key).unwrap();
        assert_eq!(recovered, plaintext);
    }

    #[test]
    fn padded_len_adds_a_full_block_on_boundary() {
        assert_eq!(aes_ecb_padded_len(0), 16);
        assert_eq!(aes_ecb_padded_len(1), 16);
        assert_eq!(aes_ecb_padded_len(16), 32);
        assert_eq!(aes_ecb_padded_len(17), 32);
    }

    #[test]
    fn parse_aes_key_accepts_raw_and_hex_encodings() {
        let raw = [0xAAu8; 16];
        let raw_b64 = base64::engine::general_purpose::STANDARD.encode(raw);
        assert_eq!(parse_aes_key(&raw_b64).unwrap(), raw);

        let hex = hex_encode(&raw);
        let hex_b64 = base64::engine::general_purpose::STANDARD.encode(hex.as_bytes());
        assert_eq!(parse_aes_key(&hex_b64).unwrap(), raw);
    }

    #[test]
    fn parse_aes_key_rejects_wrong_length() {
        let bad = base64::engine::general_purpose::STANDARD.encode([0u8; 8]);
        assert!(parse_aes_key(&bad).is_err());
    }

    #[test]
    fn parse_aes_key_accepts_bare_hex_and_url_safe_base64() {
        let raw = [0x5Au8; 16];
        let hex = hex_encode(&raw);

        // Plain hex, without the base64 wrapper some senders add.
        assert_eq!(parse_aes_key(&hex).unwrap(), raw);

        let url_safe = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw);
        assert_eq!(parse_aes_key(&url_safe).unwrap(), raw);
    }

    #[test]
    fn upload_media_type_routes_by_mime() {
        assert_eq!(upload_media_type_for_mime("image/png"), UPLOAD_MEDIA_TYPE_IMAGE);
        assert_eq!(upload_media_type_for_mime("video/mp4"), UPLOAD_MEDIA_TYPE_VIDEO);
        assert_eq!(upload_media_type_for_mime("application/pdf"), UPLOAD_MEDIA_TYPE_FILE);
    }

    #[test]
    fn guess_mime_maps_common_extensions() {
        assert_eq!(guess_mime("chart.PNG"), "image/png");
        assert_eq!(guess_mime("report.pdf"), "application/pdf");
        assert_eq!(guess_mime("archive.zip"), "application/octet-stream");
    }

    // -- send failure classification ------------------------------------------

    #[test]
    fn classify_send_failure_accepts_a_successful_response() {
        assert!(classify_send_failure(&serde_json::json!({"ret": 0, "errcode": 0})).is_none());
        assert!(classify_send_failure(&serde_json::json!({})).is_none());
    }

    #[test]
    fn classify_send_failure_flags_session_not_ready() {
        let err = classify_send_failure(&serde_json::json!({"ret": -2, "errmsg": "prepare failed"}))
            .expect("ret=-2 must be classified as a failure");
        assert!(err.is_peer_session_not_ready());
        assert!(err.to_string().contains("prepare failed"), "{err}");
    }

    #[test]
    fn classify_send_failure_flags_session_not_ready_without_errmsg() {
        let err = classify_send_failure(&serde_json::json!({"ret": -2})).expect("ret=-2 must be a failure");
        assert!(err.is_peer_session_not_ready());
    }

    #[test]
    fn classify_send_failure_flags_session_not_ready_by_errmsg() {
        let err = classify_send_failure(&serde_json::json!({"errcode": -1, "errmsg": "Prepare Failed"}))
            .expect("a prepare-failed errmsg must be classified as a failure");
        assert!(err.is_peer_session_not_ready());
    }

    #[test]
    fn classify_send_failure_keeps_the_errmsg_of_other_failures() {
        let err = classify_send_failure(&serde_json::json!({"errcode": -5102008, "errmsg": "invalid token"}))
            .expect("a non-zero errcode must be classified as a failure");
        assert!(!err.is_peer_session_not_ready());
        assert!(err.to_string().contains("invalid token"), "{err}");
    }

    #[test]
    fn classify_send_failure_accepts_stringified_codes() {
        let err = classify_send_failure(&serde_json::json!({"ret": "-2", "errmsg": "prepare failed"}))
            .expect("a stringified ret must be classified as a failure");
        assert!(err.is_peer_session_not_ready());
    }

    #[test]
    fn classify_send_failure_reports_errcode_when_ret_is_zero() {
        let err = classify_send_failure(&serde_json::json!({"ret": 0, "errcode": 500}))
            .expect("a non-zero errcode must be classified as a failure");
        assert!(err.to_string().contains("errcode=500"), "{err}");
    }
}
