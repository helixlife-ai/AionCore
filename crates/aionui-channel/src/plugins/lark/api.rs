use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Client;
use tokio::sync::RwLock;
use tracing::{debug, warn};

use crate::error::ChannelError;

use super::types::{
    BotInfoData, BotInfoResponse, GenericResponse, SendCardRequest, SendMessageData, SendMessageResponse,
    TenantAccessTokenRequest, TenantAccessTokenResponse, UpdateCardRequest, UploadFileResponse, UploadImageResponse,
    WsEndpointData, WsEndpointRequest, WsEndpointResponse,
};

const LARK_OPEN_API_BASE: &str = "https://open.feishu.cn/open-apis";
const LARK_BASE: &str = "https://open.feishu.cn";

/// Token refresh margin — refresh 5 minutes before expiry.
const TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(5 * 60);

/// Cached tenant access token with expiry tracking.
struct TokenCache {
    token: String,
    acquired_at: Instant,
    expires_in: Duration,
}

impl TokenCache {
    fn is_expired(&self) -> bool {
        self.acquired_at.elapsed() + TOKEN_REFRESH_MARGIN >= self.expires_in
    }
}

/// HTTP client for the Lark Open Platform API.
///
/// Manages tenant access token lifecycle (auto-refresh) and provides
/// typed methods for bot info, WebSocket endpoint, send/edit messages.
pub(crate) struct LarkApi {
    client: Client,
    app_id: String,
    app_secret: String,
    token_cache: Arc<RwLock<Option<TokenCache>>>,
}

impl LarkApi {
    /// Create a new Lark API client.
    pub fn new(client: Client, app_id: &str, app_secret: &str) -> Self {
        Self {
            client,
            app_id: app_id.to_string(),
            app_secret: app_secret.to_string(),
            token_cache: Arc::new(RwLock::new(None)),
        }
    }

    /// The Lark application id, used to build console links.
    pub fn app_id(&self) -> &str {
        &self.app_id
    }

    /// Get a valid tenant access token, refreshing if needed.
    async fn get_token(&self) -> Result<String, ChannelError> {
        // Fast path: check if cached token is still valid
        {
            let cache = self.token_cache.read().await;
            if let Some(ref tc) = *cache
                && !tc.is_expired()
            {
                return Ok(tc.token.clone());
            }
        }

        // Slow path: refresh the token
        self.refresh_token().await
    }

    /// Request a new tenant access token from Lark.
    async fn refresh_token(&self) -> Result<String, ChannelError> {
        let url = format!("{LARK_OPEN_API_BASE}/auth/v3/tenant_access_token/internal");
        let body = TenantAccessTokenRequest {
            app_id: self.app_id.clone(),
            app_secret: self.app_secret.clone(),
        };

        let resp: TenantAccessTokenResponse = self
            .client
            .post(&url)
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark token request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark token parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::ConnectionFailed(format!(
                "Lark token error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        let token = resp
            .tenant_access_token
            .ok_or_else(|| ChannelError::ConnectionFailed("Lark token response missing token".into()))?;

        let expires_in = Duration::from_secs(resp.expire.unwrap_or(7200) as u64);

        debug!(expires_in_secs = expires_in.as_secs(), "Lark token refreshed");

        let mut cache = self.token_cache.write().await;
        *cache = Some(TokenCache {
            token: token.clone(),
            acquired_at: Instant::now(),
            expires_in,
        });

        Ok(token)
    }

    /// Get bot identity information.
    pub async fn get_bot_info(&self) -> Result<BotInfoData, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{LARK_OPEN_API_BASE}/bot/v3/info");

        let resp: BotInfoResponse = self
            .client
            .get(&url)
            .header("Authorization", format!("Bearer {token}"))
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark bot info request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark bot info parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::ConnectionFailed(format!(
                "Lark bot info error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        resp.bot
            .ok_or_else(|| ChannelError::PlatformApi("Lark bot info returned no data".into()))
    }

    /// Get the WebSocket endpoint URL for long connection.
    ///
    /// Note: This endpoint uses AppID/AppSecret in the request body for auth,
    /// NOT the Bearer token used by other Lark APIs.
    pub async fn get_ws_endpoint(&self) -> Result<WsEndpointData, ChannelError> {
        let url = format!("{LARK_BASE}/callback/ws/endpoint");

        let body = WsEndpointRequest {
            app_id: self.app_id.clone(),
            app_secret: self.app_secret.clone(),
        };

        let raw_resp = self
            .client
            .post(&url)
            .header("locale", "zh")
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark WS endpoint request failed: {e}")))?;

        let status = raw_resp.status();
        let body_text = raw_resp
            .text()
            .await
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark WS endpoint read body failed: {e}")))?;

        debug!(status = %status, body_len = body_text.len(), "Lark WS endpoint response received");

        let resp: WsEndpointResponse = serde_json::from_str(&body_text)
            .map_err(|e| ChannelError::ConnectionFailed(format!("Lark WS endpoint parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::ConnectionFailed(format!(
                "Lark WS endpoint error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        resp.data
            .ok_or_else(|| ChannelError::ConnectionFailed("Lark WS endpoint returned no URL".into()))
    }

    /// Send an interactive card message to a chat.
    ///
    /// Uses `receive_id_type=chat_id` to address by chat ID.
    /// Returns the message ID of the sent card.
    pub async fn send_card(&self, chat_id: &str, card_content: &str) -> Result<SendMessageData, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{LARK_OPEN_API_BASE}/im/v1/messages?receive_id_type=chat_id");

        debug!(chat_id, "Sending Lark card message");

        let body = SendCardRequest {
            receive_id: chat_id.to_string(),
            msg_type: "interactive".into(),
            content: card_content.to_string(),
        };

        let resp: SendMessageResponse = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {token}"))
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark send card request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark send card parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::MessageSendFailed(format!(
                "Lark send card error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        resp.data
            .ok_or_else(|| ChannelError::MessageSendFailed("Lark send card returned no data".into()))
    }

    /// Update (patch) an existing interactive card message.
    pub async fn update_card(&self, message_id: &str, card_content: &str) -> Result<(), ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{LARK_OPEN_API_BASE}/im/v1/messages/{message_id}");

        debug!(message_id, "Updating Lark card message");

        let body = UpdateCardRequest {
            content: card_content.to_string(),
        };

        let resp: GenericResponse = self
            .client
            .patch(&url)
            .header("Authorization", format!("Bearer {token}"))
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark update card request failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark update card parse failed: {e}")))?;

        if resp.code != 0 {
            warn!(code = resp.code, msg = resp.msg, "Lark update card error");
            return Err(ChannelError::MessageSendFailed(format!(
                "Lark update card error (code={}): {}",
                resp.code, resp.msg
            )));
        }

        Ok(())
    }

    /// Download a resource carried by an inbound message.
    ///
    /// `resource_type` is `image` for image messages and `file` for file,
    /// audio and video messages (Lark's `im/v1/messages/{id}/resources` API).
    pub async fn download_message_resource(
        &self,
        message_id: &str,
        file_key: &str,
        resource_type: &str,
    ) -> Result<Vec<u8>, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{LARK_OPEN_API_BASE}/im/v1/messages/{message_id}/resources/{file_key}");

        let resp = self
            .client
            .get(&url)
            .query(&[("type", resource_type)])
            .header("Authorization", format!("Bearer {token}"))
            .send()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark resource request failed: {e}")))?;

        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| ChannelError::PlatformApi(format!("Lark resource read failed: {e}")))?;

        if !status.is_success() {
            return Err(ChannelError::PlatformApi(describe_resource_error(status, &bytes)));
        }

        Ok(bytes.to_vec())
    }

    /// Upload an image and return its `image_key`.
    pub async fn upload_image(&self, file_name: &str, data: Vec<u8>) -> Result<String, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{LARK_OPEN_API_BASE}/im/v1/images");

        let part = reqwest::multipart::Part::bytes(data)
            .file_name(file_name.to_owned())
            .mime_str("application/octet-stream")
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark image part failed: {e}")))?;
        let form = reqwest::multipart::Form::new()
            .text("image_type", "message")
            .part("image", part);

        let resp: UploadImageResponse = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {token}"))
            .multipart(form)
            .send()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark image upload failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark image upload parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::MessageSendFailed(format!(
                "Lark image upload error (code={}): {}",
                resp.code, resp.msg
            )));
        }
        resp.data
            .map(|d| d.image_key)
            .ok_or_else(|| ChannelError::MessageSendFailed("Lark image upload returned no key".into()))
    }

    /// Upload a file and return its `file_key`.
    ///
    /// `file_type` must be one of `opus`/`mp4`/`pdf`/`doc`/`xls`/`ppt`/`stream`.
    pub async fn upload_file(&self, file_name: &str, file_type: &str, data: Vec<u8>) -> Result<String, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{LARK_OPEN_API_BASE}/im/v1/files");

        let part = reqwest::multipart::Part::bytes(data)
            .file_name(file_name.to_owned())
            .mime_str("application/octet-stream")
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark file part failed: {e}")))?;
        let form = reqwest::multipart::Form::new()
            .text("file_type", file_type.to_owned())
            .text("file_name", file_name.to_owned())
            .part("file", part);

        let resp: UploadFileResponse = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {token}"))
            .multipart(form)
            .send()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark file upload failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark file upload parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::MessageSendFailed(format!(
                "Lark file upload error (code={}): {}",
                resp.code, resp.msg
            )));
        }
        resp.data
            .map(|d| d.file_key)
            .ok_or_else(|| ChannelError::MessageSendFailed("Lark file upload returned no key".into()))
    }

    /// Send a raw message (`msg_type` + JSON `content`) to a chat.
    pub async fn send_raw_message(
        &self,
        chat_id: &str,
        msg_type: &str,
        content: serde_json::Value,
    ) -> Result<SendMessageData, ChannelError> {
        let token = self.get_token().await?;
        let url = format!("{LARK_OPEN_API_BASE}/im/v1/messages?receive_id_type=chat_id");

        let body = SendCardRequest {
            receive_id: chat_id.to_string(),
            msg_type: msg_type.to_string(),
            content: content.to_string(),
        };

        let resp: SendMessageResponse = self
            .client
            .post(&url)
            .header("Authorization", format!("Bearer {token}"))
            .json(&body)
            .send()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark send message failed: {e}")))?
            .json()
            .await
            .map_err(|e| ChannelError::MessageSendFailed(format!("Lark send message parse failed: {e}")))?;

        if resp.code != 0 {
            return Err(ChannelError::MessageSendFailed(format!(
                "Lark send message error (code={}): {}",
                resp.code, resp.msg
            )));
        }
        resp.data
            .ok_or_else(|| ChannelError::MessageSendFailed("Lark send message returned no data".into()))
    }
}

/// Lark's error code for "the app has not been granted the required scope".
pub(crate) const LARK_SCOPE_DENIED_CODE: i64 = 99991672;

/// Format a failed resource download, keeping Lark's error code and message.
///
/// The code is what separates "the app lacks a permission scope" from a
/// transient failure, and the two need very different replies: re-sending the
/// file cannot fix a missing scope.
fn describe_resource_error(status: reqwest::StatusCode, body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    let parsed: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
    let code = parsed.get("code").and_then(serde_json::Value::as_i64);
    let msg = parsed
        .get("msg")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(text.as_ref());
    let msg: String = msg.chars().take(1000).collect();
    match code {
        Some(code) => format!("Lark resource download failed (http={status}, code={code}): {msg}"),
        None => format!("Lark resource download failed (http={status}): {msg}"),
    }
}

/// Whether a Lark API error means the app is missing a permission scope.
pub(crate) fn is_scope_denied(error: &str) -> bool {
    error.contains(&format!("code={LARK_SCOPE_DENIED_CODE}"))
}

/// Extract the console link Lark prints with a scope-denied error.
///
/// The API answers with a ready-made 申请并开通任一权限 link, which beats a
/// hand-built one: it carries the exact scope list Lark wants.
pub(crate) fn grant_url(error: &str) -> Option<String> {
    const PREFIX: &str = "https://open.feishu.cn/app/";
    let start = error.find(PREFIX)?;
    let rest = &error[start..];
    let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
    let url = rest[..end].trim_end_matches(|c: char| {
        !c.is_ascii_alphanumeric() && !matches!(c, '/' | ':' | '?' | '=' | '&' | '.' | ',' | '_' | '-')
    });
    (!url.is_empty()).then(|| url.to_owned())
}

/// Extract the scope names Lark lists as required in an "Access denied" error.
///
/// Lark answers with `One of the following scopes is required: [a, b, c]` and
/// repeats the same list in Chinese, so the last bracketed group holds the
/// scope names.
pub(crate) fn required_scopes(error: &str) -> Vec<String> {
    let Some(open) = error.rfind('[') else {
        return Vec::new();
    };
    let Some(close) = error[open..].find(']').map(|offset| open + offset) else {
        return Vec::new();
    };
    error[open + 1..close]
        .split(',')
        .map(|scope| {
            scope
                .trim()
                .trim_matches(|c| c == '[' || c == ']' || c == '\'')
                .to_owned()
        })
        .filter(|scope| {
            !scope.is_empty()
                && scope
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == ':' || c == '_' || c == '-' || c == '.')
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // -- resource download errors -------------------------------------------

    #[test]
    fn resource_error_keeps_code_and_message() {
        let body = br#"{"code":99991672,"msg":"Access denied."}"#;
        let error = describe_resource_error(reqwest::StatusCode::BAD_REQUEST, body);
        assert!(error.contains("code=99991672"));
        assert!(error.contains("Access denied."));
        assert!(is_scope_denied(&error));
    }

    #[test]
    fn resource_error_without_json_body() {
        let error = describe_resource_error(reqwest::StatusCode::INTERNAL_SERVER_ERROR, b"boom");
        assert!(!is_scope_denied(&error));
        assert!(error.contains("boom"));
    }

    #[test]
    fn required_scopes_read_the_scope_list() {
        let error = "Lark resource download failed (http=400 Bad Request, code=99991672): Access denied. One of the following scopes is required: [im:message.history:readonly, im:message:readonly, im:message].应用尚未开通所需的应用身份权限：[im:message.history:readonly, im:message:readonly, im:message]";
        assert_eq!(
            required_scopes(error),
            vec![
                "im:message.history:readonly".to_owned(),
                "im:message:readonly".to_owned(),
                "im:message".to_owned(),
            ]
        );
    }

    #[test]
    fn required_scopes_absent_yields_nothing() {
        assert!(required_scopes("Lark resource download failed (http=500): boom").is_empty());
    }

    #[test]
    fn grant_url_is_taken_from_the_error() {
        let error = "code=99991672): 应用尚未开通所需的应用身份权限：[im:message]，点击链接申请并开通任一权限即可：https://open.feishu.cn/app/cli_aae2db787e799bd3/auth?q=im:message";
        assert_eq!(
            grant_url(error).as_deref(),
            Some("https://open.feishu.cn/app/cli_aae2db787e799bd3/auth?q=im:message")
        );
        assert!(grant_url("no link here").is_none());
    }

    #[test]
    fn api_stores_credentials() {
        let client = Client::new();
        let api = LarkApi::new(client, "cli_123", "secret_456");
        assert_eq!(api.app_id, "cli_123");
        assert_eq!(api.app_secret, "secret_456");
    }

    #[test]
    fn token_cache_not_expired() {
        let cache = TokenCache {
            token: "test".into(),
            acquired_at: Instant::now(),
            expires_in: Duration::from_secs(7200),
        };
        assert!(!cache.is_expired());
    }

    #[test]
    fn token_cache_expired() {
        let cache = TokenCache {
            token: "test".into(),
            acquired_at: Instant::now() - Duration::from_secs(7200),
            expires_in: Duration::from_secs(7200),
        };
        assert!(cache.is_expired());
    }

    #[test]
    fn token_cache_near_expiry() {
        // Token acquired 6900s ago with 7200s TTL — within 5min margin
        let cache = TokenCache {
            token: "test".into(),
            acquired_at: Instant::now() - Duration::from_secs(6900),
            expires_in: Duration::from_secs(7200),
        };
        assert!(cache.is_expired());
    }
}
