//! Parser for the `[AIONUI_CHANNEL_SEND]` block an agent appends to its reply to
//! deliver a local file or image back to the chat.
//!
//! The block was introduced in the desktop's Node channel layer
//! (`channelSendProtocol.ts`) and lost when the channel stack moved into this
//! crate. The builtin skill `channel-file-send` still teaches agents to emit it,
//! so the wire format below is the compatibility contract — do not change it.
//!
//! ```text
//! [AIONUI_CHANNEL_SEND]
//! {"type":"image","path":"./output/chart.png","caption":"Chart ready"}
//! [/AIONUI_CHANNEL_SEND]
//! ```

use std::path::{Path, PathBuf};

use serde::Deserialize;

/// Opening marker of a channel-send block.
pub const CHANNEL_SEND_START: &str = "[AIONUI_CHANNEL_SEND]";
/// Closing marker of a channel-send block.
pub const CHANNEL_SEND_END: &str = "[/AIONUI_CHANNEL_SEND]";

/// Upper bound on a delivered file, matching the desktop's 200 MiB limit.
pub const MAX_MEDIA_BYTES: u64 = 200 * 1024 * 1024;

/// Declared media kind of a channel-send action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelMediaKind {
    Image,
    File,
}

/// A parsed but not yet validated channel-send action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelMediaRequest {
    pub kind: ChannelMediaKind,
    /// Path exactly as the agent wrote it — absolute, or relative to the
    /// conversation workspace.
    pub path: String,
    pub file_name: Option<String>,
    pub caption: Option<String>,
}

/// Why a validated action was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelMediaRejectReason {
    /// No conversation workspace was available to anchor a relative path.
    WorkspaceUnavailable,
    /// The resolved path does not exist.
    NotFound,
    /// The resolved path is outside every allowed root.
    OutsideAllowed,
    /// The resolved path exists but is not a regular file.
    NotFile,
    /// The file exceeds [`MAX_MEDIA_BYTES`].
    TooLarge,
}

/// A rejected channel-send action, kept so the caller can tell the user.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedChannelMedia {
    pub kind: ChannelMediaKind,
    pub path: String,
    pub file_name: Option<String>,
    pub reason: ChannelMediaRejectReason,
}

/// A validated channel-send action ready to be delivered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedChannelMedia {
    pub kind: ChannelMediaKind,
    /// Canonical, existing regular file.
    pub path: PathBuf,
    pub file_name: String,
    pub caption: Option<String>,
}

/// Text with channel-send blocks removed, plus the actions they carried.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ChannelSendExtract {
    pub visible_text: String,
    pub actions: Vec<ChannelMediaRequest>,
}

/// Wire shape of one block's JSON body.
#[derive(Deserialize)]
struct RawChannelMedia {
    #[serde(rename = "type")]
    kind: String,
    path: String,
    /// The desktop contract and the `channel-file-send` skill both spell this
    /// `fileName` (camelCase); `file_name` is accepted too for tolerance.
    #[serde(default, rename = "fileName", alias = "file_name")]
    file_name: Option<String>,
    #[serde(default)]
    caption: Option<String>,
}

/// Split `content` into visible text and channel-send actions.
///
/// A block whose body is not a valid action is left untouched in the visible
/// text: showing a stray marker is ugly, but swallowing the agent's words is
/// worse.
pub fn extract_channel_send_protocol(content: &str) -> ChannelSendExtract {
    let mut visible = String::with_capacity(content.len());
    let mut actions = Vec::new();

    let mut rest = content;
    while let Some(start) = rest.find(CHANNEL_SEND_START) {
        let after_start = &rest[start + CHANNEL_SEND_START.len()..];
        let Some(end) = after_start.find(CHANNEL_SEND_END) else {
            // Unterminated block: keep the remainder verbatim.
            break;
        };
        let body = after_start[..end].trim();
        match parse_raw_action(body) {
            Some(action) => {
                visible.push_str(&rest[..start]);
                actions.push(action);
            }
            None => {
                // Not an action: keep the whole block in the visible text.
                let block_end = start + CHANNEL_SEND_START.len() + end + CHANNEL_SEND_END.len();
                visible.push_str(&rest[..block_end]);
            }
        }
        rest = &after_start[end + CHANNEL_SEND_END.len()..];
    }
    visible.push_str(rest);

    ChannelSendExtract {
        visible_text: normalize_visible_text(&visible),
        actions,
    }
}

fn parse_raw_action(body: &str) -> Option<ChannelMediaRequest> {
    let raw: RawChannelMedia = serde_json::from_str(body).ok()?;
    let kind = match raw.kind.as_str() {
        "image" => ChannelMediaKind::Image,
        "file" => ChannelMediaKind::File,
        _ => return None,
    };
    let path = raw.path.trim();
    if path.is_empty() {
        return None;
    }
    Some(ChannelMediaRequest {
        kind,
        path: path.to_owned(),
        file_name: non_empty(raw.file_name),
        caption: non_empty(raw.caption),
    })
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.map(|v| v.trim().to_owned()).filter(|v| !v.is_empty())
}

/// Collapse runs of blank lines the removed blocks leave behind.
fn normalize_visible_text(content: &str) -> String {
    let mut out = String::with_capacity(content.len());
    let mut blank_run = 0usize;
    for line in content.lines() {
        if line.trim().is_empty() {
            blank_run += 1;
            if blank_run > 1 {
                continue;
            }
        } else {
            blank_run = 0;
        }
        out.push_str(line);
        out.push('\n');
    }
    out.trim().to_owned()
}

/// Validate parsed actions against the filesystem.
///
/// Relative paths resolve against `workspace_root`; absolute paths are used
/// as-is. Every resolved file must canonicalize inside one of `allowed_roots`,
/// be a regular file, and fit [`MAX_MEDIA_BYTES`]. Returns the accepted media
/// and, separately, the rejected actions with their reason.
pub fn resolve_channel_send_media(
    actions: Vec<ChannelMediaRequest>,
    workspace_root: Option<&Path>,
    allowed_roots: &[PathBuf],
) -> (Vec<ResolvedChannelMedia>, Vec<RejectedChannelMedia>) {
    let canonical_roots: Vec<PathBuf> = allowed_roots
        .iter()
        .filter_map(|root| root.canonicalize().ok())
        .collect();
    // The workspace must also be an allowed root, even when the caller did not
    // list it (the agent normally writes inside its own workspace).
    let mut canonical_roots = canonical_roots;
    if let Some(root) = workspace_root.and_then(|r| r.canonicalize().ok())
        && !canonical_roots.contains(&root)
    {
        canonical_roots.push(root);
    }

    let mut accepted = Vec::new();
    let mut rejected = Vec::new();

    for action in actions {
        match resolve_one(&action, workspace_root, &canonical_roots) {
            Ok(media) => accepted.push(media),
            Err(reason) => rejected.push(RejectedChannelMedia {
                kind: action.kind,
                path: action.path,
                file_name: action.file_name,
                reason,
            }),
        }
    }

    (accepted, rejected)
}

/// Validate a single request. `canonical_roots` must already be canonical.
fn resolve_one(
    action: &ChannelMediaRequest,
    workspace_root: Option<&Path>,
    canonical_roots: &[PathBuf],
) -> Result<ResolvedChannelMedia, ChannelMediaRejectReason> {
    let raw_path = Path::new(&action.path);
    let candidate = if raw_path.is_absolute() {
        raw_path.to_path_buf()
    } else {
        match workspace_root {
            Some(root) => root.join(raw_path),
            None => return Err(ChannelMediaRejectReason::WorkspaceUnavailable),
        }
    };

    if !candidate.exists() {
        return Err(ChannelMediaRejectReason::NotFound);
    }
    let canonical = candidate
        .canonicalize()
        .map_err(|_| ChannelMediaRejectReason::NotFound)?;

    if !canonical_roots.iter().any(|root| canonical.starts_with(root)) {
        return Err(ChannelMediaRejectReason::OutsideAllowed);
    }

    let meta = std::fs::metadata(&canonical).map_err(|_| ChannelMediaRejectReason::NotFound)?;
    if !meta.is_file() {
        return Err(ChannelMediaRejectReason::NotFile);
    }
    if meta.len() > MAX_MEDIA_BYTES {
        return Err(ChannelMediaRejectReason::TooLarge);
    }

    let file_name = action
        .file_name
        .clone()
        .or_else(|| canonical.file_name().map(|n| n.to_string_lossy().into_owned()))
        .unwrap_or_else(|| "file".to_owned());

    Ok(ResolvedChannelMedia {
        kind: action.kind,
        path: canonical,
        file_name,
        caption: action.caption.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "aionui-channel-send-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn extracts_image_block_and_strips_it() {
        let content = "Here is your chart.\n\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"image\",\"path\":\"./output/chart.png\",\"caption\":\"Chart\"}\n[/AIONUI_CHANNEL_SEND]";
        let out = extract_channel_send_protocol(content);
        assert_eq!(out.visible_text, "Here is your chart.");
        assert_eq!(out.actions.len(), 1);
        assert_eq!(out.actions[0].kind, ChannelMediaKind::Image);
        assert_eq!(out.actions[0].path, "./output/chart.png");
        assert_eq!(out.actions[0].caption.as_deref(), Some("Chart"));
    }

    #[test]
    fn extracts_file_block_with_file_name() {
        let content = "[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"./r.pdf\",\"file_name\":\"report.pdf\"}\n[/AIONUI_CHANNEL_SEND]";
        let out = extract_channel_send_protocol(content);
        assert!(out.visible_text.is_empty());
        assert_eq!(out.actions[0].kind, ChannelMediaKind::File);
        assert_eq!(out.actions[0].file_name.as_deref(), Some("report.pdf"));
    }

    #[test]
    fn extracts_file_block_with_camel_case_file_name() {
        // The skill and the original desktop parser both emit `fileName`.
        let content = "[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"./r.pdf\",\"fileName\":\"report.pdf\"}\n[/AIONUI_CHANNEL_SEND]";
        let out = extract_channel_send_protocol(content);
        assert!(out.visible_text.is_empty());
        assert_eq!(out.actions[0].file_name.as_deref(), Some("report.pdf"));
    }

    #[test]
    fn extracts_multiple_blocks() {
        let content = "Done.\n\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"image\",\"path\":\"a.png\"}\n[/AIONUI_CHANNEL_SEND]\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"file\",\"path\":\"b.pdf\"}\n[/AIONUI_CHANNEL_SEND]";
        let out = extract_channel_send_protocol(content);
        assert_eq!(out.visible_text, "Done.");
        assert_eq!(out.actions.len(), 2);
    }

    #[test]
    fn keeps_block_when_body_is_not_an_action() {
        let content = "text\n[AIONUI_CHANNEL_SEND]\nnot json\n[/AIONUI_CHANNEL_SEND]";
        let out = extract_channel_send_protocol(content);
        assert!(out.actions.is_empty());
        assert!(out.visible_text.contains("not json"));
    }

    #[test]
    fn keeps_unterminated_block_verbatim() {
        let content = "text\n[AIONUI_CHANNEL_SEND]\n{\"type\":\"image\",\"path\":\"a.png\"}";
        let out = extract_channel_send_protocol(content);
        assert!(out.actions.is_empty());
        assert!(out.visible_text.contains(CHANNEL_SEND_START));
    }

    #[test]
    fn rejects_unknown_type() {
        let content = "[AIONUI_CHANNEL_SEND]\n{\"type\":\"video\",\"path\":\"a.mp4\"}\n[/AIONUI_CHANNEL_SEND]";
        let out = extract_channel_send_protocol(content);
        assert!(out.actions.is_empty());
    }

    #[test]
    fn resolves_relative_path_inside_workspace() {
        let root = temp_dir("ok");
        fs::write(root.join("chart.png"), b"x").unwrap();

        let (accepted, rejected) = resolve_channel_send_media(
            vec![ChannelMediaRequest {
                kind: ChannelMediaKind::Image,
                path: "chart.png".into(),
                file_name: None,
                caption: None,
            }],
            Some(root.as_path()),
            &[],
        );

        assert!(rejected.is_empty());
        assert_eq!(accepted.len(), 1);
        assert_eq!(accepted[0].file_name, "chart.png");
        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn rejects_missing_file() {
        let root = temp_dir("missing");
        let (accepted, rejected) = resolve_channel_send_media(
            vec![ChannelMediaRequest {
                kind: ChannelMediaKind::File,
                path: "nope.pdf".into(),
                file_name: None,
                caption: None,
            }],
            Some(root.as_path()),
            &[],
        );
        assert!(accepted.is_empty());
        assert_eq!(rejected[0].reason, ChannelMediaRejectReason::NotFound);
        fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn rejects_relative_path_without_workspace() {
        let (accepted, rejected) = resolve_channel_send_media(
            vec![ChannelMediaRequest {
                kind: ChannelMediaKind::File,
                path: "a.pdf".into(),
                file_name: None,
                caption: None,
            }],
            None,
            &[],
        );
        assert!(accepted.is_empty());
        assert_eq!(rejected[0].reason, ChannelMediaRejectReason::WorkspaceUnavailable);
    }

    #[test]
    fn rejects_absolute_path_outside_allowed_roots() {
        let root = temp_dir("outside");
        let other = temp_dir("other");
        let file = other.join("secret.txt");
        fs::write(&file, b"secret").unwrap();

        let (accepted, rejected) = resolve_channel_send_media(
            vec![ChannelMediaRequest {
                kind: ChannelMediaKind::File,
                path: file.to_string_lossy().into_owned(),
                file_name: None,
                caption: None,
            }],
            Some(root.as_path()),
            &[],
        );
        assert!(accepted.is_empty());
        assert_eq!(rejected[0].reason, ChannelMediaRejectReason::OutsideAllowed);
        fs::remove_dir_all(&root).ok();
        fs::remove_dir_all(&other).ok();
    }

    #[test]
    fn rejects_directory() {
        let root = temp_dir("dir");
        fs::create_dir_all(root.join("sub")).unwrap();
        let (accepted, rejected) = resolve_channel_send_media(
            vec![ChannelMediaRequest {
                kind: ChannelMediaKind::File,
                path: "sub".into(),
                file_name: None,
                caption: None,
            }],
            Some(root.as_path()),
            &[],
        );
        assert!(accepted.is_empty());
        assert_eq!(rejected[0].reason, ChannelMediaRejectReason::NotFile);
        fs::remove_dir_all(&root).ok();
    }
}
