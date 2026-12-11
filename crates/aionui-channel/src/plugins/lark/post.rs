//! Rich-text (post) message parsing for the Lark (Feishu) platform.
//!
//! A `message_type: "post"` body is a paragraph array rather than a flat
//! string, optionally wrapped in a locale key. Users who paste text and attach
//! an inline image or file get this message type, so parsing it is what turns
//! "[Unsupported message type: post]" into readable text plus attachments.

/// One embedded image / media reference found inside a post body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PostMediaRef {
    /// `image_key` for `tag:"img"`, `file_key` for `tag:"media"` and for
    /// top-level `files[]` entries.
    pub key: String,
    /// `image` or `file` — passed straight to the message-resource API.
    pub resource_type: &'static str,
    pub file_name: Option<String>,
}

/// Result of parsing a rich-text post body.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ParsedPost {
    /// Plain-text rendering of the post (title + paragraphs).
    pub text: String,
    /// Embedded images and media files, in document order.
    pub media: Vec<PostMediaRef>,
}

/// Parse a `message_type:"post"` content string.
///
/// Tolerant by design: an unparseable or empty body yields empty text and no
/// media rather than failing the whole message, matching the platform's own
/// best-effort handling.
pub(super) fn parse_post_content(content: &str) -> ParsedPost {
    let Ok(root) = serde_json::from_str::<serde_json::Value>(content) else {
        return ParsedPost::default();
    };
    let Some(post) = find_post_body(&root) else {
        return ParsedPost::default();
    };

    let mut media = Vec::new();
    let title = post
        .get("title")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();

    let mut paragraphs = render_post_rows(post.get("content"), &mut media);
    if paragraphs.join("\n").trim().is_empty() {
        let mut fallback_media = Vec::new();
        let fallback = render_post_rows(post.get("content_v2"), &mut fallback_media);
        if !fallback.join("\n").trim().is_empty() {
            paragraphs = fallback;
            media.extend(fallback_media);
        }
    }

    let mut body = paragraphs.join("\n").trim().to_owned();

    // A caption + file message keeps its attachment in a top-level `files[]`
    // array, next to the paragraphs rather than inside them.
    let folders = collect_post_files(post, &mut media);
    if !folders.is_empty() {
        let labels = folders
            .iter()
            .map(|name| format!("[folder: {name}]"))
            .collect::<Vec<_>>()
            .join(" ");
        if !body.is_empty() {
            body.push('\n');
        }
        body.push_str(&labels);
    }

    let text = match (title.is_empty(), body.is_empty()) {
        (false, false) => format!("{title}\n\n{body}"),
        (false, true) => title,
        (true, false) => body,
        (true, true) => String::new(),
    };

    // The same file can be listed both inline and in `files[]`; keep one copy.
    let mut seen = std::collections::HashSet::new();
    media.retain(|item| seen.insert(item.key.clone()));

    ParsedPost { text, media }
}

/// Resolve the post body across the optional locale wrappers.
fn find_post_body(root: &serde_json::Value) -> Option<&serde_json::Value> {
    if is_post_body(root) {
        return Some(root);
    }
    // `{"post": {…}}` — look inside, then treat that as a locale map.
    let post = root.get("post").unwrap_or(root);
    if is_post_body(post) {
        return Some(post);
    }
    // Locale map: `{"zh_cn": {…}}` — first value that looks like a post body.
    post.as_object()?.values().find(|value| is_post_body(value))
}

/// Render one paragraph array into text lines, collecting embedded media.
fn render_post_rows(rows: Option<&serde_json::Value>, media: &mut Vec<PostMediaRef>) -> Vec<String> {
    let Some(rows) = rows.and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    let mut paragraphs = Vec::new();
    for row in rows {
        let Some(elements) = row.as_array() else {
            continue;
        };
        let mut rendered = String::new();
        for element in elements {
            render_post_element(element, &mut rendered, media);
        }
        paragraphs.push(rendered);
    }
    paragraphs
}

/// Collect top-level `files[]` entries as attachments; return folder names.
///
/// Folders are reported instead of attached: Lark's message-resource API
/// cannot download a folder, so a visible placeholder keeps the message
/// honest instead of producing an attachment that always fails to download.
fn collect_post_files(post: &serde_json::Value, media: &mut Vec<PostMediaRef>) -> Vec<String> {
    let Some(files) = post.get("files").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    let mut folders = Vec::new();
    for entry in files {
        let Some(file_key) = entry
            .get("file_key")
            .and_then(serde_json::Value::as_str)
            .filter(|key| !key.is_empty())
        else {
            continue;
        };
        let file_name = entry
            .get("file_name")
            .and_then(serde_json::Value::as_str)
            .filter(|name| !name.is_empty())
            .map(str::to_owned);
        if entry
            .get("is_folder")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        {
            folders.push(file_name.unwrap_or_else(|| file_key.to_owned()));
            continue;
        }
        media.push(PostMediaRef {
            key: file_key.to_owned(),
            resource_type: "file",
            file_name,
        });
    }
    folders
}

fn is_post_body(value: &serde_json::Value) -> bool {
    value.get("content").and_then(serde_json::Value::as_array).is_some()
        || value.get("content_v2").and_then(serde_json::Value::as_array).is_some()
        || value.get("files").and_then(serde_json::Value::as_array).is_some()
}

/// Render one element into `out`, collecting any embedded media it carries.
fn render_post_element(element: &serde_json::Value, out: &mut String, media: &mut Vec<PostMediaRef>) {
    let tag = element.get("tag").and_then(serde_json::Value::as_str).unwrap_or("");
    match tag {
        "text" => {
            if let Some(text) = element.get("text").and_then(serde_json::Value::as_str) {
                out.push_str(text);
            }
        }
        // `content_v2` renders markdown rows as `md` elements.
        "md" => {
            if let Some(text) = element.get("text").and_then(serde_json::Value::as_str) {
                out.push_str(text);
            }
        }
        "a" => {
            let href = element.get("href").and_then(serde_json::Value::as_str).unwrap_or("");
            let label = element.get("text").and_then(serde_json::Value::as_str).unwrap_or(href);
            if !href.is_empty() && href != label {
                out.push_str(&format!("{label} ({href})"));
            } else {
                out.push_str(label);
            }
        }
        "at" => {
            if let Some(name) = element.get("user_name").and_then(serde_json::Value::as_str) {
                out.push_str(&format!("@{name}"));
            }
        }
        "img" => {
            if let Some(key) = element.get("image_key").and_then(serde_json::Value::as_str)
                && !key.is_empty()
            {
                media.push(PostMediaRef {
                    key: key.to_owned(),
                    resource_type: "image",
                    file_name: None,
                });
            }
            out.push_str("[image]");
        }
        "file" | "media" => {
            if let Some(key) = element.get("file_key").and_then(serde_json::Value::as_str)
                && !key.is_empty()
            {
                media.push(PostMediaRef {
                    key: key.to_owned(),
                    resource_type: "file",
                    file_name: element
                        .get("file_name")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned),
                });
            }
            out.push_str("[media]");
        }
        "br" => out.push('\n'),
        // emotion / hr / code / etc. — fall back to their text, if any.
        _ => {
            tracing::info!(tag, "Unrecognized Lark post element");
            if element.get("file_key").and_then(serde_json::Value::as_str).is_some() {
                tracing::warn!(tag, "Unrecognized Lark post element contains a file key");
            }
            for key in ["text", "emoji", "emoji_type", "content"] {
                if let Some(value) = element.get(key).and_then(serde_json::Value::as_str)
                    && !value.is_empty()
                {
                    out.push_str(value);
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // -- parse_post_content ---------------------------------------------------

    #[test]
    fn post_renders_title_and_styled_text() {
        // Body mirrors a real `message_type:"post"` payload: title + paragraph
        // arrays of tagged elements.
        let content = json!({
            "title": "Daily Plan",
            "content": [[
                { "tag": "text", "text": "Bold", "style": { "bold": true } },
                { "tag": "text", "text": " and " },
                { "tag": "a", "text": "Docs", "href": "https://example.com" }
            ]]
        })
        .to_string();
        let parsed = parse_post_content(&content);
        assert_eq!(parsed.text, "Daily Plan\n\nBold and Docs (https://example.com)");
        assert!(parsed.media.is_empty());
    }

    #[test]
    fn post_collects_embedded_image_and_media() {
        // The exact shape that produced "[Unsupported message type: post]":
        // text plus an inline file, which Lark delivers as a `post`.
        let content = json!({
            "title": "",
            "content": [
                [{ "tag": "text", "text": "帮我总结" }],
                [{ "tag": "media", "file_key": "file_v3_1", "file_name": "全文翻译.pdf" }]
            ]
        })
        .to_string();
        let parsed = parse_post_content(&content);
        let file_post = parse_post_content(&content.replace("\"media\"", "\"file\""));
        assert_eq!(file_post.media.len(), 1);
        assert_eq!(file_post.media[0].key, "file_v3_1");
        assert_eq!(parsed.text, "帮我总结\n[media]");
        assert_eq!(parsed.media.len(), 1);
        assert_eq!(parsed.media[0].key, "file_v3_1");
        assert_eq!(parsed.media[0].resource_type, "file");
        assert_eq!(parsed.media[0].file_name.as_deref(), Some("全文翻译.pdf"));
    }

    #[test]
    fn post_image_element_uses_image_resource_type() {
        let content = json!({
            "content": [[{ "tag": "img", "image_key": "img_v3_1" }]]
        })
        .to_string();
        let parsed = parse_post_content(&content);
        assert_eq!(parsed.media.len(), 1);
        assert_eq!(parsed.media[0].resource_type, "image");
    }

    #[test]
    fn post_supports_locale_wrappers() {
        let by_locale = json!({
            "zh_cn": { "title": "标题", "content": [[{ "tag": "text", "text": "内容" }]] }
        })
        .to_string();
        assert_eq!(parse_post_content(&by_locale).text, "标题\n\n内容");

        let by_post = json!({
            "post": { "zh_cn": { "title": "", "content": [[{ "tag": "text", "text": "body" }]] } }
        })
        .to_string();
        assert_eq!(parse_post_content(&by_post).text, "body");
    }

    #[test]
    fn post_unparseable_body_is_tolerated() {
        // Never fail the whole message on a malformed body.
        let parsed = parse_post_content("not json");
        assert!(parsed.text.is_empty());
        assert!(parsed.media.is_empty());
    }

    #[test]
    fn post_reads_top_level_file_next_to_caption() {
        // Exact payload Lark delivers for "caption + one local file": the
        // attachment sits in a top-level `files[]` array, NOT inside the
        // paragraph rows, so reading only `content` drops it silently.
        let content = json!({
            "title": "",
            "content": [[{ "tag": "text", "text": "这是啥" }]],
            "content_v2": [[{ "tag": "text", "text": "这是啥" }]],
            "files": [{
                "file_key": "file_v3_00187_5b2c-1111-2222-3333-444455556666",
                "file_name": "bewly-settings.json",
                "is_folder": false
            }]
        })
        .to_string();
        let parsed = parse_post_content(&content);
        assert_eq!(parsed.text, "这是啥");
        assert_eq!(parsed.media.len(), 1);
        assert_eq!(parsed.media[0].key, "file_v3_00187_5b2c-1111-2222-3333-444455556666");
        assert_eq!(parsed.media[0].resource_type, "file");
        assert_eq!(parsed.media[0].file_name.as_deref(), Some("bewly-settings.json"));
    }

    #[test]
    fn post_reads_file_only_message() {
        // A file sent on its own: paragraphs are empty, `files[]` carries it.
        let content = json!({
            "title": "",
            "content": [[]],
            "files": [{
                "file_key": "file_v3_00187_f3b6819e-8767-4a37-b72f-8fe755017b0g",
                "file_name": "bewly-settings.json",
                "is_folder": false
            }]
        })
        .to_string();
        let parsed = parse_post_content(&content);
        assert!(parsed.text.is_empty());
        assert_eq!(parsed.media.len(), 1);
        assert_eq!(parsed.media[0].resource_type, "file");
        assert_eq!(parsed.media[0].file_name.as_deref(), Some("bewly-settings.json"));
    }

    #[test]
    fn post_folder_entry_becomes_text_not_attachment() {
        // Lark cannot download a folder (the resource API answers 40009), so
        // a folder must not become an attachment that always fails.
        let content = json!({
            "title": "",
            "content": [[{ "tag": "text", "text": "看下这个" }]],
            "files": [{
                "file_key": "fldcnXXXX",
                "file_name": "设计稿",
                "is_folder": true
            }]
        })
        .to_string();
        let parsed = parse_post_content(&content);
        assert!(parsed.media.is_empty());
        assert_eq!(parsed.text, "看下这个\n[folder: 设计稿]");
    }

    #[test]
    fn post_dedupes_file_listed_inline_and_in_files() {
        let content = json!({
            "title": "",
            "content": [[{ "tag": "media", "file_key": "file_v3_1", "file_name": "a.pdf" }]],
            "files": [{ "file_key": "file_v3_1", "file_name": "a.pdf", "is_folder": false }]
        })
        .to_string();
        let parsed = parse_post_content(&content);
        assert_eq!(parsed.media.len(), 1);
        assert_eq!(parsed.media[0].key, "file_v3_1");
    }

    #[test]
    fn post_falls_back_to_content_v2() {
        let content = json!({
            "title": "",
            "content": [[]],
            "content_v2": [[{ "tag": "md", "text": "**粗体**" }]]
        })
        .to_string();
        let parsed = parse_post_content(&content);
        assert_eq!(parsed.text, "**粗体**");
        assert!(parsed.media.is_empty());
    }
}
