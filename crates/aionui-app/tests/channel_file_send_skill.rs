//! Content guard for the `channel-file-send` opt-in skill.
//!
//! This skill is the only verified mechanism by which a channel conversation's
//! agent learns the `[AIONUI_CHANNEL_SEND]` protocol. The backend parser
//! (`aionui-channel::channel_send_protocol`) and every plugin's outbound media
//! path are wired to it, but none of that fires unless the agent emits the block
//! exactly as documented here. If the body drifts from the parser, outbound
//! files silently stop working while every unit test stays green — so the wire
//! contract is asserted here.

use std::path::PathBuf;

fn skill_body() -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("assets/builtin-skills/channel-file-send/SKILL.md");
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
}

#[test]
fn the_skill_declares_the_name_the_resolver_will_discover() {
    let body = skill_body();
    assert!(body.starts_with("---\n"), "front matter is required");
    assert!(body.contains("name: channel-file-send"), "{body}");
    assert!(body.contains("description:"), "{body}");
}

#[test]
fn the_skill_documents_the_protocol_markers_the_parser_matches() {
    let body = skill_body();
    // These two literals must match `channel_send_protocol.rs` byte for byte.
    assert!(body.contains("[AIONUI_CHANNEL_SEND]"), "{body}");
    assert!(body.contains("[/AIONUI_CHANNEL_SEND]"), "{body}");
}

#[test]
fn the_skill_documents_both_action_types_the_parser_accepts() {
    let body = skill_body();
    assert!(body.contains("\"type\":\"image\""), "{body}");
    assert!(body.contains("\"type\":\"file\""), "{body}");
}

#[test]
fn the_skill_uses_the_camel_case_file_name_the_parser_reads() {
    // The parser accepts `fileName` (and the legacy `file_name` alias), but the
    // primary documented spelling must stay `fileName` to match the desktop
    // contract this protocol was ported from.
    let body = skill_body();
    assert!(body.contains("\"fileName\""), "{body}");
}

#[test]
fn the_skill_states_the_non_negotiable_rules() {
    let prose = skill_body().split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(prose.contains("must point to a real local file"), "{prose}");
    assert!(
        prose.contains("Use relative paths when the file is inside the workspace"),
        "{prose}"
    );
    assert!(
        prose.contains("Do not say the file was sent if you did not emit the protocol block"),
        "{prose}"
    );
}
