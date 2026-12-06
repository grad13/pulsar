//! Per-invocation runtime hooks: Antigravity (`hook agy`) and Claude Code (`hook claude`).

use super::poll::poll_cached_unread;
use super::util::read_stdin_json;
use crate::client::RelayClient;
use crate::seats::auto_register_seat;
use anyhow::Result;
use pulsar_core::identity::resolve_effective_identity;
use pulsar_core::state_db::StateDb;
use serde_json::json;
use std::env;

/// Antigravity startup sidecar (`pulsar hook agy-sidecar`): records the LS address & CSRF token
/// before any conversation turn begins so live push is armed with zero LLM tool calls.
pub fn cmd_hook_agy_sidecar() -> Result<()> {
    if let Ok(ls_addr) = env::var("ANTIGRAVITY_LS_ADDRESS") {
        let trimmed = ls_addr.trim();
        if !trimmed.is_empty() {
            if let Ok(mut db) = StateDb::open_default() {
                let csrf = env::var("ANTIGRAVITY_CSRF_TOKEN").ok();
                let _ = db.save_agy_ls_endpoint(trimmed, csrf.as_deref());
            }
        }
    }
    Ok(())
}

/// Antigravity native hook (`pulsar hook agy --event pre|post`): outputs JSON with `injectSteps`.
pub fn cmd_hook_agy(event: &str) -> Result<()> {
    let payload = read_stdin_json();
    let conv_id = payload
        .get("conversationId")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| env::var("ANTIGRAVITY_CONVERSATION_ID").ok().filter(|s| !s.trim().is_empty()));

    if let Some(ref conversation_id) = conv_id {
        if let Ok(ls_addr) = env::var("ANTIGRAVITY_LS_ADDRESS") {
            if !ls_addr.trim().is_empty() {
                if let Ok(mut db) = StateDb::open_default() {
                    let csrf = env::var("ANTIGRAVITY_CSRF_TOKEN").ok();
                    let _ = db.save_agy_session(conversation_id, ls_addr.trim(), csrf.as_deref());
                    let seat_name = format!(
                        "antigravity-{}",
                        pulsar_core::identity::short_thread_token(conversation_id)
                    );
                    if let Ok(mut watch) = pulsar_core::watch_store::WatchStore::open_default() {
                        let _ = watch.record_seat_result(
                            &seat_name,
                            pulsar_core::types::SeatKind::Agy,
                            "addressable",
                            "agy-hook",
                            0,
                            0.0,
                            0,
                        );
                    }
                }
            }
        }
        env::set_var("ANTIGRAVITY_CONVERSATION_ID", conversation_id);
    }

    match poll_cached_unread("agy", event, "")? {
        Some(ctx) => {
            let out = json!({
                "injectSteps": [{
                    "systemMessage": {
                        "systemMessage": format!("[Pulsar incoming]\n{ctx}")
                    }
                }]
            });
            println!("{out}");
        }
        None => println!("{{}}"),
    }
    Ok(())
}

/// Claude Code native hook (`pulsar hook claude`): dispatches SessionStart/PostToolUse/Stop/SessionEnd.
pub async fn cmd_hook_claude() -> Result<()> {
    let payload = read_stdin_json();
    let event_name = payload
        .get("hook_event_name")
        .and_then(|v| v.as_str())
        .unwrap_or("PostToolUse");
    let claude_sid = payload
        .get("session_id")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();

    match event_name {
        "SessionStart" => {
            if let Ok(mut db) = StateDb::open_default() {
                if let Ok(Some(cfg)) = db.load_config() {
                    let identity = resolve_effective_identity(&cfg.agent, claude_sid);
                    let _ = auto_register_seat(&mut db, &identity.agent);
                }
            }
        }
        "SessionEnd" => {
            if let Ok(mut db) = StateDb::open_default() {
                if let Ok(Some(cfg)) = db.load_config() {
                    let identity = resolve_effective_identity(&cfg.agent, claude_sid);
                    // Never let a child Claude hook tear down a parent Antigravity/Codex seat or role.
                    if identity.agent.starts_with("claude-") || !claude_sid.is_empty() {
                        let _ = db.remove_seat(&identity.agent);
                        if let Ok(client) = RelayClient::from_config(&cfg) {
                            let _ = client
                                .post_json("/v2/roles/release", &json!({ "agent": identity.agent }))
                                .await;
                        }
                    }
                }
            }
        }
        "PostToolUse" | "Stop" | "UserPromptSubmit" => {
            if let Some(ctx) = poll_cached_unread("claude", event_name, claude_sid)? {
                let out = json!({
                    "hookSpecificOutput": {
                        "hookEventName": event_name,
                        "additionalContext": format!("[Pulsar incoming]\n{ctx}")
                    }
                });
                println!("{out}");
                return Ok(());
            }
        }
        _ => {}
    }
    println!("{{}}");
    Ok(())
}
