//! Project-scoped SessionStart hook: seat registration, role claim (with dead-seat reclaim), stocked-message replay.

use super::util::read_stdin_json;
use crate::client::{require_config, ApiFailure, RelayClient};
use crate::commands::{format_message_line, parse_wire_messages};
use crate::seats::{auto_register_seat, seat_is_alive};
use anyhow::Result;
use pulsar_core::identity::resolve_effective_identity;
use pulsar_core::policy::{
    expand_role_name, role_claim_guidance, role_subscription_topic, validate_role_name,
};
use pulsar_core::state_db::StateDb;
use serde_json::json;
use std::env;

/// Project-scoped SessionStart hook (`pulsar hook session-start --role <role>`).
pub async fn cmd_hook_session_start(role_opt: Option<&str>) -> Result<()> {
    let payload = read_stdin_json();
    let conv_id = payload
        .get("conversationId")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| env::var("ANTIGRAVITY_CONVERSATION_ID").ok().filter(|s| !s.trim().is_empty()));
    let claude_sid = payload
        .get("session_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| env::var("CLAUDE_SESSION_ID").ok().filter(|s| !s.trim().is_empty()));
    let codex_tid = env::var("CODEX_THREAD_ID").ok().filter(|s| !s.trim().is_empty());
    let is_agy = conv_id.is_some() || (claude_sid.is_none() && codex_tid.is_none());

    if let Some(ref conversation_id) = conv_id {
        env::set_var("ANTIGRAVITY_CONVERSATION_ID", conversation_id);
        if let Ok(ls_addr) = env::var("ANTIGRAVITY_LS_ADDRESS") {
            if !ls_addr.trim().is_empty() {
                if let Ok(mut db) = StateDb::open_default() {
                    let csrf = env::var("ANTIGRAVITY_CSRF_TOKEN").ok();
                    let _ = db.save_agy_session(conversation_id, ls_addr.trim(), csrf.as_deref());
                }
            }
        }
    }

    let emit = |msg: &str| {
        if is_agy {
            if msg.is_empty() {
                println!("{{}}");
            } else {
                println!(
                    "{}",
                    json!({"injectSteps": [{"systemMessage": {"systemMessage": msg}}]})
                );
            }
        } else if !msg.is_empty() {
            println!("{msg}");
        }
    };

    let mut db = StateDb::open_default()?;
    let Ok(cfg) = require_config(&db) else {
        emit("");
        return Ok(());
    };
    let identity = resolve_effective_identity(&cfg.agent, claude_sid.as_deref().unwrap_or(""));
    let _ = auto_register_seat(&mut db, &identity.agent);

    let env_role = env::var("PULSAR_ROLE").ok();
    let effective_role_opt = env_role
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| role_opt.map(str::trim).filter(|s| !s.is_empty()));
    let Some(role_raw) = effective_role_opt else {
        emit("");
        return Ok(());
    };
    let role = validate_role_name(&expand_role_name(role_raw, &identity.agent))?;
    let client = RelayClient::from_config(&cfg)?;

    let body = json!({
        "role": role,
        "agent": identity.agent,
        "base_agent": identity.base_agent,
        "takeover": false,
    });
    let (resp, note) = match client.post_json("/v2/roles/claim", &body).await {
        Ok(r) => (Some(r), String::new()),
        Err(e) => {
            if let Some(api_err) = e.downcast_ref::<ApiFailure>() {
                if api_err.status == 409 && api_err.code == "role-occupied" {
                    let holder = api_err
                        .body
                        .pointer("/error/holder")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let dead_local = db
                        .list_seats()
                        .ok()
                        .and_then(|list| list.into_iter().find(|s| s.name == holder))
                        .is_some_and(|s| !seat_is_alive(&db, &s));
                    if dead_local {
                        let _ = db.remove_seat(holder);
                        let mut take_body = body.clone();
                        take_body["takeover"] = json!(true);
                        match client.post_json("/v2/roles/claim", &take_body).await {
                            Ok(r) => (Some(r), format!("reclaimed from dead seat '{holder}'")),
                            Err(_) => (None, format!("already held by '{holder}'")),
                        }
                    } else {
                        (
                            None,
                            format!(
                                "already held by '{}'",
                                if holder.is_empty() { "another session" } else { holder }
                            ),
                        )
                    }
                } else {
                    emit("");
                    return Ok(());
                }
            } else {
                emit("");
                return Ok(());
            }
        }
    };

    let Some(page) = resp else {
        emit(&format!(
            "[Pulsar] Role '{role}' is {note}; standing by as '{}' without takeover.",
            identity.agent
        ));
        return Ok(());
    };

    if let Some(topic) = role_subscription_topic(&role) {
        let _ = db.add_subscription(topic);
    }

    let generation = page.get("generation").and_then(|v| v.as_i64()).unwrap_or(0);
    let next_seq = page
        .get("next_seq")
        .or_else(|| page.get("delivered_seq"))
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let stocked = page
        .get("stocked_messages")
        .map(parse_wire_messages)
        .unwrap_or_default();
    if !stocked.is_empty() && generation > 0 {
        let _ = client
            .post_json(
                "/v2/roles/ack",
                &json!({"role": role, "agent": identity.agent, "generation": generation, "seq": next_seq}),
            )
            .await;
    }

    let suffix = if note.is_empty() {
        String::new()
    } else {
        format!(" ({note})")
    };
    let mut lines = vec![format!("[Pulsar] Claimed role '{role}' as '{}'{suffix}.", identity.agent)];
    let guidance = role_claim_guidance(&role);
    if !guidance.is_empty() {
        lines.push(guidance.to_string());
    }
    if !stocked.is_empty() {
        lines.push("--- Queued messages ---".to_string());
        for message in stocked.iter().take(20) {
            lines.push(format_message_line(&role, message));
        }
    }
    emit(&lines.join("\n"));
    Ok(())
}
