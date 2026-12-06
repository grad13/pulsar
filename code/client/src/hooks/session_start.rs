//! Project-scoped SessionStart hook: seat registration, role claim (with dead-seat reclaim), stocked-message replay.

use super::util::read_stdin_json;
use crate::client::{require_config, ApiFailure, RelayClient};
use crate::commands::unread::format_action_required_unread;
use crate::commands::{load_role_holders_cached, parse_wire_messages};
use crate::seats::{auto_register_seat, seat_is_alive};
use anyhow::Result;
use pulsar_core::identity::resolve_effective_identity;
use pulsar_core::policy::{
    expand_role_name, role_claim_guidance, role_subscription_topic, validate_role_name,
};
use pulsar_core::state_db::StateDb;
use pulsar_core::types::{CursorBucket, ServerSeq};
use pulsar_core::watch_store::WatchStore;
use serde_json::json;
use std::env;

/// Seeds `TakeCursors` for a brand-new seat from `WatchStore`'s `notify_cursors` so
/// subsequent `PreInvocation` hooks and cred-recovery replay only deliver messages that
/// arrived after this session started (never replaying ancient history).
fn seed_take_cursors_from_watch(db: &mut StateDb, watch: &WatchStore, agent: &str) {
    let instance_id = match watch.latest_cursor_instance() {
        Ok(Some(id)) => id,
        _ => match db.current_instance_id() {
            Ok(Some(id)) if !id.is_empty() => id,
            _ => return,
        },
    };
    let Ok(teams) = db.effective_monitored_teams() else {
        return;
    };
    let Ok(cursors) = watch.load_cursors(&instance_id, &teams) else {
        return;
    };
    let _ = db.set_current_instance(&instance_id);
    for (team, seq) in cursors {
        if seq.0 <= 0 {
            continue;
        }
        for bucket in [CursorBucket::TakeCursors, CursorBucket::Cursors] {
            let existing = db
                .get_hub_cursor(&instance_id, bucket, &team, agent)
                .unwrap_or(ServerSeq(0));
            if existing.0 == 0 {
                let _ = db.set_hub_cursor(&instance_id, bucket, &team, agent, seq);
            }
        }
    }
}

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
    if let Some(ref conversation_id) = conv_id {
        let _ = crate::seats::resolve_agy_session_from_ls(&mut db, conversation_id);
    }
    let Ok(cfg) = require_config(&db) else {
        emit("");
        return Ok(());
    };
    let identity = resolve_effective_identity(&cfg.agent, claude_sid.as_deref().unwrap_or(""));
    let _ = auto_register_seat(&mut db, &identity.agent);
    if let Ok(watch) = WatchStore::open_default() {
        seed_take_cursors_from_watch(&mut db, &watch, &identity.agent);
    }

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

    let gen = page.get("generation").and_then(|v| v.as_i64()).unwrap_or(1);
    if let Ok(mut watch) = WatchStore::open_default() {
        let _ = watch.upsert_role_holder(&role, &identity.agent, gen, true);
    }
    if let Some(topic) = role_subscription_topic(&role) {
        let _ = db.add_subscription(topic);
        crate::seats::ensure_seat_topic(&mut db, &identity.agent, topic);
        if let Ok(watch) = WatchStore::open_default() {
            seed_take_cursors_from_watch(&mut db, &watch, &identity.agent);
        }
    }

    let stocked = page
        .get("stocked_messages")
        .map(parse_wire_messages)
        .unwrap_or_default();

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
        let holders = load_role_holders_cached();
        lines.push(format_action_required_unread(
            &format!("role '{role}'"),
            &stocked,
            &holders,
        ));
    }
    emit(&lines.join("\n"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn test_temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "pulsar-session-start-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn ls_endpoints_roundtrip_and_remove() {
        let dir = test_temp_dir("ls-ep");
        let mut db = StateDb::open(dir.join("pulsar.sqlite")).unwrap();
        db.save_agy_ls_endpoint("localhost:50000", Some("tok-a")).unwrap();
        let list = db.list_agy_ls_endpoints().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].ls_address, "localhost:50000");
        assert_eq!(list[0].csrf_token.as_deref(), Some("tok-a"));
        db.remove_agy_ls_endpoint(&list[0].ls_address).unwrap();
        assert!(db.list_agy_ls_endpoints().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn seed_take_cursors_initializes_zero_cursors_without_overwriting_existing() {
        let dir = test_temp_dir("seed");
        let mut db = StateDb::open(dir.join("pulsar.sqlite")).unwrap();
        db.add_subscription("pulsar").unwrap();
        db.add_subscription("general").unwrap();
        db.set_current_instance("inst-1").unwrap();
        db.set_hub_cursor("inst-1", CursorBucket::TakeCursors, "general", "agy-1", ServerSeq(5))
            .unwrap();

        let mut watch = WatchStore::open(dir.join("watch.sqlite")).unwrap();
        watch.save_cursor("inst-1", "pulsar", ServerSeq(277)).unwrap();
        watch.save_cursor("inst-1", "general", ServerSeq(40)).unwrap();

        seed_take_cursors_from_watch(&mut db, &watch, "agy-1");

        assert_eq!(
            db.get_hub_cursor("inst-1", CursorBucket::TakeCursors, "pulsar", "agy-1").unwrap(),
            ServerSeq(277)
        );
        assert_eq!(
            db.get_hub_cursor("inst-1", CursorBucket::TakeCursors, "general", "agy-1").unwrap(),
            ServerSeq(5)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
