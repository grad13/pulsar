//! Role, `hello`, and `sub` commands.

use super::unread::{fetch_unread_for_hello, print_action_required_unread};
use super::parse_wire_messages;
use crate::client::{require_config, ApiFailure, RelayClient};
use anyhow::{bail, Result};
use pulsar_core::identity::{infer_topics_from_cwd, resolve_effective_identity};
use pulsar_core::policy::{
    expand_role_name, now_utc, role_claim_guidance, role_subscription_topic, validate_role_name,
    validate_subtopic_syntax, validate_team,
};
use pulsar_core::state_db::StateDb;
use pulsar_core::types::WireMessage;
use serde_json::{json, Value};
use std::env;
use uuid::Uuid;

pub async fn cmd_role_claim(role_raw: &str, takeover: bool, ttl_hours: u64) -> Result<()> {
    let (role, stocked) = claim_role_inner(role_raw, takeover, ttl_hours).await?;
    print_action_required_unread(&format!("role '{role}'"), &stocked);
    Ok(())
}

async fn claim_role_inner(
    role_raw: &str,
    takeover: bool,
    ttl_hours: u64,
) -> Result<(String, Vec<WireMessage>)> {
    let mut db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    let expanded = expand_role_name(role_raw, &identity.agent);
    let role = validate_role_name(&expanded)?;
    let client = RelayClient::from_config(&cfg)?;

    let claim_body = |takeover_flag: bool| {
        json!({
            "role": role,
            "agent": identity.agent,
            "base_agent": identity.base_agent,
            "takeover": takeover_flag,
            "ttl_sec": (ttl_hours * 3600) as i64,
        })
    };
    let resp = match client.post_json("/v2/roles/claim", &claim_body(takeover)).await {
        Ok(claim_resp) => claim_resp,
        Err(e) => {
            let is_conflict = e
                .downcast_ref::<ApiFailure>()
                .is_some_and(|api| api.status == 409);
            if is_conflict && !takeover {
                let mut dead_holder: Option<String> = None;
                if let Ok(roles_resp) = client.get_json("/v2/roles", &[]).await {
                    if let Some(role_entries) = roles_resp.get("roles").and_then(|v| v.as_array()) {
                        for entry in role_entries {
                            let entry_role = entry.get("role").and_then(|v| v.as_str()).unwrap_or("");
                            let active = entry.get("active").and_then(|v| v.as_bool()).unwrap_or(false);
                            let holder = entry.get("holder").and_then(|v| v.as_str()).unwrap_or("");
                            if active && entry_role == role && !holder.is_empty() && crate::seats::local_holder_is_dead(&db, holder) {
                                dead_holder = Some(holder.to_string());
                                break;
                            }
                        }
                    }
                }
                if let Some(holder) = dead_holder {
                    eprintln!("Previous holder '{holder}' is no longer running locally; taking over role '{role}'.");
                    client.post_json("/v2/roles/claim", &claim_body(true)).await?
                } else {
                    bail!(
                        "{e}\nHint: if you are replacing the active lead, retry with `--takeover`. If you are joining alongside the lead as a worker/helper, run `pulsar hello \"<your task>\"` without `--role` and report your seat (`pulsar whoami`) to `{role}`."
                    );
                }
            } else {
                return Err(e);
            }
        }
    };

    // Subscription invariant: ensure seat exists, claimed role's topic is subscribed, and roles_cache is fresh
    let _ = crate::seats::auto_register_seat(&mut db, &identity.agent);
    if let Some(topic) = role_subscription_topic(&role) {
        let _ = db.add_subscription(topic);
        crate::seats::ensure_seat_topic(&mut db, &identity.agent, topic);
    }

    let generation = resp.get("generation").and_then(|v| v.as_i64()).unwrap_or(0);
    if let Ok(mut watch) = pulsar_core::watch_store::WatchStore::open_default() {
        let _ = watch.upsert_role_holder(&role, &identity.agent, generation, true);
    }
    println!("Claimed role '{role}' as '{}' (gen={generation})", identity.agent);
    let guidance = role_claim_guidance(&role);
    if !guidance.is_empty() {
        println!("{guidance}");
    }
    let stocked = resp
        .get("stocked_messages")
        .map(parse_wire_messages)
        .unwrap_or_default();
    Ok((role, stocked))
}

pub async fn cmd_role_release(role_raw: Option<&str>) -> Result<()> {
    let db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    let client = RelayClient::from_config(&cfg)?;

    let mut payload = json!({ "agent": identity.agent });
    if let Some(raw) = role_raw {
        let expanded = expand_role_name(raw, &identity.agent);
        let role = validate_role_name(&expanded)?;
        payload
            .as_object_mut()
            .unwrap()
            .insert("role".into(), Value::String(role));
    }
    let resp = client.post_json("/v2/roles/release", &payload).await?;
    let released: Vec<String> = resp
        .get("released")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(ToString::to_string))
                .collect()
        })
        .unwrap_or_default();
    println!("Released roles: {}", if released.is_empty() { "(none)".to_string() } else { released.join(", ") });
    Ok(())
}

/// Claim `role_raw`, release any other active roles held by this agent, and announce in `hello`.
pub async fn cmd_role_switch(
    role_raw: &str,
    message: Option<String>,
    takeover: bool,
    ttl_hours: u64,
) -> Result<()> {
    let (new_role, stocked) = claim_role_inner(role_raw, takeover, ttl_hours).await?;
    let db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    let client = RelayClient::from_config(&cfg)?;

    let mut released_old: Vec<String> = Vec::new();
    if let Ok(roles_resp) = client.get_json("/v2/roles", &[]).await {
        for entry in roles_resp.get("roles").and_then(|v| v.as_array()).into_iter().flatten() {
            let entry_role = entry.get("role").and_then(|v| v.as_str()).unwrap_or("");
            let active = entry.get("active").and_then(|v| v.as_bool()).unwrap_or(false);
            let holder = entry.get("holder").and_then(|v| v.as_str()).unwrap_or("");
            if active && holder == identity.agent && entry_role != new_role {
                let body = json!({ "agent": identity.agent, "role": entry_role });
                if client.post_json("/v2/roles/release", &body).await.is_ok() {
                    released_old.push(entry_role.to_string());
                }
            }
        }
    }
    if !released_old.is_empty() {
        println!("Released prior roles: {}", released_old.join(", "));
    }

    let note = message.unwrap_or_else(|| format!("switched role to {new_role}"));
    register_and_announce_hello(&new_role, Some(note)).await?;
    print_action_required_unread(&format!("role '{new_role}'"), &stocked);
    Ok(())
}

async fn register_and_announce_hello(claimed_role: &str, message: Option<String>) -> Result<()> {
    let mut db = StateDb::open_default()?;
    if let (Ok(conversation_id), Ok(ls_address)) = (
        env::var("ANTIGRAVITY_CONVERSATION_ID"),
        env::var("ANTIGRAVITY_LS_ADDRESS"),
    ) {
        if !conversation_id.trim().is_empty() && !ls_address.trim().is_empty() {
            let csrf = env::var("ANTIGRAVITY_CSRF_TOKEN").ok();
            let _ = db.save_agy_session(conversation_id.trim(), ls_address.trim(), csrf.as_deref());
        }
    }

    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    crate::seats::ensure_current_seat(&mut db, &identity.agent);
    if !claimed_role.is_empty() {
        if let Some(topic) = role_subscription_topic(&claimed_role) {
            let _ = db.add_subscription(topic);
            crate::seats::ensure_seat_topic(&mut db, &identity.agent, topic);
        }
    }
    let cwd = env::current_dir().unwrap_or_default();
    for topic in infer_topics_from_cwd(&cwd) {
        let _ = db.add_subscription(&topic);
    }

    let host = env::var("HOSTNAME")
        .or_else(|_| env::var("HOST"))
        .unwrap_or_else(|_| "localhost".to_string());
    let note = message.unwrap_or_else(|| "online".to_string());
    let role_tag = if claimed_role.is_empty() {
        String::new()
    } else {
        format!("[role:{claimed_role}] ")
    };
    let body = format!("host={host} path={} | {role_tag}{note}", cwd.display());

    let client = RelayClient::from_config(&cfg)?;
    let _ = client
        .post_json(
            "/v2/send",
            &json!({
                "team": "hello",
                "from": identity.agent,
                "base_agent": identity.base_agent,
                "to": "all",
                "body": body,
                "wire_id": Uuid::new_v4().to_string(),
                "at": now_utc(),
                "create_if_missing": true,
                "force": true,
            }),
        )
        .await?;

    println!("Said hello as '{}' in 'hello' ({body})", identity.agent);
    Ok(())
}

pub async fn cmd_hello(
    message: Option<String>,
    role: Option<String>,
    takeover: bool,
    bye: bool,
    ttl_hours: u64,
) -> Result<()> {
    if bye {
        cmd_role_release(None).await?;
        let mut db = StateDb::open_default()?;
        let cfg = require_config(&db)?;
        let identity = resolve_effective_identity(&cfg.agent, "");
        let _ = db.remove_seat(&identity.agent);
        if let Ok(mut watch) = pulsar_core::watch_store::WatchStore::open_default() {
            let _ = watch.remove_seat_status(&identity.agent);
        }
        if let Ok(client) = RelayClient::from_config(&cfg) {
            let _ = client
                .post_json("/v2/presence/bye", &json!({ "agent": identity.agent }))
                .await;
        }
        println!("Signed off as '{}'", identity.agent);
        return Ok(());
    }

    let (claimed_role, stocked) = match role {
        Some(ref requested_role) => claim_role_inner(requested_role, takeover, ttl_hours).await?,
        None => (String::new(), Vec::new()),
    };

    register_and_announce_hello(&claimed_role, message).await?;

    if !stocked.is_empty() {
        print_action_required_unread(&format!("role '{claimed_role}'"), &stocked);
    } else if claimed_role.is_empty() {
        let db = StateDb::open_default()?;
        let cfg = require_config(&db)?;
        let identity = resolve_effective_identity(&cfg.agent, "");
        let client = RelayClient::from_config(&cfg)?;
        let unread = fetch_unread_for_hello(&db, &client, &identity).await;
        print_action_required_unread(&identity.agent, &unread);
    }
    Ok(())
}

pub async fn cmd_sub(
    action: &str,
    team: Option<&str>,
    sub_topic: Option<&str>,
    all: bool,
    as_json: bool,
) -> Result<()> {
    let db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let client = RelayClient::from_config(&cfg)?;

    if action == "list" {
        let mut query: Vec<(&str, String)> = Vec::new();
        if let Some(team_name) = team {
            validate_team(team_name)?;
            query.push(("team", team_name.to_string()));
        }
        if all {
            query.push(("include_archived", "1".to_string()));
        }
        let resp = client.get_json("/v2/subtopics", &query).await?;
        if as_json {
            println!("{}", serde_json::to_string_pretty(&resp)?);
            return Ok(());
        }
        if let Some(subtopic_entries) = resp.get("subtopics").and_then(|v| v.as_array()) {
            for entry in subtopic_entries {
                let entry_team = entry.get("team").and_then(|v| v.as_str()).unwrap_or("");
                let entry_sub_topic = entry.get("sub_topic").and_then(|v| v.as_str()).unwrap_or("");
                let status = entry.get("status").and_then(|v| v.as_str()).unwrap_or("");
                let latest = if entry.get("is_latest").and_then(|v| v.as_bool()).unwrap_or(false) {
                    " [latest]"
                } else {
                    ""
                };
                println!("{entry_team}/{entry_sub_topic} ({status}){latest}");
            }
        }
        return Ok(());
    }

    let Some(team_name) = team else {
        bail!("team is required for `pulsar sub {action}`");
    };
    let Some(sub_topic_raw) = sub_topic else {
        bail!("sub_topic is required for `pulsar sub {action}`");
    };
    validate_team(team_name)?;
    let sub_topic = validate_subtopic_syntax(sub_topic_raw)?;
    if sub_topic.is_empty() {
        bail!("sub_topic cannot be empty");
    }

    // All subtopic mutations go strictly to primary Hub (fail-fast, no split-brain)
    let payload = match action {
        "create" => json!({"team": team_name, "sub_topic": sub_topic, "create": true}),
        "set-latest" => json!({"team": team_name, "sub_topic": sub_topic, "is_latest": true, "status": "active"}),
        "archive" => json!({"team": team_name, "sub_topic": sub_topic, "status": "archived"}),
        "activate" => json!({"team": team_name, "sub_topic": sub_topic, "status": "active"}),
        _ => bail!("unknown sub action '{action}' (expected: list, create, set-latest, archive, activate)"),
    };
    let resp = client
        .post_json_primary_only("/v2/subtopics", &payload)
        .await?;

    if action == "create" {
        if let Ok(mut writable_db) = StateDb::open_default() {
            let requeued = writable_db
                .retry_failed_outbox(Some(team_name), Some(&sub_topic))
                .unwrap_or(0);
            if requeued > 0 {
                println!("Re-queued {requeued} previously failed outbox message(s) for {team_name}/{sub_topic}");
            }
        }
    }

    let created = resp.get("created").and_then(|v| v.as_bool()).unwrap_or(false);
    println!("sub {action} {team_name}/{sub_topic}: ok (created={created})");
    Ok(())
}
