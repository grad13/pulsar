//! Basic CLI commands: `init`, `whoami`, `join`, `leave`, `teams`, `status`, `doctor`, `sync`.

use crate::client::{redact_endpoint, require_config, ApiFailure, RelayClient};
use anyhow::Result;
use pulsar_core::identity::resolve_effective_identity;
use pulsar_core::policy::{require_version_subtopic, validate_subtopic_syntax, validate_team};
use pulsar_core::state_db::{ClientConfig, StateDb};
use pulsar_core::types::{CursorBucket, ServerSeq};
use pulsar_core::watch_store::WatchStore;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::time::Instant;

pub fn cmd_init(
    endpoint: String,
    agent: String,
    fallback_endpoints: Vec<String>,
    proxy: Option<String>,
) -> Result<()> {
    let mut db = StateDb::open_default()?;
    let existing_teams = db.list_subscriptions().unwrap_or_default();
    let teams = if existing_teams.is_empty() {
        vec!["general".to_string(), "hello".to_string()]
    } else {
        existing_teams
    };
    let cfg = ClientConfig {
        agent: agent.trim().to_string(),
        endpoint: endpoint.trim().trim_end_matches('/').to_string(),
        fallback_endpoints: fallback_endpoints
            .into_iter()
            .flat_map(|s| s.split(',').map(|p| p.trim().to_string()).collect::<Vec<_>>())
            .filter(|s| !s.is_empty())
            .collect(),
        proxy: proxy.filter(|s| !s.trim().is_empty()),
        local_first: false,
        teams,
    };
    db.save_config(&cfg)?;
    println!(
        "Initialized pulsar for '{}' -> {} (db: {})",
        cfg.agent,
        redact_endpoint(&cfg.endpoint),
        db.path().display()
    );
    Ok(())
}

pub fn cmd_whoami() -> Result<()> {
    let mut db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    crate::seats::ensure_current_seat(&mut db, &identity.agent);
    println!("{}", identity.agent);
    Ok(())
}

pub async fn cmd_join(team: &str, sub: Option<&str>) -> Result<()> {
    validate_team(team)?;
    let sub_topic = validate_subtopic_syntax(sub.unwrap_or(""))?;
    require_version_subtopic(team, &sub_topic, "join")?;

    let mut db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    crate::seats::ensure_current_seat(&mut db, &identity.agent);
    let client = RelayClient::from_config(&cfg)?;

    let resp = client
        .post_json(
            "/v2/teams",
            &json!({"team": team, "agent": identity.agent, "base_agent": identity.base_agent}),
        )
        .await?;
    if let Some(instance_id) = resp.get("server_instance_id").and_then(|v| v.as_str()) {
        db.set_current_instance(instance_id)?;
    }
    db.add_subscription(team)?;
    let current_seq = resp.get("current_seq").and_then(|v| v.as_i64()).unwrap_or(0);
    println!("Joined topic '{team}' (msg={current_seq})");
    Ok(())
}

pub fn cmd_leave(team: &str) -> Result<()> {
    let mut db = StateDb::open_default()?;
    db.remove_subscription(team)?;
    println!("Left topic '{team}'");
    Ok(())
}

pub async fn cmd_teams(as_json: bool) -> Result<()> {
    let db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let subscribed: HashSet<String> = db.list_subscriptions()?.into_iter().collect();
    let client = RelayClient::from_config(&cfg)?;
    let mut resp = client.get_json("/v2/teams", &[]).await?;
    if as_json {
        if let Some(team_entries) = resp.get_mut("teams").and_then(|v| v.as_array_mut()) {
            for entry in team_entries {
                let name = entry.get("team_name").and_then(|v| v.as_str()).unwrap_or("");
                let is_subscribed = subscribed.contains(name);
                if let Some(obj) = entry.as_object_mut() {
                    obj.insert("subscribed".into(), json!(is_subscribed));
                }
            }
        }
        println!("{}", serde_json::to_string_pretty(&resp)?);
        return Ok(());
    }
    if let Some(team_entries) = resp.get("teams").and_then(|v| v.as_array()) {
        for entry in team_entries {
            let name = entry.get("team_name").and_then(|v| v.as_str()).unwrap_or("");
            let current_seq = entry.get("current_seq").and_then(|v| v.as_i64()).unwrap_or(0);
            let mark = if subscribed.contains(name) { "*" } else { " " };
            println!("{mark} {name} (msg={current_seq})");
        }
    }
    Ok(())
}

pub async fn cmd_status(team_filter: Option<&str>) -> Result<()> {
    let mut db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    crate::seats::ensure_current_seat(&mut db, &identity.agent);
    let teams: Vec<String> = match team_filter {
        Some(team) => vec![team.to_string()],
        None => db.effective_monitored_teams()?,
    };
    let instance_id = db.current_instance_id()?.unwrap_or_default();
    let client = RelayClient::from_config(&cfg)?;
    let resp = client.get_json("/v2/teams", &[]).await?;
    let mut remote_seq_by_team = HashMap::new();
    if let Some(team_entries) = resp.get("teams").and_then(|v| v.as_array()) {
        for entry in team_entries {
            if let (Some(name), Some(current_seq)) = (
                entry.get("team_name").and_then(|v| v.as_str()),
                entry.get("current_seq").and_then(|v| v.as_i64()),
            ) {
                remote_seq_by_team.insert(name.to_string(), current_seq);
            }
        }
    }
    println!("agent: {} (base={})", identity.agent, identity.base_agent);
    for team in teams {
        let cursor = db
            .get_hub_cursor(&instance_id, CursorBucket::Cursors, &team, &identity.agent)
            .unwrap_or(ServerSeq(0));
        let remote_seq = remote_seq_by_team.get(&team).copied().unwrap_or(0);
        let unread = (remote_seq - cursor.0).max(0);
        println!(
            "topic {team}: read={} latest_msg={remote_seq} unread={unread}",
            cursor.0
        );
    }
    Ok(())
}

pub async fn cmd_doctor() -> Result<()> {
    let mut db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    crate::seats::ensure_current_seat(&mut db, &identity.agent);
    println!("pulsar: v{} (Rust native)", pulsar_core::VERSION);
    println!(
        "config: agent={} (effective={}) db={}",
        cfg.agent,
        identity.agent,
        db.path().display()
    );
    println!("endpoint: {}", redact_endpoint(&cfg.endpoint));
    if !cfg.fallback_endpoints.is_empty() {
        let redacted_fallbacks: Vec<String> =
            cfg.fallback_endpoints.iter().map(|e| redact_endpoint(e)).collect();
        println!("fallback_endpoints: {}", redacted_fallbacks.join(", "));
    }
    if let Ok((pending, failed)) = db.outbox_counts() {
        if pending > 0 || failed > 0 {
            println!("outbox: pending={pending}, failed={failed}");
        }
    }

    let client = RelayClient::from_config(&cfg)?;
    let started = Instant::now();
    match client.get_json("/v2/teams", &[]).await {
        Ok(_) => println!("relay: OK (HTTP 200, {}ms)", started.elapsed().as_millis()),
        Err(e) => println!("relay: ERROR ({e})"),
    }

    let subscribed: HashSet<String> = db.list_subscriptions()?.into_iter().collect();
    if let Ok(roles_resp) = client.get_json("/v2/roles", &[]).await {
        if let Some(role_entries) = roles_resp.get("roles").and_then(|v| v.as_array()) {
            for entry in role_entries {
                let active = entry.get("active").and_then(|v| v.as_bool()).unwrap_or(false);
                let holder = entry.get("holder").and_then(|v| v.as_str()).unwrap_or("");
                let role = entry.get("role").and_then(|v| v.as_str()).unwrap_or("");
                if active && holder == identity.agent {
                    let expected_team = if pulsar_core::policy::is_official_role(role) {
                        Some(role)
                    } else if role == "prover" || role.starts_with("prover-") {
                        Some("prover")
                    } else {
                        None
                    };
                    if let Some(team_name) = expected_team {
                        if !subscribed.contains(team_name) {
                            println!(
                                "WARNING: holds role:{role} but team '{team_name}' is not in subscriptions"
                            );
                        }
                    }
                }
            }
        }
    }

    let seats = db.list_seats()?;
    let seat_names: Vec<&str> = seats.iter().map(|s| s.name.as_str()).collect();
    println!("agy push driver: {}", crate::seats::diagnose_agy_push_driver());
    println!("external push driver: {}", crate::seats::diagnose_external_push_driver());
    println!("local seats: {} ({})", seats.len(), seat_names.join(", "));
    let in_managed_runtime = std::env::var("ANTIGRAVITY_CONVERSATION_ID")
        .or_else(|_| std::env::var("CLAUDE_CODE_MESSAGING_SOCKET"))
        .or_else(|_| std::env::var("CODEX_THREAD_ID"))
        .map(|v| !v.trim().is_empty())
        .unwrap_or(false);
    if in_managed_runtime && !seats.iter().any(|s| s.name == identity.agent) {
        println!(
            "WARNING: effective seat '{}' is missing from local seats (native push will not reach this session; run `pulsar hello` to re-register)",
            identity.agent
        );
    }

    if let Ok(watch) = WatchStore::open_default() {
        match watch.get_owner()? {
            Some(owner) => println!(
                "watcher owner: pid={} gen={} state={} alive={}",
                owner.pid, owner.gen, owner.state, owner.alive
            ),
            None => println!("watcher owner: none"),
        }
        let local_seat_names: std::collections::HashSet<String> = db
            .list_seats()
            .unwrap_or_default()
            .into_iter()
            .map(|s| s.name)
            .collect();
        let mut hidden = 0usize;
        for seat_status in watch.get_seat_statuses()? {
            if local_seat_names.contains(&seat_status.seat_name) {
                println!(
                    "  seat {} ({}): {} reason={}",
                    seat_status.seat_name, seat_status.kind, seat_status.state, seat_status.reason
                );
            } else {
                hidden += 1;
            }
        }
        if hidden > 0 {
            println!("  (+{hidden} historical/stale seat entries)");
        }
    }
    Ok(())
}

pub async fn cmd_sync(
    team_filter: Option<&str>,
    retry_failed: bool,
    clear_failed: bool,
) -> Result<()> {
    let mut db = StateDb::open_default()?;
    if clear_failed {
        let cleared = db.clear_failed_outbox()?;
        println!("Cleared {cleared} failed outbox item(s)");
        return Ok(());
    }
    if retry_failed {
        let requeued = db.retry_failed_outbox(team_filter, None)?;
        println!("Re-queued {requeued} failed outbox item(s)");
    }

    let cfg = require_config(&db)?;
    let client = RelayClient::from_config(&cfg)?;
    let mut pushed = 0usize;
    let mut failed = 0usize;
    for item in db.list_pending_outbox()? {
        if let Some(team) = team_filter {
            if item.team != team {
                continue;
            }
        }
        let payload = serde_json::to_value(&item)?;
        match client.post_json("/v2/send", &payload).await {
            Ok(_) => {
                db.remove_outbox(&item.wire_id)?;
                pushed += 1;
            }
            Err(e) => {
                if let Some(api_err) = e.downcast_ref::<ApiFailure>() {
                    if (400..500).contains(&api_err.status) && api_err.status != 429 {
                        db.fail_outbox(&item.wire_id, &api_err.to_string())?;
                        failed += 1;
                        continue;
                    }
                }
                break;
            }
        }
    }

    println!("Synced (pushed={pushed}, failed={failed})");
    Ok(())
}
