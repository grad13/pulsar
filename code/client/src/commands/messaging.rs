//! Messaging commands: `send`, `inbox`, `history`, `search`, `take`.

use super::{
    cross_topic_role_warning, format_message_line_with_roles, load_role_holders_cached,
    msg_is_within_cutoff, parse_wire_messages, recent_cutoff, warn_if_non_role_seat,
};
use chrono::{Duration, Utc};
use crate::client::{require_config, ApiFailure, RelayClient};
use anyhow::{bail, Result};
use pulsar_core::identity::resolve_effective_identity;
use pulsar_core::policy::{
    is_role_address, now_utc, require_version_subtopic, validate_subtopic_syntax, validate_team,
};
use pulsar_core::state_db::StateDb;
use pulsar_core::types::{CursorBucket, SendPayload, ServerSeq, WireMessage};
use serde_json::{json, Value};
use std::io::{self, Write};
use uuid::Uuid;

const BROADCAST_MAX_CHARS: usize = 600;

#[allow(clippy::too_many_arguments)]
pub async fn cmd_send(
    team: &str,
    recipient: &str,
    message: Option<String>,
    body_file: Option<String>,
    body_opt: Option<String>,
    sub: Option<String>,
    as_actor: Option<&str>,
    force: bool,
) -> Result<()> {
    validate_team(team)?;
    let mut sub_topic = validate_subtopic_syntax(sub.as_deref().unwrap_or(""))?;
    let tool_actor = match as_actor.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => {
            if !pulsar_core::identity::is_tool_identity(raw) {
                bail!("invalid --as value '{raw}': expected send-only tool identity 'tool:<slug>' (e.g. tool:colab-runner)");
            }
            Some(raw.to_string())
        }
        None => None,
    };

    let body = crate::commands::resolve_body(message, body_file, body_opt)?;
    if body.trim().is_empty() {
        bail!("message body cannot be empty");
    }
    if recipient == "all" && team != "hello" && !force && body.chars().count() > BROADCAST_MAX_CHARS
    {
        bail!(
            "broadcast message to 'all' exceeds {BROADCAST_MAX_CHARS} chars ({} chars); shorten it or pass --force",
            body.chars().count()
        );
    }

    let mut db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let (from_agent, base_agent, client) = if let Some(ref tool_id) = tool_actor {
        let short_client =
            RelayClient::from_config_with_timeout(&cfg, std::time::Duration::from_secs(5))?;
        (tool_id.clone(), tool_id.clone(), short_client)
    } else {
        let identity = resolve_effective_identity(&cfg.agent, "");
        crate::seats::ensure_current_seat(&mut db, &identity.agent);
        (identity.agent, identity.base_agent, RelayClient::from_config(&cfg)?)
    };
    if sub_topic.is_empty() && !force && pulsar_core::policy::is_versioned_topic(team) {
        if let Some(latest) = crate::commands::resolve_latest_subtopic(&client, team).await {
            sub_topic = latest;
        }
    }
    if !force && !is_role_address(team, recipient) {
        require_version_subtopic(team, &sub_topic, "send")?;
    }
    let payload = SendPayload {
        team: team.to_string(),
        from: from_agent,
        base_agent,
        to: recipient.to_string(),
        body,
        wire_id: Uuid::new_v4().to_string(),
        at: now_utc(),
        create_if_missing: true,
        force,
        sub_topic: if sub_topic.is_empty() {
            None
        } else {
            Some(sub_topic)
        },
    };

    if !force {
        if let Some(warn) = cross_topic_role_warning(team, recipient) {
            eprintln!("{warn}");
        }
        if !is_role_address(team, recipient) {
            warn_if_non_role_seat(&client, team, recipient).await;
        }
    }
    let payload_json = serde_json::to_value(&payload)?;
    match client.post_json("/v2/send", &payload_json).await {
        Ok(resp) => {
            let msg_id = resp.get("server_seq").and_then(|v| v.as_i64()).unwrap_or(0);
            println!("Sent to {team} -> {recipient} (msg={msg_id})");
            if recipient == "all" && team != "hello" && team != "general" {
                eprintln!(
                    "note: broadcast to 'all' on '{team}'; if targeting a specific role/worker, prefer `pulsar send <role> \"...\"` to avoid waking unrelated sessions."
                );
            }
            if tool_actor.is_none() && msg_id > 0 {
                super::unread::ack_held_roles_for_topics(&client, &payload.from, &[(team.to_string(), ServerSeq(msg_id))]).await;
            }
        }
        Err(e) => {
            if let Some(api_err) = e.downcast_ref::<ApiFailure>() {
                if (400..500).contains(&api_err.status) && api_err.status != 429 {
                    bail!("{api_err}");
                }
            }
            db.enqueue_outbox(&payload)?;
            println!(
                "Queued locally (wire_id={}; host unreachable). Will auto-deliver when reachable.",
                payload.wire_id
            );
        }
    }
    Ok(())
}

pub async fn cmd_inbox(
    team_filter: Option<&str>,
    peek: bool,
    quiet: bool,
    as_json: bool,
    recent: Option<&str>,
) -> Result<()> {
    let cutoff = recent_cutoff(recent)?;
    let tip_cutoff = Utc::now() - Duration::hours(24);
    let mut db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    crate::seats::ensure_current_seat(&mut db, &identity.agent);
    let teams: Vec<String> = match team_filter {
        Some(team) => {
            validate_team(team)?;
            vec![team.to_string()]
        }
        None => db.effective_monitored_teams()?,
    };
    if teams.is_empty() {
        if as_json {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({
                    "agent": identity.agent,
                    "count": 0,
                    "messages": [],
                }))?
            );
        } else if !quiet {
            println!("(no subscribed topics)");
        }
        return Ok(());
    }

    let client = RelayClient::from_config(&cfg)?;
    let mut instance_id = db.current_instance_id()?.unwrap_or_default();
    let mut recipients = identity.inbox_recipients.clone();

    // Include held roles in recipient filter
    if let Ok(roles_resp) = client.get_json("/v2/roles", &[]).await {
        if let Some(role_entries) = roles_resp.get("roles").and_then(|v| v.as_array()) {
            for entry in role_entries {
                let active = entry.get("active").and_then(|v| v.as_bool()).unwrap_or(false);
                let holder = entry.get("holder").and_then(|v| v.as_str()).unwrap_or("");
                let role = entry.get("role").and_then(|v| v.as_str()).unwrap_or("");
                if active && holder == identity.agent && !role.is_empty() {
                    if !recipients.iter().any(|x| x == role) {
                        recipients.push(role.to_string());
                    }
                    let prefixed = format!("role:{role}");
                    if !recipients.iter().any(|x| x == &prefixed) {
                        recipients.push(prefixed);
                    }
                }
            }
        }
    }

    let mut instance_retried = false;
    let resp: Value = loop {
        let mut cursors = serde_json::Map::new();
        for team in &teams {
            let cursor = db
                .get_hub_cursor(&instance_id, CursorBucket::Cursors, team, &identity.agent)
                .unwrap_or(ServerSeq(0));
            cursors.insert(team.clone(), json!(cursor.0));
        }
        let poll_resp = client
            .post_json(
                "/v2/poll",
                &json!({
                    "agent": identity.agent,
                    "base_agent": identity.base_agent,
                    "cursors": cursors,
                    "to": recipients,
                    "exclude_from": identity.agent,
                    "limit": 200,
                }),
            )
            .await?;
        let server_instance_id = poll_resp
            .get("server_instance_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if !server_instance_id.is_empty()
            && !instance_id.is_empty()
            && server_instance_id != instance_id
            && !instance_retried
        {
            db.set_current_instance(&server_instance_id)?;
            instance_id = server_instance_id;
            instance_retried = true;
            continue;
        }
        if !server_instance_id.is_empty() {
            db.set_current_instance(&server_instance_id)?;
            instance_id = server_instance_id;
        }
        break poll_resp;
    };

    let mut printed = 0usize;
    let mut has_stale_msg = false;
    let mut json_msgs: Vec<Value> = Vec::new();
    let mut cursor_updates: Vec<(String, ServerSeq)> = Vec::new();
    let mut stdout = io::stdout().lock();
    let role_holders = load_role_holders_cached();
    if let Some(teams_map) = resp.get("teams").and_then(|v| v.as_object()) {
        for team in &teams {
            let Some(team_info) = teams_map.get(team) else {
                continue;
            };
            if let Some(msgs_val) = team_info.get("messages") {
                for msg in parse_wire_messages(msgs_val) {
                    if let Some(min_at) = cutoff {
                        if !msg_is_within_cutoff(&msg, min_at) {
                            continue;
                        }
                    } else if !msg_is_within_cutoff(&msg, tip_cutoff) {
                        has_stale_msg = true;
                    }
                    if as_json {
                        json_msgs.push(json!({
                            "team": team,
                            "seq": msg.seq,
                            "wire_id": msg.wire_id,
                            "from": msg.from,
                            "to": msg.to,
                            "at": msg.at,
                            "body": msg.body,
                            "sub_topic": msg.sub_topic,
                        }));
                    } else {
                        writeln!(stdout, "{}", format_message_line_with_roles(team, &msg, &role_holders))?;
                    }
                    printed += 1;
                }
            }
            if let Some(next_seq) = team_info.get("next_seq").and_then(|v| v.as_i64()) {
                cursor_updates.push((team.clone(), ServerSeq(next_seq)));
            }
        }
    }
    if as_json {
        let out = serde_json::to_string_pretty(&json!({
            "agent": identity.agent,
            "count": json_msgs.len(),
            "messages": json_msgs,
        }))?;
        writeln!(stdout, "{out}")?;
    } else if printed == 0 && !quiet {
        writeln!(stdout, "(no new messages)")?;
    } else if has_stale_msg && !quiet {
        eprintln!("(tip: pass --recent [24h|2h] to show only recent messages)");
    }
    stdout.flush()?;

    if !peek {
        for (team, seq) in &cursor_updates {
            db.set_hub_cursor(&instance_id, CursorBucket::Cursors, team, &identity.agent, *seq)?;
            db.set_hub_cursor(&instance_id, CursorBucket::TakeCursors, team, &identity.agent, *seq)?;
        }
        super::unread::ack_held_roles_for_topics(&client, &identity.agent, &cursor_updates).await;
    }
    Ok(())
}

pub async fn cmd_history(
    team: &str,
    sub: Option<&str>,
    all_versions: bool,
    grep: Option<&str>,
    from: Option<&str>,
    limit: usize,
    recent: Option<&str>,
) -> Result<()> {
    validate_team(team)?;
    let cutoff = recent_cutoff(recent)?;
    let mut db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let identity = resolve_effective_identity(&cfg.agent, "");
    crate::seats::ensure_current_seat(&mut db, &identity.agent);
    let client = RelayClient::from_config(&cfg)?;

    // No agent=<self> filter: history shows every recent message on the topic,
    // including ones addressed to predecessor client IDs.
    let mut query: Vec<(&str, String)> =
        vec![("team", team.to_string()), ("limit", limit.to_string())];
    if !all_versions {
        if let Some(sub_topic) = sub.filter(|s| !s.is_empty()) {
            query.push(("sub", sub_topic.to_string()));
        }
    }
    if let Some(pattern) = grep.filter(|s| !s.is_empty()) {
        query.push(("q", pattern.to_string()));
    }
    if let Some(sender) = from.filter(|s| !s.is_empty()) {
        query.push(("from", sender.to_string()));
    }

    let resp = client.get_json("/v2/history", &query).await?;
    let msgs: Vec<WireMessage> = resp
        .get("messages")
        .map(parse_wire_messages)
        .unwrap_or_default()
        .into_iter()
        .filter(|m| cutoff.map(|c| msg_is_within_cutoff(m, c)).unwrap_or(true))
        .collect();
    if msgs.is_empty() {
        println!("(no messages)");
    } else {
        let role_holders = load_role_holders_cached();
        for msg in msgs {
            println!("{}", format_message_line_with_roles(team, &msg, &role_holders));
        }
    }
    Ok(())
}

pub async fn cmd_search(
    query: &str,
    team_filter: Option<&str>,
    sub: Option<&str>,
    from: Option<&str>,
    limit: usize,
    recent: Option<&str>,
) -> Result<()> {
    let cutoff = recent_cutoff(recent)?;
    let db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let client = RelayClient::from_config(&cfg)?;
    let teams: Vec<String> = match team_filter {
        Some(team) => {
            validate_team(team)?;
            vec![team.to_string()]
        }
        None => db.effective_monitored_teams()?,
    };
    let mut hits: Vec<(String, WireMessage)> = Vec::new();
    for team in &teams {
        let mut params = vec![("team", team.clone()), ("q", query.to_string()), ("limit", limit.to_string())];
        if let Some(sub_topic) = sub.filter(|s| !s.is_empty()) { params.push(("sub", sub_topic.to_string())); }
        if let Some(sender) = from.filter(|s| !s.is_empty()) { params.push(("from", sender.to_string())); }
        if let Ok(resp) = client.get_json("/v2/history", &params).await {
            if let Some(msgs_val) = resp.get("messages") {
                for msg in parse_wire_messages(msgs_val) {
                    if cutoff.map(|c| msg_is_within_cutoff(&msg, c)).unwrap_or(true) {
                        hits.push((team.clone(), msg));
                    }
                }
            }
        }
    }
    hits.sort_by(|a, b| a.1.at.cmp(&b.1.at).then_with(|| a.1.seq.cmp(&b.1.seq)));
    if hits.len() > limit {
        hits = hits.split_off(hits.len() - limit);
    }
    if hits.is_empty() {
        println!("(no matches)");
    } else {
        let role_holders = load_role_holders_cached();
        for (team, msg) in hits {
            println!("{}", format_message_line_with_roles(&team, &msg, &role_holders));
        }
    }
    Ok(())
}
