//! Relay-facing CLI command handlers, grouped by concern, plus the message
//! formatting helpers they share with `hooks`.

pub mod basic;
pub mod messaging;
pub mod roles;
pub mod unread;
pub mod update;

use anyhow::{bail, Result};
use chrono::{DateTime, Duration, Utc};
use pulsar_core::types::WireMessage;
use serde_json::Value;

pub fn parse_recent_window(raw: &str) -> Result<Duration> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("--recent window cannot be empty (examples: 30m, 2h, 24h, 7d)");
    }
    let (num_str, unit) = trimmed.split_at(trimmed.len().saturating_sub(1));
    let amount: i64 = match num_str.parse() {
        Ok(n) if n > 0 => n,
        _ => bail!("invalid --recent window '{trimmed}' (expected e.g. 30m, 2h, 24h, 7d)"),
    };
    match unit {
        "s" => Ok(Duration::seconds(amount)),
        "m" => Ok(Duration::minutes(amount)),
        "h" => Ok(Duration::hours(amount)),
        "d" => Ok(Duration::days(amount)),
        _ => bail!("invalid --recent unit in '{trimmed}' (use s, m, h, or d)"),
    }
}

pub fn recent_cutoff(window: Option<&str>) -> Result<Option<DateTime<Utc>>> {
    match window {
        Some(raw) => Ok(Some(Utc::now() - parse_recent_window(raw)?)),
        None => Ok(None),
    }
}

pub fn msg_is_within_cutoff(msg: &WireMessage, cutoff: DateTime<Utc>) -> bool {
    DateTime::parse_from_rfc3339(&msg.at)
        .map(|dt| dt.with_timezone(&Utc) >= cutoff)
        .unwrap_or(true)
}

pub fn looks_like_seat_id(name: &str) -> bool {
    name.starts_with("antigravity-") || name.starts_with("claude-") || name.starts_with("codex-")
}

/// Warns on stderr if `recipient` is a raw seat ID that does not hold an active role while `team` has one.
pub async fn warn_if_non_role_seat(
    client: &crate::client::RelayClient,
    team: &str,
    recipient: &str,
) {
    if !looks_like_seat_id(recipient) {
        return;
    }
    let Ok(roles_resp) = client.get_json("/v2/roles", &[]).await else {
        return;
    };
    let Some(entries) = roles_resp.get("roles").and_then(|v| v.as_array()) else {
        return;
    };
    let mut recipient_holds_role = false;
    let mut team_holder: Option<String> = None;
    for entry in entries {
        let active = entry.get("active").and_then(|v| v.as_bool()).unwrap_or(false);
        if !active {
            continue;
        }
        let holder = entry.get("holder").and_then(|v| v.as_str()).unwrap_or("");
        let role = entry.get("role").and_then(|v| v.as_str()).unwrap_or("");
        if holder == recipient {
            recipient_holds_role = true;
        }
        if role == team && !holder.is_empty() && holder != recipient {
            team_holder = Some(holder.to_string());
        }
    }
    if !recipient_holds_role {
        if let Some(holder) = team_holder {
            eprintln!(
                "warning: '{recipient}' does not hold role '{team}' (active holder: '{holder}'); prefer `pulsar send {team} {team}`"
            );
        }
    }
}

/// Returns a warning message when sending to an official role on a different topic (`team != role`).
pub fn cross_topic_role_warning(team: &str, recipient: &str) -> Option<String> {
    let target = recipient.strip_prefix("role:").unwrap_or(recipient);
    if pulsar_core::policy::is_official_role(target) && team != target {
        Some(format!(
            "note: sending to official role '{target}' on topic '{team}' — '{target}' stocks and subscribes on topic '{target}' by default; prefer `pulsar send {target} \"...\"` unless you intentionally want this on '{team}'."
        ))
    } else {
        None
    }
}

pub fn format_send_receipt(team: &str, recipient: &str, msg_id: i64) -> String {
    if let Some(role_name) = pulsar_core::policy::canonical_role_recipient(recipient) {
        let holders = load_role_holders_cached();
        match holders.get(role_name) {
            Some(holder) => format!("Sent to {team} -> {recipient} (msg={msg_id}, live={holder})"),
            None => format!("Sent to {team} -> {recipient} (msg={msg_id}, stocked: role offline)"),
        }
    } else {
        format!("Sent to {team} -> {recipient} (msg={msg_id})")
    }
}

pub fn resolve_target_team(target: &str, team_opt: Option<&str>) -> String {
    if let Some(t) = team_opt.map(str::trim).filter(|s| !s.is_empty()) {
        return t.to_string();
    }
    if let Some(topic) = pulsar_core::policy::role_subscription_topic(target) {
        return topic.to_string();
    }
    "general".to_string()
}

/// Resolves unified `pulsar send` positional arguments into `(team, recipient, positional_message)`.
pub fn resolve_send_args(
    target: &str,
    second: Option<String>,
    message: Option<String>,
    team_opt: Option<&str>,
    has_body_flag: bool,
) -> anyhow::Result<(String, String, Option<String>)> {
    if let Some(msg) = message {
        let recipient = second.ok_or_else(|| anyhow::anyhow!("recipient is required"))?;
        let team = team_opt
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(target)
            .to_string();
        return Ok((team, recipient, Some(msg)));
    }
    if has_body_flag {
        return match second {
            Some(recipient) => {
                let team = team_opt
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(target)
                    .to_string();
                Ok((team, recipient, None))
            }
            None => Ok((resolve_target_team(target, team_opt), target.to_string(), None)),
        };
    }
    match second {
        Some(msg) => Ok((resolve_target_team(target, team_opt), target.to_string(), Some(msg))),
        None => anyhow::bail!(
            "message body is required (e.g. `pulsar send {target} \"hello\"` or `--body -`)"
        ),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn resolve_body(
    positional: Option<String>,
    body_file: Option<String>,
    body_opt: Option<String>,
) -> anyhow::Result<String> {
    if let Some(path) = body_file {
        return Ok(std::fs::read_to_string(path)?);
    }
    if let Some(body) = body_opt {
        if body == "-" {
            let mut stdin_body = String::new();
            std::io::Read::read_to_string(&mut std::io::stdin(), &mut stdin_body)?;
            return Ok(stdin_body);
        }
        return Ok(body);
    }
    if let Some(message) = positional {
        return Ok(message);
    }
    anyhow::bail!("message body is required (positional argument, --body -, or --body-file PATH)");
}

pub async fn resolve_latest_subtopic(client: &crate::client::RelayClient, team: &str) -> Option<String> {
    let resp = client
        .get_json("/v2/subtopics", &[("team", team.to_string())])
        .await
        .ok()?;
    let entries = resp.get("subtopics").and_then(|v| v.as_array())?;
    entries.iter().find_map(|entry| {
        let is_latest = entry.get("is_latest").and_then(|v| v.as_bool()).unwrap_or(false);
        let status = entry.get("status").and_then(|v| v.as_str()).unwrap_or("");
        let sub = entry.get("sub_topic").and_then(|v| v.as_str()).unwrap_or("");
        if is_latest && status == "active" && !sub.is_empty() {
            Some(sub.to_string())
        } else {
            None
        }
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn cmd_send_unified(
    target: &str,
    second: Option<String>,
    message: Option<String>,
    team_opt: Option<&str>,
    body_file: Option<String>,
    body: Option<String>,
    sub: Option<String>,
    as_actor: Option<&str>,
    force: bool,
) -> anyhow::Result<()> {
    let has_body_flag = body.is_some() || body_file.is_some();
    let (team, recipient, msg) = resolve_send_args(target, second, message, team_opt, has_body_flag)?;
    messaging::cmd_send(&team, &recipient, msg, body_file, body, sub, as_actor, force).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_recent_window_parses_units_and_rejects_invalid() {
        assert_eq!(parse_recent_window("30m").unwrap(), Duration::minutes(30));
        assert_eq!(parse_recent_window("2h").unwrap(), Duration::hours(2));
        assert_eq!(parse_recent_window("7d").unwrap(), Duration::days(7));
        assert!(parse_recent_window("0h").is_err());
        assert_eq!(parse_recent_window("2w").is_err(), true);
        assert!(parse_recent_window("").is_err());
    }

    #[test]
    fn cross_topic_role_warning_flags_mismatched_official_role() {
        let roles = pulsar_core::policy::official_roles();
        let r0 = &roles[0];
        let r1 = &roles[1];
        let warn = cross_topic_role_warning(r0, r1).unwrap();
        assert!(warn.contains(&format!("pulsar send {r1}")));
        assert!(cross_topic_role_warning(r1, r1).is_none());
        assert!(cross_topic_role_warning(r0, "antigravity-12345678").is_none());
    }

    #[test]
    fn resolve_send_args_supports_one_and_two_target_forms() {
        let roles = pulsar_core::policy::official_roles();
        let r0 = &roles[0];
        let r1 = &roles[1];
        let sub = format!("{r1}-exp");
        assert_eq!(
            resolve_send_args(r0, Some("check disk".into()), None, None, false).unwrap(),
            (r0.clone(), r0.clone(), Some("check disk".into()))
        );
        assert_eq!(
            resolve_send_args(&sub, Some("run".into()), None, None, false).unwrap(),
            (r1.clone(), sub, Some("run".into()))
        );
        assert_eq!(
            resolve_send_args("custom-actor", None, None, Some(r1), true).unwrap(),
            (r1.clone(), "custom-actor".into(), None)
        );
        assert_eq!(
            resolve_send_args(r0, Some("all".into()), Some("hi".into()), None, false).unwrap(),
            (r0.clone(), "all".into(), Some("hi".into()))
        );
    }

    #[test]
    fn msg_is_within_cutoff_filters_old_timestamps() {
        let cutoff = Utc::now() - Duration::hours(24);
        let fresh = WireMessage {
            team: "pulsar".into(),
            seq: 1,
            wire_id: "w1".into(),
            from: "alice".into(),
            to: "all".into(),
            at: (Utc::now() - Duration::hours(1)).to_rfc3339(),
            body: "hi".into(),
            sub_topic: None,
        };
        let old = WireMessage {
            at: (Utc::now() - Duration::hours(48)).to_rfc3339(),
            ..fresh.clone()
        };
        assert!(msg_is_within_cutoff(&fresh, cutoff));
        assert!(!msg_is_within_cutoff(&old, cutoff));
    }
}

pub fn load_role_holders_cached() -> std::collections::HashMap<String, String> {
    pulsar_core::watch_store::WatchStore::open_default()
        .ok()
        .and_then(|w| w.load_active_role_holders().ok())
        .unwrap_or_default()
}

pub fn format_message_line_with_roles(
    team: &str,
    msg: &WireMessage,
    role_holders: &std::collections::HashMap<String, String>,
) -> String {
    let from = crate::seats::display_agent_name(&msg.from, role_holders);
    let to = crate::seats::display_agent_name(&msg.to, role_holders);
    match msg.sub_topic.as_deref().filter(|s| !s.is_empty()) {
        Some(sub) => format!("[{team}] [{}] [{sub}] {from} -> {to}: {}", msg.at, msg.body),
        None => format!("[{team}] [{}] {from} -> {to}: {}", msg.at, msg.body),
    }
}

pub fn parse_wire_messages(val: &Value) -> Vec<WireMessage> {
    val.as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| serde_json::from_value::<WireMessage>(v.clone()).ok())
                .collect()
        })
        .unwrap_or_default()
}
