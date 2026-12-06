//! Unread message formatting (`[ACTION REQUIRED]`), hello unread fetch, and deferred role ack.

use super::{format_message_line_with_roles, load_role_holders_cached, parse_wire_messages};
use crate::client::RelayClient;
use pulsar_core::identity::EffectiveIdentity;
use pulsar_core::state_db::StateDb;
use pulsar_core::types::{CursorBucket, ServerSeq, WireMessage};
use serde_json::json;
use std::collections::HashMap;

pub fn format_action_required_unread(
    label: &str,
    msgs: &[WireMessage],
    role_holders: &HashMap<String, String>,
) -> String {
    let mut out = Vec::with_capacity(msgs.len().min(20) + 5);
    out.push("============================================================".to_string());
    out.push(format!(
        "[ACTION REQUIRED] {} unread message(s) waiting for {label}:",
        msgs.len()
    ));
    for (idx, msg) in msgs.iter().take(20).enumerate() {
        let topic = if msg.team.is_empty() {
            label
        } else {
            msg.team.as_str()
        };
        out.push(format!(
            "{}. {}",
            idx + 1,
            format_message_line_with_roles(topic, msg, role_holders)
        ));
    }
    if msgs.len() > 20 {
        out.push(format!(
            "... (+{} more; run `pulsar inbox`)",
            msgs.len() - 20
        ));
    }
    out.push(
        "You MUST read and address/reply to these unread messages before going idle \
         (messages stay queued until you run `pulsar inbox` or reply with `pulsar send`)."
            .to_string(),
    );
    out.push("============================================================".to_string());
    out.join("\n")
}

/// Fetches unread messages for `hello` (when no `--role` was claimed) without advancing cursors.
pub async fn fetch_unread_for_hello(
    db: &StateDb,
    client: &RelayClient,
    identity: &EffectiveIdentity,
) -> Vec<WireMessage> {
    let Ok(teams) = db.effective_monitored_teams() else {
        return Vec::new();
    };
    if teams.is_empty() {
        return Vec::new();
    }
    let instance_id = db.current_instance_id().ok().flatten().unwrap_or_default();
    let mut recipients = identity.inbox_recipients.clone();
    if let Ok(roles_resp) = client.get_json("/v2/roles", &[]).await {
        if let Some(entries) = roles_resp.get("roles").and_then(|v| v.as_array()) {
            for entry in entries {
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
    let mut cursors = serde_json::Map::new();
    for team in &teams {
        let cursor = db
            .get_hub_cursor(&instance_id, CursorBucket::Cursors, team, &identity.agent)
            .unwrap_or(ServerSeq(0));
        cursors.insert(team.clone(), json!(cursor.0));
    }
    let Ok(resp) = client
        .post_json(
            "/v2/poll",
            &json!({
                "agent": identity.agent,
                "base_agent": identity.base_agent,
                "cursors": cursors,
                "to": recipients,
                "exclude_from": identity.agent,
                "limit": 50,
            }),
        )
        .await
    else {
        return Vec::new();
    };
    let mut unread = Vec::new();
    if let Some(teams_map) = resp.get("teams").and_then(|v| v.as_object()) {
        for team in &teams {
            if let Some(msgs_val) = teams_map.get(team).and_then(|t| t.get("messages")) {
                for mut msg in parse_wire_messages(msgs_val) {
                    if msg.team.is_empty() {
                        msg.team = team.clone();
                    }
                    unread.push(msg);
                }
            }
        }
    }
    unread
}

/// Prints the `[ACTION REQUIRED]` block if `msgs` is non-empty.
pub fn print_action_required_unread(label: &str, msgs: &[WireMessage]) {
    if msgs.is_empty() {
        return;
    }
    let holders = load_role_holders_cached();
    println!("{}", format_action_required_unread(label, msgs, &holders));
}

/// Acknowledges held roles on matching topics after explicit `inbox` read.
pub async fn ack_held_roles_for_topics(
    client: &RelayClient,
    agent: &str,
    topic_seqs: &[(String, ServerSeq)],
) {
    if topic_seqs.is_empty() {
        return;
    }
    let Ok(roles_resp) = client.get_json("/v2/roles", &[]).await else {
        return;
    };
    let Some(entries) = roles_resp.get("roles").and_then(|v| v.as_array()) else {
        return;
    };
    for entry in entries {
        let active = entry.get("active").and_then(|v| v.as_bool()).unwrap_or(false);
        let holder = entry.get("holder").and_then(|v| v.as_str()).unwrap_or("");
        let role = entry.get("role").and_then(|v| v.as_str()).unwrap_or("");
        if !active || holder != agent || role.is_empty() {
            continue;
        }
        for (topic, seq) in topic_seqs {
            if seq.0 <= 0 {
                continue;
            }
            let _ = client
                .post_json(
                    "/v2/roles/ack",
                    &json!({"role": role, "agent": agent, "team": topic, "seq": seq.0}),
                )
                .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn action_required_block_highlights_unread_count_and_instruction() {
        let msg = WireMessage {
            seq: 12,
            wire_id: "w1".into(),
            team: "ops".into(),
            sub_topic: None,
            from: "backend".into(),
            to: "ops".into(),
            body: "check disk".into(),
            at: "2026-12-06T00:00:00Z".into(),
        };
        let rendered = format_action_required_unread("role 'ops'", &[msg], &HashMap::new());
        assert!(rendered.contains("[ACTION REQUIRED] 1 unread message(s) waiting for role 'ops':"));
        assert!(rendered.contains("1. [ops]"));
        assert!(rendered.contains("You MUST read and address/reply"));
    }
}
