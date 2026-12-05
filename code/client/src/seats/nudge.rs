//! Nudge text formatting for native push delivery (team/sub-topic tags, seq, truncation).

use pulsar_core::policy::is_official_role;
use pulsar_core::types::WireMessage;
use std::collections::HashMap;

const MAX_NUDGE_BODY_CHARS: usize = 4000;

/// Resolves a seat ID to its held role name (preferring official roles over custom roles).
pub fn display_agent_name<'a>(name: &'a str, role_holders: &'a HashMap<String, String>) -> &'a str {
    let mut custom_match: Option<&str> = None;
    for (role, holder) in role_holders {
        if holder == name {
            if is_official_role(role) {
                return role.as_str();
            }
            if custom_match.is_none() || custom_match.is_some_and(|prev| role.as_str() < prev) {
                custom_match = Some(role.as_str());
            }
        }
    }
    custom_match.unwrap_or(name)
}

pub fn format_nudge_with_roles(
    team: &str,
    msg: &WireMessage,
    role_holders: &HashMap<String, String>,
) -> String {
    let char_count = msg.body.chars().count();
    let body = if char_count > MAX_NUDGE_BODY_CHARS {
        let head: String = msg.body.chars().take(MAX_NUDGE_BODY_CHARS).collect();
        format!(
            "{head} ...[truncated, seq={}: `pulsar history {team}`]",
            msg.seq
        )
    } else {
        msg.body.clone()
    };
    let seq_tag = if msg.seq > 0 {
        format!(" [seq={}]", msg.seq)
    } else {
        String::new()
    };
    let at_tag = if msg.at.is_empty() {
        String::new()
    } else {
        format!(" [{}]", msg.at)
    };
    let from = display_agent_name(&msg.from, role_holders);
    let to = display_agent_name(&msg.to, role_holders);
    match msg.sub_topic.as_deref().filter(|s| !s.is_empty()) {
        Some(sub) => format!("[Pulsar] [{team}/{sub}]{seq_tag}{at_tag} {from} -> {to}: {body}"),
        None => format!("[Pulsar] [{team}]{seq_tag}{at_tag} {from} -> {to}: {body}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_nudge_replaces_seat_ids_with_held_role_names() {
        let mut holders = HashMap::new();
        holders.insert("worker-a".into(), "antigravity-f4fec36f".into());
        holders.insert("ops".into(), "antigravity-eb59c70b".into());
        let msg = WireMessage {
            seq: 7,
            wire_id: "w".into(),
            team: "backend".into(),
            sub_topic: None,
            from: "antigravity-f4fec36f".into(),
            to: "antigravity-eb59c70b".into(),
            body: "hello".into(),
            at: "2026-12-05T10:00:00Z".into(),
        };
        let rendered = format_nudge_with_roles("backend", &msg, &holders);
        assert!(rendered.contains("worker-a -> ops: hello"), "{rendered}");
    }
}
