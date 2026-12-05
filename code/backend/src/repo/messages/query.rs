//! Cursor-based poll and filtered history reads.

use super::codec::{decode_message_row, read_message_row};
use super::{error_reply, MAX_RESPONSE_BYTES};
use crate::db::HubDb;
use crate::repo::teams::{resolve_team, TeamRow};
use anyhow::Result;
use pulsar_core::policy::{is_disabled_topic, valid_name, PROTOCOL_V2};
use pulsar_core::types::WireMessage;
use rusqlite::params;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashSet};

const MAX_HISTORY_SCAN: i64 = 10_000;
const MAX_POLL_SCAN: usize = 2000;
/// Per-message overhead added to the body length when budgeting response bytes.
const MESSAGE_OVERHEAD_BYTES: usize = 256;

/// Limits and recipient filters applied to every team of one poll.
struct PollWindow<'a> {
    limit: usize,
    scan_limit: usize,
    to_filter: Option<&'a HashSet<String>>,
    exclude_from: &'a str,
}

impl PollWindow<'_> {
    fn accepts(&self, message: &WireMessage) -> bool {
        let to_ok = self.to_filter.map(|f| f.contains(&message.to)).unwrap_or(true);
        let from_ok = self.exclude_from.is_empty() || message.from != self.exclude_from;
        to_ok && from_ok
    }
}

pub fn poll_messages(
    db: &HubDb,
    cursors: &BTreeMap<String, i64>,
    to_filter: Option<&HashSet<String>>,
    exclude_from: &str,
    limit: usize,
) -> Result<(u16, Value)> {
    let window = PollWindow {
        limit,
        scan_limit: (limit * 4).min(MAX_POLL_SCAN),
        to_filter,
        exclude_from,
    };
    let mut teams_out = Map::new();
    let mut total_bytes: usize = 0;

    for (team_name, &after_raw) in cursors {
        if is_disabled_topic(team_name) {
            return Ok(error_reply(
                400,
                "invalid-team",
                &format!("Topic '{team_name}' is retired and disabled by policy."),
            ));
        }
        if !valid_name(team_name) {
            return Ok(error_reply(400, "invalid-team", "Invalid team name in cursors"));
        }
        let after = after_raw.max(0);
        let team_page = poll_team(db, team_name, after, &window, &mut total_bytes)?;
        teams_out.insert(team_name.clone(), team_page);
    }

    Ok((
        200,
        json!({
            "protocol_version": PROTOCOL_V2,
            "server_instance_id": db.server_instance_id,
            "teams": teams_out,
        }),
    ))
}

fn empty_page(team: &TeamRow, after: i64) -> Value {
    json!({
        "exists": true,
        "team_id": team.team_id,
        "current_seq": team.current_seq,
        "next_seq": after,
        "has_more": false,
        "messages": [],
    })
}

/// Reads one team's messages after `after`, sharing the response byte budget across teams.
fn poll_team(
    db: &HubDb,
    team_name: &str,
    after: i64,
    window: &PollWindow<'_>,
    total_bytes: &mut usize,
) -> Result<Value> {
    let Some(team) = resolve_team(&db.conn, team_name)? else {
        return Ok(json!({
            "exists": false,
            "current_seq": 0,
            "next_seq": after,
            "has_more": false,
            "messages": [],
        }));
    };
    if after >= team.current_seq {
        return Ok(empty_page(&team, after));
    }

    let mut stmt = db.conn.prepare(
        "SELECT server_seq, wire_id, server_received_at, envelope_json
         FROM messages WHERE team_id = ?1 AND server_seq > ?2 ORDER BY server_seq ASC LIMIT ?3",
    )?;
    let rows = stmt.query_map(
        params![team.team_id, after, (window.scan_limit + 1) as i64],
        read_message_row,
    )?;

    let mut messages = Vec::new();
    let mut last_scanned = after;
    let mut hit_limit = false;
    let mut scanned = 0usize;
    let mut scan_has_more = false;

    for row in rows {
        if scanned >= window.scan_limit {
            scan_has_more = true;
            break;
        }
        scanned += 1;
        let (row_seq, wire_id, received_at, envelope_json) = row?;
        if let Some(message) = decode_message_row(team_name, row_seq, &wire_id, &received_at, &envelope_json) {
            if window.accepts(&message) {
                let message_bytes = message.body.len() + MESSAGE_OVERHEAD_BYTES;
                if messages.len() >= window.limit
                    || (*total_bytes > 0 && *total_bytes + message_bytes > MAX_RESPONSE_BYTES)
                {
                    hit_limit = true;
                    break;
                }
                *total_bytes += message_bytes;
                messages.push(message);
            }
        }
        last_scanned = row_seq;
    }

    let has_more = hit_limit || scan_has_more;
    let next_seq = if has_more {
        last_scanned
    } else {
        last_scanned.max(team.current_seq)
    };
    Ok(json!({
        "exists": true,
        "team_id": team.team_id,
        "current_seq": team.current_seq,
        "next_seq": next_seq,
        "has_more": has_more,
        "messages": messages,
    }))
}

/// Filters applied by `history_messages`; empty strings disable a filter.
struct HistoryFilter<'a> {
    agent: &'a str,
    sub_topic: &'a str,
    from_agent: &'a str,
    query_lower: String,
}

impl HistoryFilter<'_> {
    fn accepts(&self, message: &WireMessage) -> bool {
        let message_sub = message.sub_topic.as_deref().unwrap_or("");
        if !self.sub_topic.is_empty() && message_sub != self.sub_topic {
            return false;
        }
        if !self.from_agent.is_empty() && message.from != self.from_agent {
            return false;
        }
        if !self.agent.is_empty()
            && message.from != self.agent
            && message.to != self.agent
            && message.to != "all"
        {
            return false;
        }
        if self.query_lower.is_empty() {
            return true;
        }
        let haystack = format!("{}\n{}\n{}\n{}", message.body, message.from, message.to, message_sub)
            .to_lowercase();
        haystack.contains(&self.query_lower)
    }
}

pub fn history_messages(
    db: &HubDb,
    team_name: &str,
    agent: &str,
    limit: usize,
    sub_topic: &str,
    query_text: &str,
    from_agent: &str,
) -> Result<(u16, Value)> {
    let Some(team) = resolve_team(&db.conn, team_name)? else {
        return Ok(error_reply(404, "team-not-found", "Team not found"));
    };
    let filter = HistoryFilter {
        agent,
        sub_topic,
        from_agent,
        query_lower: query_text.to_lowercase(),
    };
    let mut stmt = db.conn.prepare(
        "SELECT server_seq, wire_id, server_received_at, envelope_json
         FROM messages WHERE team_id = ?1 ORDER BY server_seq DESC LIMIT ?2",
    )?;
    let rows = stmt.query_map(params![team.team_id, MAX_HISTORY_SCAN], read_message_row)?;
    let mut messages = Vec::new();
    let mut total_bytes = 0usize;

    for row in rows {
        let (seq, wire_id, received_at, envelope_json) = row?;
        let Some(message) = decode_message_row(team_name, seq, &wire_id, &received_at, &envelope_json) else {
            continue;
        };
        if !filter.accepts(&message) {
            continue;
        }
        let message_bytes = message.body.len() + MESSAGE_OVERHEAD_BYTES;
        if !messages.is_empty() && total_bytes + message_bytes > MAX_RESPONSE_BYTES {
            break;
        }
        total_bytes += message_bytes;
        messages.push(message);
        if messages.len() >= limit {
            break;
        }
    }
    messages.reverse();

    Ok((
        200,
        json!({
            "protocol_version": PROTOCOL_V2,
            "server_instance_id": db.server_instance_id,
            "team": team_name,
            "team_id": team.team_id,
            "current_seq": team.current_seq,
            "messages": messages,
        }),
    ))
}
