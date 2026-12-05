//! `send_message`: validation, envelope encoding, and idempotent insertion.

use super::{error_reply, MAX_BLOB_BYTES};
use crate::db::{b64_encode, HubDb};
use crate::repo::teams::{
    ensure_team_in_tx, posting_subtopic_error, recipient_known, record_message_activity,
    resolve_team, stale_seat_recipient_error, touch_presence, TeamRow,
};
use anyhow::Result;
use pulsar_core::identity::is_tool_identity;
use pulsar_core::policy::{
    is_disabled_topic, is_role_address, legacy_team_replacement, now_utc, sanitize_label,
    valid_name, valid_subtopic, PROTOCOL_V2,
};
use pulsar_core::types::WireMessage;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct SendRequest {
    pub team: String,
    pub from: String,
    pub to: String,
    pub body: String,
    pub wire_id: Option<String>,
    pub create_if_missing: bool,
    pub force: bool,
    pub base_agent: String,
    pub sub_topic: String,
    pub created_at: Option<String>,
}

/// `(status, response body, event to broadcast when stored)`.
type SendOutcome = (u16, Value, Option<WireMessage>);

fn rejected((status, body): (u16, Value)) -> SendOutcome {
    (status, body, None)
}

/// Trimmed and normalized fields of a `SendRequest`.
struct Outgoing {
    team_name: String,
    from_agent: String,
    to_agent: String,
    sub_topic: String,
    body: String,
    role_recipient: bool,
}

impl Outgoing {
    fn from_request(req: &SendRequest) -> Self {
        let team_name = req.team.trim().to_string();
        let to_agent = req.to.trim().to_string();
        Self {
            role_recipient: is_role_address(&team_name, &to_agent),
            from_agent: req.from.trim().to_string(),
            sub_topic: req.sub_topic.trim().to_string(),
            body: req.body.replace("\r\n", "\n"),
            team_name,
            to_agent,
        }
    }

    /// Request-shape checks, in the order clients observe them.
    fn validation_error(&self) -> Option<(u16, Value)> {
        let team_name = &self.team_name;
        if self.to_agent.starts_with("role:") && !self.role_recipient {
            return Some(error_reply(400, "role-team-mismatch", "Role recipient must match an allowed team"));
        }
        if is_disabled_topic(team_name) {
            return Some(error_reply(
                400,
                "invalid-team",
                &format!("Topic '{team_name}' is retired and disabled by policy."),
            ));
        }
        if self.to_agent.starts_with("tool:") {
            return Some(error_reply(
                400,
                "tool-send-only",
                &format!("Cannot send messages to send-only tool identity '{}'", self.to_agent),
            ));
        }
        if !valid_name(team_name)
            || (!valid_name(&self.from_agent) && !is_tool_identity(&self.from_agent))
            || !valid_name(&self.to_agent)
        {
            return Some(error_reply(
                400,
                "invalid-request",
                "Valid team, from, and to names are required",
            ));
        }
        if let Some((parent, sub)) = legacy_team_replacement(team_name) {
            return Some(error_reply(
                400,
                "legacy-team-deprecated",
                &format!("Team '{team_name}' is retired; use topic '{parent}' with sub_topic '{sub}' instead"),
            ));
        }
        if !self.sub_topic.is_empty() && !valid_subtopic(&self.sub_topic) {
            return Some(error_reply(400, "invalid-subtopic", "Invalid sub_topic name"));
        }
        if self.body.trim().is_empty() {
            return Some(error_reply(400, "empty-body", "Message body cannot be empty"));
        }
        None
    }
}

/// Uses the client wire_id when it is a UUIDv4, or mints a new one when absent.
fn resolve_wire_id(raw: Option<&str>) -> Result<String, (u16, Value)> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => Ok(Uuid::new_v4().to_string()),
        Some(trimmed) => match Uuid::parse_str(trimmed) {
            Ok(uuid) if uuid.get_version_num() == 4 => Ok(trimmed.to_string()),
            _ => Err(error_reply(400, "invalid-wire-id", "wire_id must be a UUIDv4")),
        },
    }
}

/// Sub-topic and recipient checks that `force` bypasses.
fn delivery_policy_error(conn: &Connection, outgoing: &Outgoing) -> Result<Option<(u16, Value)>> {
    if !outgoing.sub_topic.is_empty() || !outgoing.role_recipient {
        if let Some((status, envelope)) =
            posting_subtopic_error(conn, &outgoing.team_name, &outgoing.sub_topic)?
        {
            return Ok(Some((status, serde_json::to_value(envelope)?)));
        }
    }
    if !outgoing.role_recipient && !recipient_known(conn, &outgoing.to_agent, &outgoing.from_agent)? {
        let hint = " (use a configured role, an active custom role, 'all', or pass --force)";
        return Ok(Some(error_reply(
            400,
            "unknown-recipient",
            &format!("Unknown recipient '{}'{hint}", outgoing.to_agent),
        )));
    }
    if !outgoing.role_recipient && outgoing.to_agent != outgoing.from_agent {
        if let Some(msg) =
            stale_seat_recipient_error(conn, &outgoing.team_name, &outgoing.to_agent)?
        {
            return Ok(Some(error_reply(400, "stale-recipient", &msg)));
        }
    }
    Ok(None)
}

/// Encodes the plaintext envelope; `None` when the projection exceeds `MAX_BLOB_BYTES`.
fn encode_envelope(outgoing: &Outgoing, at: &str) -> Result<Option<String>> {
    let mut projection = json!({
        "body": outgoing.body,
        "created_at": at,
        "from_agent": outgoing.from_agent,
        "to_agent": outgoing.to_agent,
    });
    if !outgoing.sub_topic.is_empty() {
        projection
            .as_object_mut()
            .unwrap()
            .insert("sub_topic".into(), Value::String(outgoing.sub_topic.clone()));
    }
    let encoded_projection = serde_json::to_vec(&projection)?;
    if encoded_projection.len() > MAX_BLOB_BYTES {
        return Ok(None);
    }
    let envelope = json!({
        "v": 1,
        "cipher": "none",
        "key_id": Value::Null,
        "blob": b64_encode(&encoded_projection),
    });
    Ok(Some(serde_json::to_string(&envelope)?))
}

pub fn send_message(db: &mut HubDb, req: SendRequest) -> Result<SendOutcome> {
    let outgoing = Outgoing::from_request(&req);
    if let Some(rejection) = outgoing.validation_error() {
        return Ok(rejected(rejection));
    }
    let wire_id = match resolve_wire_id(req.wire_id.as_deref()) {
        Ok(wire_id) => wire_id,
        Err(rejection) => return Ok(rejected(rejection)),
    };

    touch_presence(&db.conn, &outgoing.from_agent, req.base_agent.trim())?;

    if !req.force {
        if let Some(rejection) = delivery_policy_error(&db.conn, &outgoing)? {
            return Ok(rejected(rejection));
        }
    }

    let at = req
        .created_at
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .unwrap_or_else(now_utc);
    let Some(envelope_json) = encode_envelope(&outgoing, &at)? else {
        return Ok(rejected(error_reply(
            413,
            "payload-too-large",
            "Message body exceeds max_blob_bytes",
        )));
    };
    store_message(db, outgoing, &wire_id, &at, &envelope_json, req.create_if_missing)
}

fn receipt(
    instance_id: &str,
    team: &TeamRow,
    team_name: &str,
    server_seq: i64,
    wire_id: &str,
    at: &str,
    disposition: &str,
) -> Value {
    json!({
        "protocol_version": PROTOCOL_V2,
        "server_instance_id": instance_id,
        "team_id": team.team_id,
        "team": team_name,
        "server_seq": server_seq,
        "wire_id": wire_id,
        "at": at,
        "disposition": disposition,
    })
}

/// Inserts the message under the next team seq, or reports the existing seq for a known wire_id.
fn store_message(
    db: &mut HubDb,
    outgoing: Outgoing,
    wire_id: &str,
    at: &str,
    envelope_json: &str,
    create_if_missing: bool,
) -> Result<SendOutcome> {
    let instance_id = db.server_instance_id.clone();
    let team_name = &outgoing.team_name;
    let tx = db
        .conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let team = if create_if_missing {
        ensure_team_in_tx(&tx, team_name)?.0
    } else {
        match resolve_team(&tx, team_name)? {
            Some(team) => team,
            None => {
                tx.rollback()?;
                return Ok(rejected(error_reply(404, "team-not-found", "Team not found")));
            }
        }
    };

    let existing: Option<(i64, String)> = tx
        .query_row(
            "SELECT server_seq, server_received_at FROM messages WHERE team_id = ?1 AND wire_id = ?2",
            params![team.team_id, wire_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((seq, received_at)) = existing {
        tx.commit()?;
        let body = receipt(&instance_id, &team, team_name, seq, wire_id, &received_at, "duplicate");
        return Ok((200, body, None));
    }

    let next_seq = team.current_seq + 1;
    tx.execute(
        "INSERT INTO messages (team_id, server_seq, wire_id, server_received_at, envelope_json)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![team.team_id, next_seq, wire_id, at, envelope_json],
    )?;
    tx.execute(
        "UPDATE teams SET current_seq = ?1 WHERE team_id = ?2",
        params![next_seq, team.team_id],
    )?;
    if !outgoing.sub_topic.is_empty() {
        record_message_activity(&tx, team_name, &outgoing.sub_topic, at)?;
    }
    tx.commit()?;

    let body = receipt(&instance_id, &team, team_name, next_seq, wire_id, at, "stored");
    let event = WireMessage {
        seq: next_seq,
        wire_id: wire_id.to_string(),
        team: team_name.clone(),
        from: sanitize_label(&outgoing.from_agent),
        to: sanitize_label(&outgoing.to_agent),
        at: at.to_string(),
        sub_topic: if outgoing.sub_topic.is_empty() {
            None
        } else {
            Some(sanitize_label(&outgoing.sub_topic))
        },
        body: outgoing.body,
    };
    Ok((200, body, Some(event)))
}
