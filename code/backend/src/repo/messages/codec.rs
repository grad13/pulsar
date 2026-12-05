//! Decoding of stored message rows into `WireMessage`.

use crate::db::b64_decode;
use pulsar_core::policy::sanitize_label;
use pulsar_core::types::WireMessage;
use serde_json::Value;

/// Raw `(server_seq, wire_id, server_received_at, envelope_json)` columns of a message row.
pub(super) type RawMessageRow = (i64, String, String, String);

/// Reads the four message columns selected in that order.
pub(super) fn read_message_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawMessageRow> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
}

pub fn decode_message_row(
    team_name: &str,
    server_seq: i64,
    wire_id: &str,
    server_received_at: &str,
    envelope_json: &str,
) -> Option<WireMessage> {
    let envelope: Value = serde_json::from_str(envelope_json).ok()?;
    if envelope.get("cipher")?.as_str()? != "none" {
        return None;
    }
    let blob = envelope.get("blob")?.as_str()?;
    let decoded = b64_decode(blob)?;
    let projection: Value = serde_json::from_slice(&decoded).ok()?;
    let fields = projection.as_object()?;
    if fields.contains_key("kind") {
        return None;
    }
    let text = |key: &str| fields.get(key).and_then(|v| v.as_str());
    let sub_topic = text("sub_topic")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(sanitize_label);
    Some(WireMessage {
        seq: server_seq,
        wire_id: wire_id.to_string(),
        team: team_name.to_string(),
        from: sanitize_label(text("from_agent").unwrap_or("?")),
        to: sanitize_label(text("to_agent").unwrap_or("?")),
        at: text("created_at")
            .filter(|s| !s.is_empty())
            .unwrap_or(server_received_at)
            .to_string(),
        body: text("body").unwrap_or("").to_string(),
        sub_topic,
    })
}
