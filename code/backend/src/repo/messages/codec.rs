//! Direct mapping of normalized `messages` rows into `WireMessage` (zero JSON/Base64).

use pulsar_core::policy::sanitize_label;
use pulsar_core::types::WireMessage;

/// Normalized `(server_seq, wire_id, from_agent, to_agent, sub_topic, body, created_at)` row.
pub(super) type RawMessageRow = (i64, String, String, String, Option<String>, String, String);

pub(super) const MESSAGE_SELECT_COLS: &str =
    "server_seq, wire_id, from_agent, to_agent, sub_topic, body, created_at";

pub(super) fn read_message_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawMessageRow> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
        row.get(6)?,
    ))
}

pub fn decode_message_row(team_name: &str, raw: RawMessageRow) -> WireMessage {
    let (seq, wire_id, from_agent, to_agent, sub_topic, body, created_at) = raw;
    WireMessage {
        seq,
        wire_id,
        team: team_name.to_string(),
        from: sanitize_label(&from_agent),
        to: sanitize_label(&to_agent),
        at: created_at,
        body,
        sub_topic: sub_topic
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(sanitize_label),
    }
}
