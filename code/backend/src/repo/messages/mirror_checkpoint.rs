//! Pending-mirror scan and per-team mirror checkpoints.

use super::codec::decode_message_row;
use anyhow::Result;
use pulsar_core::policy::disabled_topic_name;
use pulsar_core::types::WireMessage;
use rusqlite::{params, Connection};

#[derive(Debug, Clone)]
pub struct MirrorItem {
    pub team_id: String,
    pub team: String,
    pub seq: i64,
    pub msg: Option<WireMessage>,
}

pub fn pending_mirror_messages(conn: &Connection, limit: usize) -> Result<Vec<MirrorItem>> {
    let mut stmt = conn.prepare(
        "SELECT t.team_id, t.team_name, m.server_seq, m.wire_id, m.from_agent, m.to_agent, m.sub_topic, m.body, m.created_at
         FROM messages m
         JOIN teams t ON t.team_id = m.team_id
         LEFT JOIN mirror_state ms ON ms.team_id = m.team_id
         WHERE t.team_name != ?1 AND m.server_seq > COALESCE(ms.mirrored_seq, 0)
         ORDER BY m.team_id ASC, m.server_seq ASC
         LIMIT ?2",
    )?;
    let items = stmt
        .query_map(params![disabled_topic_name(), limit.max(1) as i64], |row| {
            let team_id: String = row.get(0)?;
            let team: String = row.get(1)?;
            let seq: i64 = row.get(2)?;
            let raw = (
                seq,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
            );
            let msg = Some(decode_message_row(&team, raw));
            Ok(MirrorItem {
                team_id,
                team,
                seq,
                msg,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(items)
}

pub fn mark_mirrored(conn: &Connection, team_id: &str, seq: i64) -> Result<()> {
    conn.execute(
        "INSERT INTO mirror_state (team_id, mirrored_seq) VALUES (?1, ?2)
         ON CONFLICT(team_id) DO UPDATE SET mirrored_seq = MAX(mirror_state.mirrored_seq, excluded.mirrored_seq)",
        params![team_id, seq],
    )?;
    Ok(())
}
