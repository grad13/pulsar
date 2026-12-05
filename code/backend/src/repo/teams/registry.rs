//! Team registry: lookup, idempotent creation, and listing.

use crate::db::HubDb;
use anyhow::Result;
use pulsar_core::policy::{now_utc, uuid_v7};
use pulsar_core::types::TeamRecord;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeSet;

#[derive(Debug, Clone)]
pub struct TeamRow {
    pub team_id: String,
    pub team_name: String,
    pub current_seq: i64,
    pub registered_at: String,
}

pub fn resolve_team(conn: &Connection, team_name: &str) -> Result<Option<TeamRow>> {
    conn.query_row(
        "SELECT team_id, team_name, current_seq, registered_at FROM teams
         WHERE team_name = ?1 ORDER BY registered_at ASC, team_id ASC LIMIT 1",
        params![team_name],
        |row| {
            Ok(TeamRow {
                team_id: row.get(0)?,
                team_name: row.get(1)?,
                current_seq: row.get(2)?,
                registered_at: row.get(3)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

pub fn ensure_team_in_tx(conn: &Connection, team_name: &str) -> Result<(TeamRow, bool)> {
    if let Some(existing) = resolve_team(conn, team_name)? {
        return Ok((existing, false));
    }
    let team_id = uuid_v7();
    let registered_at = now_utc();
    conn.execute(
        "INSERT INTO teams (team_id, team_name, cipher_profile, registered_at, current_seq, members_revision)
         VALUES (?1, ?2, 'none', ?3, 0, 0)",
        params![team_id, team_name, registered_at],
    )?;
    Ok((
        TeamRow {
            team_id,
            team_name: team_name.to_string(),
            current_seq: 0,
            registered_at,
        },
        true,
    ))
}

pub fn ensure_team(db: &mut HubDb, team_name: &str) -> Result<(TeamRow, bool)> {
    let tx = db
        .conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let ensured = ensure_team_in_tx(&tx, team_name)?;
    tx.commit()?;
    Ok(ensured)
}

pub fn list_teams(conn: &Connection, name_filter: &str) -> Result<Vec<TeamRecord>> {
    let sql = if name_filter.is_empty() {
        "SELECT team_id, team_name, registered_at, current_seq FROM teams ORDER BY registered_at ASC, team_id ASC"
    } else {
        "SELECT team_id, team_name, registered_at, current_seq FROM teams WHERE team_name = ?1 ORDER BY registered_at ASC, team_id ASC LIMIT 16"
    };
    let mut stmt = conn.prepare(sql)?;
    let mapper = |row: &rusqlite::Row<'_>| {
        Ok(TeamRecord {
            team_id: row.get(0)?,
            team_name: row.get(1)?,
            registered_at: row.get(2)?,
            current_seq: row.get(3)?,
        })
    };
    let rows: Vec<TeamRecord> = if name_filter.is_empty() {
        stmt.query_map([], mapper)?
            .collect::<rusqlite::Result<Vec<_>>>()?
    } else {
        stmt.query_map(params![name_filter], mapper)?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    // Keep only the oldest registration of each team name.
    let mut seen = BTreeSet::new();
    Ok(rows
        .into_iter()
        .filter(|record| seen.insert(record.team_name.clone()))
        .collect())
}
