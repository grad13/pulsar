//! Sub-topic records: listing, versioned creation, upsert, and activity timestamps.

use super::registry::ensure_team_in_tx;
use crate::db::HubDb;
use anyhow::Result;
use pulsar_core::policy::{is_versioned_topic, now_utc, parse_semver_subtopic};
use pulsar_core::types::SubtopicRecord;
use rusqlite::{params, Connection, OptionalExtension};

pub fn list_subtopics(
    conn: &Connection,
    team_name: &str,
    include_archived: bool,
) -> Result<Vec<SubtopicRecord>> {
    let mut sql =
        "SELECT team_name, sub_topic, status, is_latest, created_at, updated_at FROM subtopics WHERE 1=1"
            .to_string();
    let mut bind_values: Vec<String> = Vec::new();
    if !team_name.is_empty() {
        bind_values.push(team_name.to_string());
        sql.push_str(&format!(" AND team_name = ?{}", bind_values.len()));
    }
    if !include_archived {
        sql.push_str(" AND status = 'active'");
    }
    sql.push_str(" ORDER BY team_name ASC, is_latest DESC, updated_at DESC, sub_topic ASC");
    let mut stmt = conn.prepare(&sql)?;
    let records = stmt
        .query_map(rusqlite::params_from_iter(bind_values.iter()), row_to_subtopic)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(records)
}

pub fn get_subtopic(
    conn: &Connection,
    team_name: &str,
    sub_topic: &str,
) -> Result<Option<SubtopicRecord>> {
    conn.query_row(
        "SELECT team_name, sub_topic, status, is_latest, created_at, updated_at
         FROM subtopics WHERE team_name = ?1 AND sub_topic = ?2",
        params![team_name, sub_topic],
        row_to_subtopic,
    )
    .optional()
    .map_err(Into::into)
}

/// For a versioned topic, decides whether `sub_topic` becomes latest and archives the
/// previous latest when the new semver is newer. Returns `(is_latest, archived_previous)`.
fn promote_if_newer(
    conn: &Connection,
    team_name: &str,
    sub_topic: &str,
    now: &str,
) -> Result<(i64, Option<String>)> {
    let current_latest: Option<String> = conn
        .query_row(
            "SELECT sub_topic FROM subtopics WHERE team_name = ?1 AND is_latest = 1 LIMIT 1",
            params![team_name],
            |r| r.get(0),
        )
        .optional()?;
    let Some(old_sub) = current_latest else {
        return Ok((1, None));
    };
    let new_version = parse_semver_subtopic(sub_topic);
    let old_version = parse_semver_subtopic(&old_sub);
    if new_version.is_some() && (old_version.is_none() || new_version > old_version) {
        conn.execute(
            "UPDATE subtopics SET status = 'archived', is_latest = 0, updated_at = ?1
             WHERE team_name = ?2 AND sub_topic = ?3",
            params![now, team_name, old_sub],
        )?;
        return Ok((1, Some(old_sub)));
    }
    Ok((0, None))
}

pub fn create_subtopic_on_demand(
    db: &mut HubDb,
    team_name: &str,
    sub_topic: &str,
) -> Result<(SubtopicRecord, bool, Option<String>)> {
    let now = now_utc();
    let tx = db
        .conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    ensure_team_in_tx(&tx, team_name)?;
    if let Some(existing) = get_subtopic(&tx, team_name, sub_topic)? {
        tx.commit()?;
        return Ok((existing, false, None));
    }
    let (is_latest, archived_previous) = if is_versioned_topic(team_name) {
        promote_if_newer(&tx, team_name, sub_topic, &now)?
    } else {
        (0, None)
    };
    tx.execute(
        "INSERT INTO subtopics (team_name, sub_topic, status, is_latest, created_at, updated_at)
         VALUES (?1, ?2, 'active', ?3, ?4, ?5)",
        params![team_name, sub_topic, is_latest, now, now],
    )?;
    let record = get_subtopic(&tx, team_name, sub_topic)?.expect("inserted subtopic");
    tx.commit()?;
    Ok((record, true, archived_previous))
}

fn known_status(status: Option<&str>) -> Option<&str> {
    status.filter(|s| *s == "active" || *s == "archived")
}

pub fn upsert_subtopic(
    db: &mut HubDb,
    team_name: &str,
    sub_topic: &str,
    status: Option<&str>,
    is_latest: Option<bool>,
) -> Result<SubtopicRecord> {
    let now = now_utc();
    let tx = db
        .conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    ensure_team_in_tx(&tx, team_name)?;
    let existing = get_subtopic(&tx, team_name, sub_topic)?;
    if is_latest == Some(true) {
        tx.execute(
            "UPDATE subtopics SET is_latest = 0 WHERE team_name = ?1",
            params![team_name],
        )?;
    }
    match existing {
        None => {
            let new_status = known_status(status).unwrap_or("active");
            let latest_flag = i64::from(is_latest == Some(true));
            tx.execute(
                "INSERT INTO subtopics (team_name, sub_topic, status, is_latest, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![team_name, sub_topic, new_status, latest_flag, now, now],
            )?;
        }
        Some(previous) => {
            let new_status = known_status(status).unwrap_or(&previous.status);
            let latest_flag = if new_status == "archived" && is_latest.is_none() {
                0
            } else {
                is_latest.map(i64::from).unwrap_or(i64::from(previous.is_latest))
            };
            tx.execute(
                "UPDATE subtopics SET status = ?1, is_latest = ?2, updated_at = ?3
                 WHERE team_name = ?4 AND sub_topic = ?5",
                params![new_status, latest_flag, now, team_name, sub_topic],
            )?;
        }
    }
    let record = get_subtopic(&tx, team_name, sub_topic)?.expect("upserted subtopic");
    tx.commit()?;
    Ok(record)
}

pub fn record_message_activity(conn: &Connection, team_name: &str, sub_topic: &str, at: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO subtopics (team_name, sub_topic, status, is_latest, created_at, updated_at)
         VALUES (?1, ?2, 'active', 0, ?3, ?4)
         ON CONFLICT(team_name, sub_topic) DO UPDATE SET
            updated_at = CASE WHEN excluded.updated_at > subtopics.updated_at
                         THEN excluded.updated_at ELSE subtopics.updated_at END",
        params![team_name, sub_topic, at, at],
    )?;
    Ok(())
}

fn row_to_subtopic(row: &rusqlite::Row<'_>) -> rusqlite::Result<SubtopicRecord> {
    Ok(SubtopicRecord {
        team: row.get(0)?,
        sub_topic: row.get(1)?,
        status: row.get(2)?,
        is_latest: row.get::<_, i64>(3)? != 0,
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
    })
}
