//! Agent presence: heartbeat upserts and active-recipient lookups.

use anyhow::Result;
use chrono::Utc;
use pulsar_core::policy::{is_official_role, now_utc, valid_name};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeSet;

const PRESENCE_TTL_SECS: i64 = 7 * 86400;
const ACTIVE_SEAT_PRESENCE_SECS: i64 = 2 * 3600;

fn presence_cutoff() -> i64 {
    Utc::now().timestamp() - PRESENCE_TTL_SECS
}

pub fn remove_presence(conn: &Connection, agent: &str) -> Result<()> {
    if agent.trim().is_empty() {
        return Ok(());
    }
    conn.execute("DELETE FROM presence WHERE agent = ?1", params![agent.trim()])?;
    Ok(())
}

pub fn looks_like_seat_id(name: &str) -> bool {
    name.starts_with("antigravity-") || name.starts_with("claude-") || name.starts_with("codex-")
}

/// Rejects raw seat IDs that are inactive (>2h) when the target team has an active role holder.
pub fn stale_seat_recipient_error(
    conn: &Connection,
    team: &str,
    to_agent: &str,
) -> Result<Option<String>> {
    if !looks_like_seat_id(to_agent) {
        return Ok(None);
    }
    let now = now_utc();
    let holds_any_role: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM roles WHERE holder_agent = ?1 AND expires_at > ?2 LIMIT 1",
            params![to_agent, now],
            |r| r.get(0),
        )
        .optional()?;
    if holds_any_role.is_some() {
        return Ok(None);
    }
    let active_team_holder: Option<String> = conn
        .query_row(
            "SELECT holder_agent FROM roles WHERE role_name = ?1 AND holder_agent != '' AND expires_at > ?2 LIMIT 1",
            params![team, now],
            |r| r.get(0),
        )
        .optional()?;
    let Some(holder) = active_team_holder.filter(|h| h != to_agent) else {
        return Ok(None);
    };
    let active_cutoff = Utc::now().timestamp() - ACTIVE_SEAT_PRESENCE_SECS;
    let recently_seen: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM presence WHERE agent = ?1 AND last_seen_at >= ?2 LIMIT 1",
            params![to_agent, active_cutoff],
            |r| r.get(0),
        )
        .optional()?;
    if recently_seen.is_some() {
        return Ok(None);
    }
    Ok(Some(format!(
        "Recipient '{to_agent}' is inactive and does not hold role '{team}' (active holder: '{holder}'). Send to '{team}' instead, or pass --force."
    )))
}

pub fn touch_presence(conn: &Connection, agent: &str, base_agent: &str) -> Result<()> {
    if pulsar_core::identity::is_tool_identity(agent) || !valid_name(agent) {
        return Ok(());
    }
    let base = if valid_name(base_agent) {
        base_agent
    } else {
        agent
    };
    let now_ts = Utc::now().timestamp();
    conn.execute(
        "INSERT INTO presence (agent, base_agent, last_seen_at) VALUES (?1, ?2, ?3)
         ON CONFLICT(agent) DO UPDATE SET base_agent = excluded.base_agent, last_seen_at = excluded.last_seen_at",
        params![agent, base, now_ts],
    )?;
    Ok(())
}

pub fn active_recipients(conn: &Connection) -> Result<Vec<String>> {
    let cutoff = presence_cutoff();
    conn.execute("DELETE FROM presence WHERE last_seen_at < ?1", params![cutoff])?;
    let mut names = BTreeSet::new();
    let mut stmt = conn.prepare("SELECT agent, base_agent FROM presence WHERE last_seen_at >= ?1")?;
    for row in stmt.query_map(params![cutoff], |presence_row| {
        Ok((presence_row.get::<_, String>(0)?, presence_row.get::<_, String>(1)?))
    })? {
        let (agent, base_agent) = row?;
        if !agent.is_empty() {
            names.insert(agent);
        }
        if !base_agent.is_empty() {
            names.insert(base_agent);
        }
    }
    Ok(names.into_iter().collect())
}

pub fn recipient_known(conn: &Connection, to_agent: &str, from_agent: &str) -> Result<bool> {
    if to_agent == "all" || to_agent == "user" || (!from_agent.is_empty() && to_agent == from_agent)
    {
        return Ok(true);
    }
    if is_official_role(to_agent) {
        return Ok(true);
    }
    let role: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM roles WHERE role_name = ?1 AND holder_agent != '' AND expires_at > ?2 LIMIT 1",
            params![to_agent, now_utc()],
            |r| r.get(0),
        )
        .optional()?;
    if role.is_some() {
        return Ok(true);
    }
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM presence WHERE last_seen_at >= ?1 AND (agent = ?2 OR base_agent = ?2) LIMIT 1",
            params![presence_cutoff(), to_agent],
            |r| r.get(0),
        )
        .optional()?;
    Ok(found.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HubDb;
    use tempfile::{tempdir, TempDir};

    fn open_db() -> (HubDb, TempDir) {
        let dir = tempdir().unwrap();
        (HubDb::open(dir.path().join("hub.sqlite")).unwrap(), dir)
    }

    fn insert_role(conn: &Connection, role: &str, holder: &str, expires_at: &str) {
        conn.execute(
            "INSERT INTO roles (role_name, holder_agent, expires_at, updated_at) VALUES (?1, ?2, ?3, ?4)",
            params![role, holder, expires_at, now_utc()],
        )
        .unwrap();
    }

    #[test]
    fn official_role_on_another_topic_is_known() {
        let (db, _dir) = open_db();
        let role = &pulsar_core::policy::official_roles()[0];

        assert!(recipient_known(&db.conn, role, "alice").unwrap());
    }

    #[test]
    fn active_custom_role_is_known() {
        let (db, _dir) = open_db();
        insert_role(&db.conn, "reviewer", "bob", "2999-01-01T00:00:00.000000Z");

        assert!(recipient_known(&db.conn, "reviewer", "alice").unwrap());
    }

    #[test]
    fn expired_custom_role_is_unknown() {
        let (db, _dir) = open_db();
        insert_role(&db.conn, "reviewer", "bob", "2000-01-01T00:00:00.000000Z");

        assert!(!recipient_known(&db.conn, "reviewer", "alice").unwrap());
    }

    #[test]
    fn unheld_custom_role_is_unknown() {
        let (db, _dir) = open_db();
        insert_role(&db.conn, "reviewer", "", "2999-01-01T00:00:00.000000Z");

        assert!(!recipient_known(&db.conn, "reviewer", "alice").unwrap());
    }

    #[test]
    fn stale_seat_is_rejected_when_team_has_active_role_holder() {
        let (db, _dir) = open_db();
        insert_role(&db.conn, "ops", "antigravity-79d6f253", "2999-01-01T00:00:00.000000Z");
        let stale_ts = Utc::now().timestamp() - (3 * 3600);
        db.conn
            .execute(
                "INSERT INTO presence (agent, base_agent, last_seen_at) VALUES (?1, ?2, ?3)",
                params!["antigravity-3841eb05", "antigravity", stale_ts],
            )
            .unwrap();

        let err = stale_seat_recipient_error(&db.conn, "ops", "antigravity-3841eb05").unwrap();
        assert!(err.is_some());
        assert!(err.unwrap().contains("antigravity-79d6f253"));
    }

    #[test]
    fn recently_active_non_role_seat_is_allowed() {
        let (db, _dir) = open_db();
        insert_role(&db.conn, "ops", "antigravity-79d6f253", "2999-01-01T00:00:00.000000Z");
        touch_presence(&db.conn, "claude-6899a583", "claude").unwrap();

        assert!(stale_seat_recipient_error(&db.conn, "ops", "claude-6899a583")
            .unwrap()
            .is_none());
    }

    #[test]
    fn remove_presence_clears_signed_off_agent() {
        let (db, _dir) = open_db();
        touch_presence(&db.conn, "antigravity-0b084187", "antigravity").unwrap();
        assert!(recipient_known(&db.conn, "antigravity-0b084187", "alice").unwrap());

        remove_presence(&db.conn, "antigravity-0b084187").unwrap();
        assert!(!recipient_known(&db.conn, "antigravity-0b084187", "alice").unwrap());
    }
}
