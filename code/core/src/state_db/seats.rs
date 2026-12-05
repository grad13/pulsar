//! Seat registry (common seat row, kind-specific extension rows, team membership).

use super::{now_epoch, SeatRecord, StateDb};
use crate::types::SeatKind;
use anyhow::Result;
use rusqlite::{params, Connection, Row};
use std::collections::HashMap;

fn seat_from_row(r: &Row<'_>) -> rusqlite::Result<SeatRecord> {
    let kind_str: String = r.get(1)?;
    let kind = SeatKind::parse(&kind_str).unwrap_or(SeatKind::Agy);
    Ok(SeatRecord {
        name: r.get(0)?,
        kind,
        target: r.get(2)?,
        updated_at: r.get(3)?,
        cwd: r.get(4)?,
        is_auto: r.get::<_, i64>(5)? != 0,
        teams: Vec::new(),
        session_id: r.get(6)?,
        claude_config_dir: r.get(7)?,
        messaging_token: r.get(8)?,
        pid: r.get(9)?,
        codex_home: r.get(10)?,
    })
}

/// Upsert the kind-specific extension row (`claude_seats` / `codex_seats`).
fn upsert_seat_extension(tx: &Connection, seat: &SeatRecord) -> Result<()> {
    match seat.kind {
        SeatKind::Claude => {
            tx.execute(
                "INSERT INTO claude_seats (seat_name, kind, session_id, claude_config_dir, messaging_token, pid)
                 VALUES (?1, 'claude', ?2, ?3, ?4, ?5)
                 ON CONFLICT(seat_name) DO UPDATE SET
                    session_id = excluded.session_id,
                    claude_config_dir = excluded.claude_config_dir,
                    messaging_token = excluded.messaging_token,
                    pid = excluded.pid",
                params![
                    seat.name,
                    seat.session_id.as_deref(),
                    seat.claude_config_dir.as_deref(),
                    seat.messaging_token.as_deref(),
                    seat.pid,
                ],
            )?;
        }
        SeatKind::Codex => {
            tx.execute(
                "INSERT INTO codex_seats (seat_name, kind, codex_home)
                 VALUES (?1, 'codex', ?2)
                 ON CONFLICT(seat_name) DO UPDATE SET codex_home = excluded.codex_home",
                params![seat.name, seat.codex_home.as_deref()],
            )?;
        }
        SeatKind::Agy => {}
    }
    Ok(())
}

impl StateDb {
    pub fn upsert_seat(&mut self, seat: &SeatRecord) -> Result<()> {
        let updated_at = if seat.updated_at > 0 {
            seat.updated_at
        } else {
            now_epoch()
        };
        let tx = self.conn.transaction()?;
        // Remove conflicting seat with same (kind, target) under a different name.
        tx.execute(
            "DELETE FROM seats WHERE kind = ?1 AND target = ?2 AND name != ?3",
            params![seat.kind.as_str(), seat.target, seat.name],
        )?;
        tx.execute(
            "INSERT INTO seats (name, kind, target, updated_at, cwd, is_auto)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(name) DO UPDATE SET
                kind = excluded.kind,
                target = excluded.target,
                updated_at = excluded.updated_at,
                cwd = excluded.cwd,
                is_auto = excluded.is_auto",
            params![
                seat.name,
                seat.kind.as_str(),
                seat.target,
                updated_at,
                seat.cwd.as_deref(),
                i64::from(seat.is_auto),
            ],
        )?;
        tx.execute("DELETE FROM seat_teams WHERE seat_name = ?1", params![seat.name])?;
        for team in &seat.teams {
            Self::ensure_team_tx(&tx, team)?;
            tx.execute(
                "INSERT OR IGNORE INTO seat_teams (seat_name, team) VALUES (?1, ?2)",
                params![seat.name, team],
            )?;
        }
        upsert_seat_extension(&tx, seat)?;
        tx.commit()?;
        Ok(())
    }

    pub fn remove_seat(&mut self, name: &str) -> Result<bool> {
        let deleted = self
            .conn
            .execute("DELETE FROM seats WHERE name = ?1", params![name])?;
        Ok(deleted > 0)
    }

    pub fn list_seats(&self) -> Result<Vec<SeatRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT s.name, s.kind, s.target, s.updated_at, s.cwd, s.is_auto,
                    cl.session_id, cl.claude_config_dir, cl.messaging_token, cl.pid,
                    cx.codex_home
             FROM seats s
             LEFT JOIN claude_seats cl ON cl.seat_name = s.name
             LEFT JOIN codex_seats cx ON cx.seat_name = s.name
             ORDER BY s.name ASC",
        )?;
        let mut seats: Vec<SeatRecord> = stmt
            .query_map([], seat_from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let mut teams_by_seat = self.load_seat_teams()?;
        for seat in &mut seats {
            if let Some(teams) = teams_by_seat.remove(&seat.name) {
                seat.teams = teams;
            }
        }
        Ok(seats)
    }

    fn load_seat_teams(&self) -> Result<HashMap<String, Vec<String>>> {
        let mut stmt = self
            .conn
            .prepare("SELECT seat_name, team FROM seat_teams ORDER BY team ASC")?;
        let mut teams_by_seat: HashMap<String, Vec<String>> = HashMap::new();
        for row in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (seat_name, team) = row?;
            teams_by_seat.entry(seat_name).or_default().push(team);
        }
        Ok(teams_by_seat)
    }

    /// Return `subscriptions ∪ seat_teams` — the watch/sync invariant.
    pub fn effective_monitored_teams(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT team FROM subscriptions
             UNION
             SELECT team FROM seat_teams
             ORDER BY team ASC",
        )?;
        let teams = stmt
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        Ok(teams)
    }
}
