//! Per-seat delivery status (state transitions, backoff, last unread seq).

use super::{now_epoch_f64, WatchStore};
use crate::types::SeatKind;
use anyhow::Result;
use rusqlite::{params, Row};

#[derive(Debug, Clone, PartialEq)]
pub struct SeatStatus {
    pub seat_name: String,
    pub kind: String,
    pub state: String,
    pub reason: String,
    pub since: f64,
    pub last_attempt_at: f64,
    pub backoff_sec: i64,
    pub next_retry_at: f64,
    pub last_unread_seq: i64,
}

fn seat_status_from_row(r: &Row<'_>) -> rusqlite::Result<SeatStatus> {
    Ok(SeatStatus {
        seat_name: r.get(0)?,
        kind: r.get(1)?,
        state: r.get(2)?,
        reason: r.get(3)?,
        since: r.get(4)?,
        last_attempt_at: r.get(5)?,
        backoff_sec: r.get(6)?,
        next_retry_at: r.get(7)?,
        last_unread_seq: r.get(8)?,
    })
}

impl WatchStore {
    pub fn record_seat_result(
        &mut self,
        seat_name: &str,
        kind: SeatKind,
        state: &str,
        reason: &str,
        backoff_sec: i64,
        next_retry_at: f64,
        last_unread_seq: i64,
    ) -> Result<()> {
        let now = now_epoch_f64();
        self.conn.execute(
            "INSERT INTO seat_status
                (seat_name, kind, state, reason, since, last_attempt_at, backoff_sec, next_retry_at, last_unread_seq)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(seat_name) DO UPDATE SET
                kind = excluded.kind,
                since = CASE WHEN seat_status.state = excluded.state THEN seat_status.since ELSE excluded.since END,
                state = excluded.state,
                reason = excluded.reason,
                last_attempt_at = excluded.last_attempt_at,
                backoff_sec = excluded.backoff_sec,
                next_retry_at = excluded.next_retry_at,
                last_unread_seq = MAX(seat_status.last_unread_seq, excluded.last_unread_seq)",
            params![
                seat_name,
                kind.as_str(),
                state,
                reason,
                now,
                now,
                backoff_sec,
                next_retry_at,
                last_unread_seq,
            ],
        )?;
        Ok(())
    }

    pub fn get_seat_statuses(&self) -> Result<Vec<SeatStatus>> {
        let mut stmt = self.conn.prepare(
            "SELECT seat_name, kind, state, reason, since, last_attempt_at, backoff_sec, next_retry_at, last_unread_seq
             FROM seat_status ORDER BY seat_name ASC",
        )?;
        let statuses = stmt
            .query_map([], seat_status_from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(statuses)
    }

    pub fn remove_seat_status(&mut self, seat_name: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM seat_status WHERE seat_name = ?1", params![seat_name])?;
        Ok(())
    }

    pub fn prune_stale_seat_statuses(
        &mut self,
        live_seats: &[String],
        max_age_secs: f64,
    ) -> Result<usize> {
        let cutoff = now_epoch_f64() - max_age_secs;
        let all = self.get_seat_statuses()?;
        let mut removed = 0usize;
        for entry in all {
            let is_live = live_seats.iter().any(|s| s == &entry.seat_name);
            let is_stale_age = entry.last_attempt_at > 0.0 && entry.last_attempt_at < cutoff;
            let is_orphan_no_creds = !is_live
                && entry.state == "unaddressable"
                && matches!(entry.reason.as_str(), "no-agy-session-creds" | "dead-seat");
            if !is_live && (is_stale_age || is_orphan_no_creds) {
                self.remove_seat_status(&entry.seat_name)?;
                removed += 1;
            }
        }
        Ok(removed)
    }
}
