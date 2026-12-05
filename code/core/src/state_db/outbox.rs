//! Durable outbound message queue with failure tracking and retry.

use super::{now_epoch, StateDb};
use crate::types::SendPayload;
use anyhow::Result;
use rusqlite::{params, Row};

/// Decode one pending outbox row into `(payload, primary_only)`.
fn pending_entry_from_row(r: &Row<'_>) -> rusqlite::Result<(SendPayload, bool)> {
    let payload = SendPayload {
        wire_id: r.get(0)?,
        team: r.get(1)?,
        from: r.get(2)?,
        base_agent: r.get(3)?,
        to: r.get(4)?,
        body: r.get(5)?,
        sub_topic: r.get(6)?,
        force: r.get::<_, i64>(7)? != 0,
        at: r.get(8)?,
        create_if_missing: true,
    };
    let primary_only = r.get::<_, i64>(9)? != 0;
    Ok((payload, primary_only))
}

impl StateDb {
    pub fn enqueue_outbox(&mut self, payload: &SendPayload) -> Result<()> {
        self.enqueue_outbox_with_mode(payload, false)
    }

    pub fn enqueue_outbox_with_mode(
        &mut self,
        payload: &SendPayload,
        primary_only: bool,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        Self::ensure_team_tx(&tx, &payload.team)?;
        tx.execute(
            "INSERT OR IGNORE INTO outbox
                (wire_id, team, sender, base_agent, recipient, body, sub_topic, force_send, sent_at, created_at, primary_only)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                payload.wire_id,
                payload.team,
                payload.from,
                payload.base_agent,
                payload.to,
                payload.body,
                payload.sub_topic.as_deref(),
                i64::from(payload.force),
                payload.at,
                now_epoch(),
                i64::from(primary_only),
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn list_pending_outbox(&self) -> Result<Vec<SendPayload>> {
        Ok(self
            .list_pending_outbox_entries()?
            .into_iter()
            .map(|(payload, _)| payload)
            .collect())
    }

    pub fn list_pending_outbox_entries(&self) -> Result<Vec<(SendPayload, bool)>> {
        let mut stmt = self.conn.prepare(
            "SELECT o.wire_id, o.team, o.sender, o.base_agent, o.recipient, o.body, o.sub_topic, o.force_send, o.sent_at, o.primary_only
             FROM outbox o
             LEFT JOIN outbox_failures f ON f.wire_id = o.wire_id
             WHERE f.wire_id IS NULL
             ORDER BY o.created_at ASC, o.rowid ASC",
        )?;
        let entries = stmt
            .query_map([], pending_entry_from_row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(entries)
    }

    pub fn remove_outbox(&mut self, wire_id: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM outbox WHERE wire_id = ?1", params![wire_id])?;
        Ok(())
    }

    pub fn mark_outbox_primary_only(&mut self, wire_id: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE outbox SET primary_only = 1 WHERE wire_id = ?1",
            params![wire_id],
        )?;
        Ok(())
    }

    pub fn fail_outbox(&mut self, wire_id: &str, error_message: &str) -> Result<()> {
        let stored_message = if error_message.is_empty() {
            "unknown error"
        } else {
            error_message
        };
        self.conn.execute(
            "INSERT INTO outbox_failures (wire_id, error_message, failed_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(wire_id) DO UPDATE SET error_message = excluded.error_message, failed_at = excluded.failed_at",
            params![wire_id, stored_message, now_epoch()],
        )?;
        Ok(())
    }

    /// Return `(pending, failed)` outbox counts.
    pub fn outbox_counts(&self) -> Result<(i64, i64)> {
        let total: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM outbox", [], |r| r.get(0))?;
        let failed: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM outbox_failures", [], |r| r.get(0))?;
        Ok(((total - failed).max(0), failed))
    }

    pub fn retry_failed_outbox(&mut self, team: Option<&str>, sub_topic: Option<&str>) -> Result<usize> {
        let mut sql = "DELETE FROM outbox_failures WHERE wire_id IN (SELECT wire_id FROM outbox WHERE 1=1".to_string();
        let mut bind_values: Vec<String> = Vec::new();
        if let Some(team) = team.filter(|s| !s.is_empty()) {
            bind_values.push(team.to_string());
            sql.push_str(&format!(" AND team = ?{}", bind_values.len()));
        }
        if let Some(sub_topic) = sub_topic.filter(|s| !s.is_empty()) {
            bind_values.push(sub_topic.to_string());
            sql.push_str(&format!(" AND sub_topic = ?{}", bind_values.len()));
        }
        sql.push(')');
        let retried = self
            .conn
            .execute(&sql, rusqlite::params_from_iter(bind_values.iter()))?;
        Ok(retried)
    }

    pub fn clear_failed_outbox(&mut self) -> Result<usize> {
        let cleared = self.conn.execute(
            "DELETE FROM outbox WHERE wire_id IN (SELECT wire_id FROM outbox_failures)",
            [],
        )?;
        Ok(cleared)
    }
}
