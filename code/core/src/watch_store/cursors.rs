//! Persistent notify cursors, wire-id dedup, and endpoint → server instance mapping.

use super::{now_epoch_f64, WatchStore};
use crate::types::ServerSeq;
use anyhow::Result;
use rusqlite::{params, OptionalExtension};
use std::collections::HashMap;

/// How long a seen wire id is remembered for duplicate suppression.
const SEEN_WIRE_ID_RETENTION_SECS: f64 = 7.0 * 86400.0;

impl WatchStore {
    pub fn load_cursors(
        &self,
        server_instance_id: &str,
        teams: &[String],
    ) -> Result<HashMap<String, ServerSeq>> {
        let mut cursors = HashMap::new();
        if server_instance_id.is_empty() || teams.is_empty() {
            return Ok(cursors);
        }
        let mut stmt = self.conn.prepare(
            "SELECT last_seq FROM notify_cursors WHERE server_instance_id = ?1 AND team = ?2",
        )?;
        for team in teams {
            if let Some(seq) = stmt
                .query_row(params![server_instance_id, team], |r| r.get::<_, i64>(0))
                .optional()?
            {
                cursors.insert(team.clone(), ServerSeq(seq));
            }
        }
        Ok(cursors)
    }

    pub fn save_cursor(
        &mut self,
        server_instance_id: &str,
        team: &str,
        seq: ServerSeq,
    ) -> Result<()> {
        if server_instance_id.is_empty() || team.is_empty() || seq.0 < 0 {
            return Ok(());
        }
        self.conn.execute(
            "INSERT INTO notify_cursors (server_instance_id, team, last_seq, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(server_instance_id, team) DO UPDATE SET
                last_seq = MAX(notify_cursors.last_seq, excluded.last_seq),
                updated_at = excluded.updated_at",
            params![server_instance_id, team, seq.0, now_epoch_f64()],
        )?;
        Ok(())
    }

    pub fn cursor_updated_at(
        &self,
        server_instance_id: &str,
        team: &str,
    ) -> Result<Option<f64>> {
        if server_instance_id.is_empty() || team.is_empty() {
            return Ok(None);
        }
        self.conn
            .query_row(
                "SELECT updated_at FROM notify_cursors WHERE server_instance_id = ?1 AND team = ?2",
                params![server_instance_id, team],
                |r| r.get::<_, f64>(0),
            )
            .optional()
            .map_err(Into::into)
    }

    /// Returns true if `wire_id` has not been seen before (and records it), false if duplicate.
    pub fn mark_wire_id_seen(&mut self, wire_id: &str) -> Result<bool> {
        if wire_id.is_empty() {
            return Ok(true);
        }
        let now = now_epoch_f64();
        let inserted = self.conn.execute(
            "INSERT OR IGNORE INTO seen_wire_ids (wire_id, seen_at) VALUES (?1, ?2)",
            params![wire_id, now],
        )?;
        if inserted > 0 {
            let cutoff = now - SEEN_WIRE_ID_RETENTION_SECS;
            let _ = self
                .conn
                .execute("DELETE FROM seen_wire_ids WHERE seen_at < ?1", params![cutoff]);
        }
        Ok(inserted > 0)
    }

    pub fn get_endpoint_instance(&self, endpoint: &str) -> Result<Option<String>> {
        self.conn
            .query_row(
                "SELECT server_instance_id FROM endpoint_instances WHERE endpoint = ?1",
                params![endpoint],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn set_endpoint_instance(&mut self, endpoint: &str, server_instance_id: &str) -> Result<()> {
        if endpoint.is_empty() || server_instance_id.is_empty() {
            return Ok(());
        }
        self.conn.execute(
            "INSERT INTO endpoint_instances (endpoint, server_instance_id, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(endpoint) DO UPDATE SET
                server_instance_id = excluded.server_instance_id,
                updated_at = excluded.updated_at",
            params![endpoint, server_instance_id, now_epoch_f64()],
        )?;
        Ok(())
    }
}
