//! Relay instance tracking and monotonic per-instance hub cursors.

use super::{now_epoch, StateDb};
use crate::types::{CursorBucket, ServerSeq};
use anyhow::Result;
use rusqlite::{params, OptionalExtension};

impl StateDb {
    pub fn current_instance_id(&self) -> Result<Option<String>> {
        self.conn
            .query_row(
                "SELECT instance_id FROM relay_instances WHERE is_current = 1 LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    /// Mark `instance_id` as current; returns true when it replaced a different instance.
    pub fn set_current_instance(&mut self, instance_id: &str) -> Result<bool> {
        if instance_id.is_empty() {
            return Ok(false);
        }
        let previous_instance = self.current_instance_id()?;
        let changed = previous_instance
            .as_deref()
            .is_some_and(|previous| previous != instance_id);
        let now = now_epoch();
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE relay_instances SET is_current = 0 WHERE is_current = 1 AND instance_id != ?1",
            params![instance_id],
        )?;
        tx.execute(
            "INSERT INTO relay_instances (instance_id, is_current, last_seen_at) VALUES (?1, 1, ?2)
             ON CONFLICT(instance_id) DO UPDATE SET is_current = 1, last_seen_at = excluded.last_seen_at",
            params![instance_id, now],
        )?;
        tx.commit()?;
        Ok(changed)
    }

    pub fn get_hub_cursor(
        &self,
        instance_id: &str,
        bucket: CursorBucket,
        team: &str,
        agent: &str,
    ) -> Result<ServerSeq> {
        let seq = self
            .conn
            .query_row(
                "SELECT last_seq FROM hub_cursors WHERE instance_id = ?1 AND bucket = ?2 AND team = ?3 AND agent = ?4",
                params![instance_id, bucket.as_str(), team, agent],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0);
        Ok(ServerSeq(seq))
    }

    pub fn set_hub_cursor(
        &mut self,
        instance_id: &str,
        bucket: CursorBucket,
        team: &str,
        agent: &str,
        seq: ServerSeq,
    ) -> Result<()> {
        if instance_id.is_empty() || team.is_empty() || agent.is_empty() || seq.0 < 0 {
            return Ok(());
        }
        let now = now_epoch();
        let tx = self.conn.transaction()?;
        Self::ensure_team_tx(&tx, team)?;
        tx.execute(
            "INSERT INTO relay_instances (instance_id, is_current, last_seen_at) VALUES (?1, 0, ?2)
             ON CONFLICT(instance_id) DO UPDATE SET last_seen_at = excluded.last_seen_at",
            params![instance_id, now],
        )?;
        tx.execute(
            "INSERT INTO hub_cursors (instance_id, bucket, team, agent, last_seq)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(instance_id, bucket, team, agent) DO UPDATE
             SET last_seq = MAX(hub_cursors.last_seq, excluded.last_seq)",
            params![instance_id, bucket.as_str(), team, agent, seq.0],
        )?;
        tx.commit()?;
        Ok(())
    }
}
