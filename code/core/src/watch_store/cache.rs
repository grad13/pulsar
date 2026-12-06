//! Inbox and roles caches written by the watcher and read lock-free by lifecycle hooks.

use super::{now_epoch_f64, WatchStore};
use crate::types::{RoleRecord, ServerSeq, WireMessage};
use anyhow::Result;
use rusqlite::{params, OptionalExtension};
use std::collections::{HashMap, HashSet};

const INBOX_CACHE_PER_TOPIC_LIMIT: i64 = 100;
pub const ROLES_CACHE_TTL_SECS: f64 = 60.0;

/// Messages grouped by team, as returned by [`WatchStore::fast_cache_poll`].
type MessagesByTeam = HashMap<String, Vec<WireMessage>>;

impl WatchStore {
    pub fn cache_message(&mut self, server_instance_id: &str, team: &str, msg: &WireMessage) -> Result<()> {
        if server_instance_id.is_empty() || team.is_empty() {
            return Ok(());
        }
        let now = now_epoch_f64();
        self.conn.execute(
            "INSERT OR REPLACE INTO inbox_cache
                (server_instance_id, team, seq, sender, recipient, at, body, cached_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                server_instance_id,
                team,
                msg.seq,
                msg.from,
                msg.to,
                msg.at,
                msg.body,
                now,
            ],
        )?;
        self.conn.execute(
            "DELETE FROM inbox_cache
             WHERE server_instance_id = ?1 AND team = ?2
               AND rowid NOT IN (
                   SELECT rowid FROM inbox_cache
                   WHERE server_instance_id = ?1 AND team = ?2
                   ORDER BY seq DESC LIMIT ?3
               )",
            params![server_instance_id, team, INBOX_CACHE_PER_TOPIC_LIMIT],
        )?;
        Ok(())
    }

    pub fn cache_roles(&mut self, roles: &[RoleRecord]) -> Result<()> {
        let now = now_epoch_f64();
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM roles_cache", [])?;
        for role in roles {
            tx.execute(
                "INSERT OR REPLACE INTO roles_cache (role, holder, generation, delivered_seq, active, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    role.role,
                    role.holder,
                    role.generation,
                    role.delivered_seq,
                    i64::from(role.active),
                    now,
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Immediately updates a single role entry in `roles_cache` (eliminates 30s blind window).
    pub fn upsert_role_holder(
        &mut self,
        role: &str,
        holder: &str,
        generation: i64,
        active: bool,
    ) -> Result<()> {
        let now = now_epoch_f64();
        self.conn.execute(
            "INSERT INTO roles_cache (role, holder, generation, delivered_seq, active, updated_at)
             VALUES (?1, ?2, ?3, 0, ?4, ?5)
             ON CONFLICT(role) DO UPDATE SET
                holder = excluded.holder,
                generation = excluded.generation,
                active = excluded.active,
                updated_at = excluded.updated_at",
            params![role, holder, generation, i64::from(active), now],
        )?;
        Ok(())
    }

    /// Return all active role holders `{role: holder_agent}` from `roles_cache`.
    pub fn load_active_role_holders(&self) -> Result<HashMap<String, String>> {
        let mut holders = HashMap::new();
        let mut stmt = self
            .conn
            .prepare("SELECT role, holder FROM roles_cache WHERE active = 1 AND holder != ''")?;
        for row in stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
            let (role, holder) = row?;
            holders.insert(role, holder);
        }
        Ok(holders)
    }

    /// Return held roles `{role: (generation, delivered_seq)}` from `roles_cache` if fresh.
    pub fn fast_cached_held_roles(&self, agent: &str) -> Result<HashMap<String, (i64, i64)>> {
        let mut held = HashMap::new();
        if !self.has_ready_owner()? {
            return Ok(held);
        }
        let now = now_epoch_f64();
        let mut stmt = self.conn.prepare(
            "SELECT role, holder, generation, delivered_seq, active, updated_at FROM roles_cache",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)? != 0,
                r.get::<_, f64>(5)?,
            ))
        })?;
        for row in rows {
            let (role, holder, generation, delivered_seq, active, updated_at) = row?;
            let is_fresh = (now - updated_at) <= ROLES_CACHE_TTL_SECS;
            if active && holder == agent && is_fresh {
                held.insert(role, (generation, delivered_seq));
            }
        }
        Ok(held)
    }

    /// Lock-free fast poll from `inbox_cache` for lifecycle hooks (<5ms).
    pub fn fast_cache_poll(
        &self,
        teams: &[String],
        recipients: &HashSet<String>,
        exclude_from: &str,
        after_map: &HashMap<String, ServerSeq>,
    ) -> Result<Option<(String, MessagesByTeam)>> {
        if !self.has_ready_owner()? {
            return Ok(None);
        }
        let Some(instance) = self.latest_cursor_instance()? else {
            return Ok(None);
        };
        let mut collected = HashMap::new();
        let mut stmt = self.conn.prepare(
            "SELECT seq, sender, recipient, at, body FROM inbox_cache
             WHERE server_instance_id = ?1 AND team = ?2 AND seq > ?3 ORDER BY seq ASC",
        )?;
        for team in teams {
            let floor = after_map.get(team).copied().unwrap_or(ServerSeq(0));
            let mut matching = Vec::new();
            let rows = stmt.query_map(params![instance, team, floor.0], |r| {
                Ok(WireMessage {
                    seq: r.get(0)?,
                    wire_id: String::new(),
                    team: team.clone(),
                    from: r.get(1)?,
                    to: r.get(2)?,
                    at: r.get(3)?,
                    body: r.get(4)?,
                    sub_topic: None,
                })
            })?;
            for row in rows {
                let msg = row?;
                if recipients.contains(&msg.to) && msg.from != exclude_from {
                    matching.push(msg);
                }
            }
            collected.insert(team.clone(), matching);
        }
        Ok(Some((instance, collected)))
    }

    /// Server instance id of the most recently updated notify cursor, if any.
    pub fn latest_cursor_instance(&self) -> Result<Option<String>> {
        let instance: Option<String> = self
            .conn
            .query_row(
                "SELECT server_instance_id FROM notify_cursors ORDER BY updated_at DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        Ok(instance.filter(|id| !id.is_empty()))
    }
}
