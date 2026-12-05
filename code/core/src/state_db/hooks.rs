//! Lifecycle hook throttling state (per-session cooldowns and streak counters).

use super::{now_epoch, StateDb};
use anyhow::Result;
use rusqlite::{params, OptionalExtension};

impl StateDb {
    pub fn get_hook_cooldown(&self, runtime: &str, event: &str, session_key: &str) -> Result<Option<i64>> {
        self.conn
            .query_row(
                "SELECT fired_at FROM hook_cooldowns WHERE runtime = ?1 AND event = ?2 AND session_key = ?3",
                params![runtime, event, session_key],
                |r| r.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn set_hook_cooldown(&mut self, runtime: &str, event: &str, session_key: &str, fired_at: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO hook_cooldowns (runtime, event, session_key, fired_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(runtime, event, session_key) DO UPDATE SET fired_at = excluded.fired_at",
            params![runtime, event, session_key, fired_at],
        )?;
        Ok(())
    }

    pub fn get_hook_streak(&self, conv_id: &str) -> Result<i64> {
        Ok(self
            .conn
            .query_row(
                "SELECT streak_count FROM hook_streaks WHERE conv_id = ?1",
                params![conv_id],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0))
    }

    pub fn set_hook_streak(&mut self, conv_id: &str, count: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO hook_streaks (conv_id, streak_count, updated_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(conv_id) DO UPDATE SET streak_count = excluded.streak_count, updated_at = excluded.updated_at",
            params![conv_id, count.max(0), now_epoch()],
        )?;
        Ok(())
    }
}
