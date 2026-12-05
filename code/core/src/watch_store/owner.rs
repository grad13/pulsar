//! Single-watcher ownership via compare-and-swap on the `daemon_owner` row.

use super::{now_epoch_f64, WatchStore};
use anyhow::Result;
use rusqlite::{params, OptionalExtension};

#[derive(Debug, Clone, PartialEq)]
pub struct DaemonOwner {
    pub gen: i64,
    pub state: String,
    pub pid: i64,
    pub started_at: f64,
    pub boot_id: String,
    pub version: String,
    pub updated_at: f64,
    pub alive: bool,
}

impl DaemonOwner {
    /// True when the owning watcher process is alive and has published `ready`.
    pub(super) fn is_ready(&self) -> bool {
        self.alive && self.state == "ready"
    }
}

pub fn pid_is_alive(pid: i64) -> bool {
    if pid <= 0 {
        return false;
    }
    let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
    if rc == 0 {
        return true;
    }
    let err = std::io::Error::last_os_error();
    err.raw_os_error() == Some(libc::EPERM)
}

impl WatchStore {
    /// Claim ownership; returns the new generation, or `None` if another live PID holds it.
    pub fn acquire_owner(&mut self, version: &str, pid: i64, boot_id: &str) -> Result<Option<i64>> {
        let now = now_epoch_f64();
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let existing: Option<(i64, String, i64)> = tx
            .query_row(
                "SELECT gen, state, pid FROM daemon_owner WHERE id = 1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        if let Some((_, ref existing_state, existing_pid)) = existing {
            if existing_state != "none" && existing_pid != pid && pid_is_alive(existing_pid) {
                return Ok(None);
            }
        }
        let next_gen = existing.map(|(gen, _, _)| gen).unwrap_or(0) + 1;
        tx.execute(
            "INSERT INTO daemon_owner (id, gen, state, pid, started_at, boot_id, version, updated_at)
             VALUES (1, ?1, 'ready', ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
                gen = excluded.gen,
                state = 'ready',
                pid = excluded.pid,
                started_at = excluded.started_at,
                boot_id = excluded.boot_id,
                version = excluded.version,
                updated_at = excluded.updated_at",
            params![next_gen, pid, now, boot_id, version, now],
        )?;
        tx.commit()?;
        Ok(Some(next_gen))
    }

    pub fn release_owner(&mut self, gen: i64, pid: i64) -> Result<()> {
        let now = now_epoch_f64();
        self.conn.execute(
            "UPDATE daemon_owner SET state = 'none', pid = 0, updated_at = ?1 WHERE id = 1 AND gen = ?2 AND pid = ?3",
            params![now, gen, pid],
        )?;
        Ok(())
    }

    pub fn get_owner(&self) -> Result<Option<DaemonOwner>> {
        let owner = self
            .conn
            .query_row(
                "SELECT gen, state, pid, started_at, boot_id, version, updated_at FROM daemon_owner WHERE id = 1",
                [],
                |r| {
                    let state: String = r.get(1)?;
                    let pid: i64 = r.get(2)?;
                    let alive = state != "none" && pid_is_alive(pid);
                    Ok(DaemonOwner {
                        gen: r.get(0)?,
                        state,
                        pid,
                        started_at: r.get(3)?,
                        boot_id: r.get(4)?,
                        version: r.get(5)?,
                        updated_at: r.get(6)?,
                        alive,
                    })
                },
            )
            .optional()?;
        Ok(owner)
    }

    /// True when a live, ready watcher owns the store (gate for fast cache reads).
    pub(super) fn has_ready_owner(&self) -> Result<bool> {
        Ok(self.get_owner()?.is_some_and(|owner| owner.is_ready()))
    }
}
