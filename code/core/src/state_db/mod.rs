//! Unified BCNF SQLite WAL store (`pulsar.sqlite`) for Pulsar CLI state & configuration.

mod agy_sessions;
mod config;
mod cursors;
mod hooks;
mod outbox;
mod paths;
mod records;
mod schema;
mod seats;
#[cfg(test)]
mod tests;

pub use paths::{default_state_db_path, expand_tilde, xdg_state_home};
pub use records::{AgySessionCreds, ClientConfig, SeatRecord};

use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub struct StateDb {
    path: PathBuf,
    conn: Connection,
}

impl StateDb {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create parent dir for {}", path.display()))?;
        }
        let conn = Connection::open(&path)
            .with_context(|| format!("open state db {}", path.display()))?;
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA journal_mode = WAL;",
        )?;
        conn.execute_batch(schema::SCHEMA)?;
        // Additive migration for databases created before `primary_only` existed.
        let _ = conn.execute(
            "ALTER TABLE outbox ADD COLUMN primary_only INTEGER NOT NULL DEFAULT 0",
            [],
        );
        Ok(Self { path, conn })
    }

    pub fn open_default() -> Result<Self> {
        Self::open(default_state_db_path())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn ensure_team_tx(tx: &Connection, team: &str) -> Result<()> {
        if !team.is_empty() {
            tx.execute("INSERT OR IGNORE INTO teams (name) VALUES (?1)", params![team])?;
        }
        Ok(())
    }
}
