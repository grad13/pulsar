//! SQLite-backed watcher ownership CAS, persistent notify cursors, seat status, and fast hook cache (`watch.sqlite`).

mod cache;
mod cursors;
mod owner;
mod schema;
mod seat_status;
#[cfg(test)]
mod tests;

pub use cache::ROLES_CACHE_TTL_SECS;
pub use owner::{pid_is_alive, DaemonOwner};
pub use seat_status::SeatStatus;

use crate::state_db::{default_state_db_path, expand_tilde};
use anyhow::{Context, Result};
use rusqlite::Connection;
use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

fn now_epoch_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub fn default_watch_db_path() -> PathBuf {
    if let Ok(raw) = env::var("PULSAR_WATCH_DB") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return expand_tilde(trimmed);
        }
    }
    default_state_db_path().with_file_name("watch.sqlite")
}

pub struct WatchStore {
    path: PathBuf,
    conn: Connection,
}

impl WatchStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create parent dir for {}", path.display()))?;
        }
        let conn = Connection::open(&path)
            .with_context(|| format!("open watch db {}", path.display()))?;
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA busy_timeout = 5000;",
        )?;
        conn.execute_batch(schema::SCHEMA)?;
        Ok(Self { path, conn })
    }

    pub fn open_default() -> Result<Self> {
        Self::open(default_watch_db_path())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn checkpoint_wal(&self) {
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
    }
}
