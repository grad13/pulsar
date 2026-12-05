//! Antigravity language-server session credentials keyed by conversation id.

use super::{now_epoch, AgySessionCreds, StateDb};
use anyhow::Result;
use rusqlite::{params, OptionalExtension, Row};

fn creds_from_row(r: &Row<'_>) -> rusqlite::Result<AgySessionCreds> {
    Ok(AgySessionCreds {
        conv_id: r.get(0)?,
        ls_address: r.get(1)?,
        csrf_token: r.get(2)?,
        updated_at: r.get(3)?,
    })
}

impl StateDb {
    pub fn save_agy_session(&mut self, conv_id: &str, ls_address: &str, csrf_token: Option<&str>) -> Result<()> {
        if conv_id.is_empty() || ls_address.is_empty() {
            return Ok(());
        }
        self.conn.execute(
            "INSERT INTO agy_sessions (conv_id, ls_address, csrf_token, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(conv_id) DO UPDATE SET
                ls_address = excluded.ls_address,
                csrf_token = excluded.csrf_token,
                updated_at = excluded.updated_at",
            params![conv_id, ls_address, csrf_token, now_epoch()],
        )?;
        Ok(())
    }

    pub fn load_agy_session(&self, conv_id: &str) -> Result<Option<AgySessionCreds>> {
        self.conn
            .query_row(
                "SELECT conv_id, ls_address, csrf_token, updated_at FROM agy_sessions WHERE conv_id = ?1",
                params![conv_id],
                creds_from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn find_agy_session_by_prefix(&self, prefix: &str) -> Result<Option<AgySessionCreds>> {
        if prefix.is_empty() {
            return Ok(None);
        }
        let like_pattern = format!("{prefix}%");
        self.conn
            .query_row(
                "SELECT conv_id, ls_address, csrf_token, updated_at FROM agy_sessions
                 WHERE conv_id LIKE ?1 ORDER BY updated_at DESC LIMIT 1",
                params![like_pattern],
                creds_from_row,
            )
            .optional()
            .map_err(Into::into)
    }
}
