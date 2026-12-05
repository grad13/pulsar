//! SQLite WAL database for `pulsar-hub` (100% schema-compatible with Python Hub).

use anyhow::{Context, Result};
use pulsar_core::policy::uuid_v7;
use rusqlite::{params, Connection, OptionalExtension};
use std::fs;
use std::path::{Path, PathBuf};

const HUB_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS server_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS teams (
    team_id TEXT PRIMARY KEY,
    team_name TEXT NOT NULL,
    cipher_profile TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    current_seq INTEGER NOT NULL DEFAULT 0,
    members_revision INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_teams_name ON teams(team_name);
CREATE TABLE IF NOT EXISTS messages (
    team_id TEXT NOT NULL,
    server_seq INTEGER NOT NULL,
    wire_id TEXT NOT NULL,
    server_received_at TEXT NOT NULL,
    envelope_json TEXT NOT NULL,
    PRIMARY KEY (team_id, server_seq),
    UNIQUE (team_id, wire_id),
    FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS presence (
    agent TEXT PRIMARY KEY,
    base_agent TEXT NOT NULL,
    last_seen_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS roles (
    role_name TEXT PRIMARY KEY,
    holder_agent TEXT NOT NULL DEFAULT '',
    holder_base_agent TEXT NOT NULL DEFAULT '',
    generation INTEGER NOT NULL DEFAULT 0,
    claimed_at TEXT NOT NULL DEFAULT '',
    expires_at TEXT NOT NULL DEFAULT '',
    delivered_seq INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mirror_state (
    team_id TEXT PRIMARY KEY,
    mirrored_seq INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (team_id) REFERENCES teams(team_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS subtopics (
    team_name TEXT NOT NULL,
    sub_topic TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    is_latest INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (team_name, sub_topic)
);
"#;

pub struct HubDb {
    pub path: PathBuf,
    pub conn: Connection,
    pub server_instance_id: String,
}

impl HubDb {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create parent dir for {}", path.display()))?;
        }
        let conn = Connection::open(&path)
            .with_context(|| format!("open hub db {}", path.display()))?;
        let _ = conn.execute_batch("PRAGMA journal_mode = WAL;");
        conn.execute_batch(
            "PRAGMA busy_timeout = 5000;
             PRAGMA foreign_keys = ON;",
        )?;
        conn.execute_batch(HUB_SCHEMA)?;

        let existing: Option<String> = conn
            .query_row(
                "SELECT value FROM server_meta WHERE key = 'server_instance_id'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        let server_instance_id = match existing {
            Some(v) => v,
            None => {
                let id = uuid_v7();
                conn.execute(
                    "INSERT OR IGNORE INTO server_meta (key, value) VALUES ('server_instance_id', ?1)",
                    params![id],
                )?;
                conn.query_row(
                    "SELECT value FROM server_meta WHERE key = 'server_instance_id'",
                    [],
                    |r| r.get(0),
                )?
            }
        };

        Ok(Self {
            path,
            conn,
            server_instance_id,
        })
    }
}

/// Minimal standard Base64 encoder (RFC 4648) for `envelope_json.blob`.
pub fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Minimal standard Base64 decoder (RFC 4648) for `envelope_json.blob`.
pub fn b64_decode(input: &str) -> Option<Vec<u8>> {
    fn val(b: u8) -> Option<u32> {
        match b {
            b'A'..=b'Z' => Some((b - b'A') as u32),
            b'a'..=b'z' => Some((b - b'a' + 26) as u32),
            b'0'..=b'9' => Some((b - b'0' + 52) as u32),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    }
    let bytes: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if bytes.len() % 4 != 0 {
        return None;
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for chunk in bytes.chunks(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        let c = if chunk[2] == b'=' { 0 } else { val(chunk[2])? };
        let d = if chunk[3] == b'=' { 0 } else { val(chunk[3])? };
        let n = (a << 18) | (b << 12) | (c << 6) | d;
        out.push(((n >> 16) & 0xFF) as u8);
        if chunk[2] != b'=' {
            out.push(((n >> 8) & 0xFF) as u8);
        }
        if chunk[3] != b'=' {
            out.push((n & 0xFF) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_roundtrip() {
        for sample in ["", "a", "ab", "abc", "hello pulsar 日本語"] {
            let enc = b64_encode(sample.as_bytes());
            let dec = b64_decode(&enc).unwrap();
            assert_eq!(dec, sample.as_bytes());
        }
    }
}
