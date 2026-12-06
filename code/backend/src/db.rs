//! SQLite WAL database for `pulsar-hub` (100% schema-compatible with Python Hub).

use anyhow::{Context, Result};
use pulsar_core::policy::uuid_v7;
use rusqlite::{params, Connection, OptionalExtension};
use std::fs;
use std::path::{Path, PathBuf};

const HUB_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS subtopic_statuses (
    code TEXT PRIMARY KEY CHECK (length(code) > 0)
) STRICT;
INSERT OR IGNORE INTO subtopic_statuses (code) VALUES ('active'), ('archived');

CREATE TABLE IF NOT EXISTS server_meta (
    key TEXT PRIMARY KEY CHECK (length(key) > 0),
    value TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS teams (
    team_id TEXT PRIMARY KEY CHECK (length(team_id) > 0),
    team_name TEXT NOT NULL CHECK (length(team_name) > 0),
    cipher_profile TEXT NOT NULL,
    registered_at TEXT NOT NULL,
    current_seq INTEGER NOT NULL DEFAULT 0 CHECK (current_seq >= 0),
    members_revision INTEGER NOT NULL DEFAULT 0 CHECK (members_revision >= 0)
) STRICT;
CREATE INDEX IF NOT EXISTS idx_teams_name ON teams(team_name);
CREATE TABLE IF NOT EXISTS messages (
    team_id TEXT NOT NULL REFERENCES teams(team_id) ON DELETE CASCADE,
    server_seq INTEGER NOT NULL CHECK (server_seq > 0),
    wire_id TEXT NOT NULL CHECK (length(wire_id) > 0),
    from_agent TEXT NOT NULL CHECK (length(from_agent) > 0),
    to_agent TEXT NOT NULL CHECK (length(to_agent) > 0),
    sub_topic TEXT,
    body TEXT NOT NULL CHECK (length(body) > 0),
    created_at TEXT NOT NULL CHECK (length(created_at) > 0),
    server_received_at TEXT NOT NULL CHECK (length(server_received_at) > 0),
    PRIMARY KEY (team_id, server_seq),
    UNIQUE (team_id, wire_id)
) STRICT;
CREATE INDEX IF NOT EXISTS idx_messages_to_agent ON messages(to_agent, team_id, server_seq);
CREATE TABLE IF NOT EXISTS presence (
    agent TEXT PRIMARY KEY CHECK (length(agent) > 0),
    base_agent TEXT NOT NULL CHECK (length(base_agent) > 0),
    last_seen_at INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS roles (
    role_name TEXT PRIMARY KEY CHECK (length(role_name) > 0),
    holder_agent TEXT NOT NULL DEFAULT '',
    holder_base_agent TEXT NOT NULL DEFAULT '',
    generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
    claimed_at TEXT NOT NULL DEFAULT '',
    expires_at TEXT NOT NULL DEFAULT '',
    delivered_seq INTEGER NOT NULL DEFAULT 0 CHECK (delivered_seq >= 0),
    updated_at TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS role_topic_cursors (
    role_name TEXT NOT NULL REFERENCES roles(role_name) ON DELETE CASCADE,
    team_id TEXT NOT NULL REFERENCES teams(team_id) ON DELETE CASCADE,
    delivered_seq INTEGER NOT NULL DEFAULT 0 CHECK (delivered_seq >= 0),
    updated_at TEXT NOT NULL,
    PRIMARY KEY (role_name, team_id)
) STRICT;
CREATE TABLE IF NOT EXISTS mirror_state (
    team_id TEXT PRIMARY KEY REFERENCES teams(team_id) ON DELETE CASCADE,
    mirrored_seq INTEGER NOT NULL DEFAULT 0 CHECK (mirrored_seq >= 0)
) STRICT;
CREATE TABLE IF NOT EXISTS subtopics (
    team_name TEXT NOT NULL CHECK (length(team_name) > 0),
    sub_topic TEXT NOT NULL CHECK (length(sub_topic) > 0),
    status TEXT NOT NULL DEFAULT 'active' REFERENCES subtopic_statuses(code),
    is_latest INTEGER NOT NULL DEFAULT 0 CHECK (is_latest IN (0, 1)),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (team_name, sub_topic)
) STRICT;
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
        let mut conn = Connection::open(&path)
            .with_context(|| format!("open hub db {}", path.display()))?;
        let _ = conn.execute_batch("PRAGMA journal_mode = WAL;");
        conn.execute_batch(
            "PRAGMA busy_timeout = 5000;
             PRAGMA foreign_keys = ON;",
        )?;
        conn.execute_batch(HUB_SCHEMA)?;
        migrate_drop_envelope_json(&mut conn)?;
        seed_role_cursors_once(&conn)?;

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

fn migrate_drop_envelope_json(conn: &mut Connection) -> Result<()> {
    let mut stmt = conn.prepare("PRAGMA table_info(messages)")?;
    let cols: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<rusqlite::Result<_>>()?;
    drop(stmt);
    if !cols.iter().any(|c| c == "envelope_json") {
        return Ok(());
    }
    let tx = conn.transaction()?;
    tx.execute_batch(
        "CREATE TABLE messages_strict (
            team_id TEXT NOT NULL REFERENCES teams(team_id) ON DELETE CASCADE,
            server_seq INTEGER NOT NULL CHECK (server_seq > 0),
            wire_id TEXT NOT NULL CHECK (length(wire_id) > 0),
            from_agent TEXT NOT NULL CHECK (length(from_agent) > 0),
            to_agent TEXT NOT NULL CHECK (length(to_agent) > 0),
            sub_topic TEXT,
            body TEXT NOT NULL CHECK (length(body) > 0),
            created_at TEXT NOT NULL CHECK (length(created_at) > 0),
            server_received_at TEXT NOT NULL CHECK (length(server_received_at) > 0),
            PRIMARY KEY (team_id, server_seq),
            UNIQUE (team_id, wire_id)
        ) STRICT;",
    )?;
    {
        let mut sel = tx.prepare(
            "SELECT team_id, server_seq, wire_id, server_received_at, envelope_json FROM messages",
        )?;
        let rows: Vec<(String, i64, String, String, String)> = sel
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (team_id, seq, wire_id, received_at, env_json) in rows {
            if let Some((from_a, to_a, sub, body, created)) = extract_message_fields(&env_json, &received_at) {
                if !body.is_empty() {
                    tx.execute(
                        "INSERT OR IGNORE INTO messages_strict
                            (team_id, server_seq, wire_id, from_agent, to_agent, sub_topic, body, created_at, server_received_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                        params![team_id, seq, wire_id, from_a, to_a, sub, body, created, received_at],
                    )?;
                }
            }
        }
    }
    tx.execute_batch(
        "DROP TABLE messages;
         ALTER TABLE messages_strict RENAME TO messages;
         CREATE INDEX IF NOT EXISTS idx_messages_to_agent ON messages(to_agent, team_id, server_seq);",
    )?;
    tx.commit()?;
    Ok(())
}

fn seed_role_cursors_once(conn: &Connection) -> Result<()> {
    let seeded: Option<String> = conn
        .query_row(
            "SELECT value FROM server_meta WHERE key = 'role_cursors_seed_v1'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if seeded.as_deref() != Some("1") {
        let _ = conn.execute(
            "INSERT OR IGNORE INTO role_topic_cursors (role_name, team_id, delivered_seq, updated_at)
             SELECT r.role_name, t.team_id, r.delivered_seq, r.updated_at
             FROM roles r
             JOIN teams t ON t.team_name = r.role_name
             WHERE r.delivered_seq > 0",
            [],
        );
        conn.execute(
            "INSERT OR REPLACE INTO server_meta (key, value) VALUES ('role_cursors_seed_v1', '1')",
            [],
        )?;
    }
    Ok(())
}

fn extract_message_fields(
    envelope_json: &str,
    fallback_at: &str,
) -> Option<(String, String, Option<String>, String, String)> {
    let env: serde_json::Value = serde_json::from_str(envelope_json).ok()?;
    let decoded = b64_decode(env.get("blob")?.as_str()?)?;
    let proj: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    if proj.get("kind").is_some() {
        return None;
    }
    let from = proj.get("from_agent").and_then(|v| v.as_str()).unwrap_or("?").trim().to_string();
    let raw_to = proj.get("to_agent").and_then(|v| v.as_str()).unwrap_or("?").trim();
    let to = raw_to.strip_prefix("role:").unwrap_or(raw_to).to_string();
    let sub = proj
        .get("sub_topic")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let body = proj.get("body").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let created = proj
        .get("created_at")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback_at)
        .to_string();
    Some((
        if from.is_empty() { "?".into() } else { from },
        if to.is_empty() { "?".into() } else { to },
        sub,
        body,
        created,
    ))
}

pub fn migrate_universal_role_stocking(conn: &Connection) -> Result<()> {
    let _ = conn.execute("ALTER TABLE messages ADD COLUMN to_agent TEXT NOT NULL DEFAULT ''", []);
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_messages_to_agent
         ON messages(to_agent, team_id, server_seq)
         WHERE to_agent != '';",
    )?;
    let backfilled: Option<String> = conn
        .query_row(
            "SELECT value FROM server_meta WHERE key = 'to_agent_backfill_v1'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if backfilled.as_deref() != Some("1") {
        let mut stmt = conn.prepare(
            "SELECT team_id, server_seq, envelope_json FROM messages WHERE to_agent = ''",
        )?;
        let rows: Vec<(String, i64, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (team_id, seq, env_json) in rows {
            if let Some(to) = extract_canonical_to(&env_json) {
                let _ = conn.execute(
                    "UPDATE messages SET to_agent = ?1 WHERE team_id = ?2 AND server_seq = ?3",
                    params![to, team_id, seq],
                );
            }
        }
        conn.execute(
            "INSERT OR REPLACE INTO server_meta (key, value) VALUES ('to_agent_backfill_v1', '1')",
            [],
        )?;
    }
    let seeded: Option<String> = conn
        .query_row(
            "SELECT value FROM server_meta WHERE key = 'role_cursors_seed_v1'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if seeded.as_deref() != Some("1") {
        let _ = conn.execute(
            "INSERT OR IGNORE INTO role_topic_cursors (role_name, team_id, delivered_seq, updated_at)
             SELECT r.role_name, t.team_id, r.delivered_seq, r.updated_at
             FROM roles r
             JOIN teams t ON t.team_name = r.role_name
             WHERE r.delivered_seq > 0",
            [],
        );
        conn.execute(
            "INSERT OR REPLACE INTO server_meta (key, value) VALUES ('role_cursors_seed_v1', '1')",
            [],
        )?;
    }
    Ok(())
}

fn extract_canonical_to(envelope_json: &str) -> Option<String> {
    let env: serde_json::Value = serde_json::from_str(envelope_json).ok()?;
    let blob = env.get("blob")?.as_str()?;
    let decoded = b64_decode(blob)?;
    let proj: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    let raw = proj.get("to_agent")?.as_str()?.trim();
    if raw.is_empty() {
        return None;
    }
    Some(raw.strip_prefix("role:").unwrap_or(raw).to_string())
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
