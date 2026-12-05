//! Schema DDL for `watch.sqlite`.

pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS daemon_owner (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    gen INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'none',
    pid INTEGER NOT NULL DEFAULT 0,
    started_at REAL NOT NULL DEFAULT 0,
    boot_id TEXT NOT NULL DEFAULT '',
    version TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS notify_cursors (
    server_instance_id TEXT NOT NULL,
    team TEXT NOT NULL,
    last_seq INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (server_instance_id, team)
);
CREATE TABLE IF NOT EXISTS seat_status (
    seat_name TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    state TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    since REAL NOT NULL,
    last_attempt_at REAL NOT NULL DEFAULT 0,
    backoff_sec INTEGER NOT NULL DEFAULT 0,
    next_retry_at REAL NOT NULL DEFAULT 0,
    last_unread_seq INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS inbox_cache (
    server_instance_id TEXT NOT NULL,
    team TEXT NOT NULL,
    seq INTEGER NOT NULL,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    at TEXT NOT NULL,
    body TEXT NOT NULL,
    cached_at REAL NOT NULL,
    PRIMARY KEY (server_instance_id, team, seq)
);
CREATE TABLE IF NOT EXISTS roles_cache (
    role TEXT PRIMARY KEY,
    holder TEXT NOT NULL DEFAULT '',
    generation INTEGER NOT NULL DEFAULT 0,
    delivered_seq INTEGER NOT NULL DEFAULT 0,
    active INTEGER NOT NULL DEFAULT 0,
    updated_at REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS seen_wire_ids (
    wire_id TEXT PRIMARY KEY,
    seen_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS endpoint_instances (
    endpoint TEXT PRIMARY KEY,
    server_instance_id TEXT NOT NULL,
    updated_at REAL NOT NULL
);
"#;
