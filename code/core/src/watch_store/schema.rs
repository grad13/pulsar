//! Schema DDL for `watch.sqlite`.

pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS seat_kinds (
    code TEXT PRIMARY KEY CHECK (length(code) > 0)
) STRICT;
INSERT OR IGNORE INTO seat_kinds (code) VALUES ('agy'), ('claude'), ('codex');

CREATE TABLE IF NOT EXISTS seat_states (
    code TEXT PRIMARY KEY CHECK (length(code) > 0)
) STRICT;
INSERT OR IGNORE INTO seat_states (code) VALUES ('addressable'), ('unaddressable'), ('degraded');

CREATE TABLE IF NOT EXISTS daemon_states (
    code TEXT PRIMARY KEY CHECK (length(code) > 0)
) STRICT;
INSERT OR IGNORE INTO daemon_states (code) VALUES ('none'), ('starting'), ('ready'), ('stopping');

CREATE TABLE IF NOT EXISTS daemon_owner (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    gen INTEGER NOT NULL DEFAULT 0 CHECK (gen >= 0),
    state TEXT NOT NULL DEFAULT 'none' REFERENCES daemon_states(code),
    pid INTEGER NOT NULL DEFAULT 0 CHECK (pid >= 0),
    started_at REAL NOT NULL DEFAULT 0,
    boot_id TEXT NOT NULL DEFAULT '',
    version TEXT NOT NULL DEFAULT '',
    updated_at REAL NOT NULL DEFAULT 0
) STRICT;
CREATE TABLE IF NOT EXISTS notify_cursors (
    server_instance_id TEXT NOT NULL CHECK (length(server_instance_id) > 0),
    team TEXT NOT NULL CHECK (length(team) > 0),
    last_seq INTEGER NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    updated_at REAL NOT NULL DEFAULT 0,
    PRIMARY KEY (server_instance_id, team)
) STRICT;
CREATE TABLE IF NOT EXISTS seat_status (
    seat_name TEXT PRIMARY KEY CHECK (length(seat_name) > 0),
    kind TEXT NOT NULL REFERENCES seat_kinds(code),
    state TEXT NOT NULL REFERENCES seat_states(code),
    reason TEXT NOT NULL DEFAULT '',
    since REAL NOT NULL,
    last_attempt_at REAL NOT NULL DEFAULT 0,
    backoff_sec INTEGER NOT NULL DEFAULT 0 CHECK (backoff_sec >= 0),
    next_retry_at REAL NOT NULL DEFAULT 0,
    last_unread_seq INTEGER NOT NULL DEFAULT 0 CHECK (last_unread_seq >= 0)
) STRICT;
CREATE TABLE IF NOT EXISTS inbox_cache (
    server_instance_id TEXT NOT NULL CHECK (length(server_instance_id) > 0),
    team TEXT NOT NULL CHECK (length(team) > 0),
    seq INTEGER NOT NULL CHECK (seq > 0),
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    at TEXT NOT NULL,
    body TEXT NOT NULL,
    cached_at REAL NOT NULL,
    PRIMARY KEY (server_instance_id, team, seq)
) STRICT;
CREATE TABLE IF NOT EXISTS roles_cache (
    role TEXT PRIMARY KEY CHECK (length(role) > 0),
    holder TEXT NOT NULL DEFAULT '',
    generation INTEGER NOT NULL DEFAULT 0 CHECK (generation >= 0),
    delivered_seq INTEGER NOT NULL DEFAULT 0 CHECK (delivered_seq >= 0),
    active INTEGER NOT NULL DEFAULT 0 CHECK (active IN (0, 1)),
    updated_at REAL NOT NULL DEFAULT 0
) STRICT;
CREATE TABLE IF NOT EXISTS seen_wire_ids (
    wire_id TEXT PRIMARY KEY CHECK (length(wire_id) > 0),
    seen_at REAL NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS endpoint_instances (
    endpoint TEXT PRIMARY KEY CHECK (length(endpoint) > 0),
    server_instance_id TEXT NOT NULL CHECK (length(server_instance_id) > 0),
    updated_at REAL NOT NULL
) STRICT;
"#;
