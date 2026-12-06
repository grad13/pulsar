//! BCNF schema DDL for `pulsar.sqlite`.

pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS seat_kinds (
    code TEXT PRIMARY KEY CHECK (length(code) > 0)
) STRICT;
INSERT OR IGNORE INTO seat_kinds (code) VALUES ('agy'), ('claude'), ('codex');

CREATE TABLE IF NOT EXISTS cursor_buckets (
    code TEXT PRIMARY KEY CHECK (length(code) > 0)
) STRICT;
INSERT OR IGNORE INTO cursor_buckets (code) VALUES ('cursors'), ('take_cursors');

CREATE TABLE IF NOT EXISTS client_config (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    agent       TEXT    NOT NULL CHECK (length(agent) > 0),
    proxy       TEXT    CHECK (proxy IS NULL OR length(proxy) > 0),
    local_first INTEGER NOT NULL DEFAULT 0 CHECK (local_first IN (0, 1))
) STRICT;
CREATE TABLE IF NOT EXISTS endpoints (
    priority INTEGER PRIMARY KEY CHECK (priority >= 0),
    url      TEXT    NOT NULL UNIQUE CHECK (length(url) > 0)
) STRICT;
CREATE TABLE IF NOT EXISTS teams (
    name TEXT PRIMARY KEY CHECK (length(name) > 0)
) STRICT;
CREATE TABLE IF NOT EXISTS subscriptions (
    team     TEXT    PRIMARY KEY REFERENCES teams(name) ON DELETE CASCADE,
    added_at INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS relay_instances (
    instance_id  TEXT    PRIMARY KEY CHECK (length(instance_id) > 0),
    is_current   INTEGER NOT NULL DEFAULT 0 CHECK (is_current IN (0, 1)),
    last_seen_at INTEGER NOT NULL
) STRICT;
CREATE UNIQUE INDEX IF NOT EXISTS idx_relay_instances_current
    ON relay_instances(is_current) WHERE is_current = 1;
CREATE TABLE IF NOT EXISTS hub_cursors (
    instance_id TEXT    NOT NULL REFERENCES relay_instances(instance_id) ON DELETE CASCADE,
    bucket      TEXT    NOT NULL REFERENCES cursor_buckets(code),
    team        TEXT    NOT NULL REFERENCES teams(name) ON DELETE CASCADE,
    agent       TEXT    NOT NULL CHECK (length(agent) > 0),
    last_seq    INTEGER NOT NULL CHECK (last_seq >= 0),
    PRIMARY KEY (instance_id, bucket, team, agent)
) STRICT;
CREATE TABLE IF NOT EXISTS seats (
    name       TEXT    PRIMARY KEY CHECK (length(name) > 0),
    kind       TEXT    NOT NULL REFERENCES seat_kinds(code),
    target     TEXT    NOT NULL CHECK (length(target) > 0),
    updated_at INTEGER NOT NULL,
    cwd        TEXT    CHECK (cwd IS NULL OR length(cwd) > 0),
    is_auto    INTEGER NOT NULL DEFAULT 0 CHECK (is_auto IN (0, 1)),
    UNIQUE (kind, target),
    UNIQUE (name, kind)
) STRICT;
CREATE TABLE IF NOT EXISTS seat_teams (
    seat_name TEXT NOT NULL REFERENCES seats(name) ON DELETE CASCADE,
    team      TEXT NOT NULL REFERENCES teams(name) ON DELETE CASCADE,
    PRIMARY KEY (seat_name, team)
) STRICT;
CREATE TABLE IF NOT EXISTS claude_seats (
    seat_name         TEXT    PRIMARY KEY,
    kind              TEXT    NOT NULL DEFAULT 'claude' CHECK (kind = 'claude'),
    session_id        TEXT    CHECK (session_id IS NULL OR length(session_id) > 0),
    claude_config_dir TEXT    CHECK (claude_config_dir IS NULL OR length(claude_config_dir) > 0),
    messaging_token   TEXT    CHECK (messaging_token IS NULL OR length(messaging_token) > 0),
    pid               INTEGER CHECK (pid IS NULL OR pid > 0),
    FOREIGN KEY (seat_name, kind) REFERENCES seats(name, kind) ON DELETE CASCADE
) STRICT;
CREATE TABLE IF NOT EXISTS codex_seats (
    seat_name  TEXT PRIMARY KEY,
    kind       TEXT NOT NULL DEFAULT 'codex' CHECK (kind = 'codex'),
    codex_home TEXT CHECK (codex_home IS NULL OR length(codex_home) > 0),
    FOREIGN KEY (seat_name, kind) REFERENCES seats(name, kind) ON DELETE CASCADE
) STRICT;
CREATE TABLE IF NOT EXISTS agy_sessions (
    conv_id    TEXT    PRIMARY KEY CHECK (length(conv_id) > 0),
    ls_address TEXT    NOT NULL CHECK (length(ls_address) > 0),
    csrf_token TEXT    CHECK (csrf_token IS NULL OR length(csrf_token) > 0),
    updated_at INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS agy_ls_endpoints (
    ls_address TEXT    PRIMARY KEY CHECK (length(ls_address) > 0),
    csrf_token TEXT    CHECK (csrf_token IS NULL OR length(csrf_token) > 0),
    updated_at INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS hook_cooldowns (
    runtime     TEXT    NOT NULL,
    event       TEXT    NOT NULL,
    session_key TEXT    NOT NULL CHECK (length(session_key) > 0),
    fired_at    INTEGER NOT NULL,
    PRIMARY KEY (runtime, event, session_key),
    CHECK (
        (runtime = 'agy'    AND event IN ('pre', 'post')) OR
        (runtime = 'claude' AND event IN ('PostToolUse', 'Stop', 'UserPromptSubmit'))
    )
) STRICT;
CREATE TABLE IF NOT EXISTS hook_streaks (
    conv_id      TEXT    PRIMARY KEY CHECK (length(conv_id) > 0),
    streak_count INTEGER NOT NULL CHECK (streak_count >= 0),
    updated_at   INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS outbox (
    wire_id    TEXT    PRIMARY KEY CHECK (length(wire_id) > 0),
    team       TEXT    NOT NULL REFERENCES teams(name) ON DELETE CASCADE,
    sender     TEXT    NOT NULL CHECK (length(sender) > 0),
    base_agent TEXT    NOT NULL CHECK (length(base_agent) > 0),
    recipient  TEXT    NOT NULL CHECK (length(recipient) > 0),
    body       TEXT    NOT NULL CHECK (length(body) > 0),
    sub_topic  TEXT    CHECK (sub_topic IS NULL OR length(sub_topic) > 0),
    force_send INTEGER NOT NULL DEFAULT 0 CHECK (force_send IN (0, 1)),
    sent_at    TEXT    NOT NULL CHECK (length(sent_at) > 0),
    created_at INTEGER NOT NULL
) STRICT;
CREATE INDEX IF NOT EXISTS idx_outbox_created ON outbox(created_at);
CREATE TABLE IF NOT EXISTS outbox_failures (
    wire_id       TEXT    PRIMARY KEY REFERENCES outbox(wire_id) ON DELETE CASCADE,
    error_message TEXT    NOT NULL CHECK (length(error_message) > 0),
    failed_at     INTEGER NOT NULL
) STRICT;
"#;
