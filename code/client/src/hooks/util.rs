//! Shared hook helpers: clock, stdin JSON payload, Claude config dir resolution, atomic JSON writes.

use anyhow::Result;
use pulsar_core::state_db::expand_tilde;
use serde_json::{json, Value};
use std::env;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub(super) fn read_stdin_json() -> Value {
    let mut buf = String::new();
    if std::io::stdin().read_to_string(&mut buf).is_ok() && !buf.trim().is_empty() {
        serde_json::from_str(&buf).unwrap_or_else(|_| json!({}))
    } else {
        json!({})
    }
}

pub(super) fn resolve_claude_config_dir() -> PathBuf {
    if let Ok(configured) = env::var("CLAUDE_CONFIG_DIR") {
        let trimmed = configured.trim();
        if !trimmed.is_empty() {
            return expand_tilde(trimmed);
        }
    }
    let xdg = expand_tilde("~/.config/claude");
    if xdg.is_dir() {
        return xdg;
    }
    expand_tilde("~/.claude")
}

pub(super) fn atomic_write_json(path: &Path, value: &Value) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp_path = path.with_extension("json.tmp");
    std::fs::write(&tmp_path, serde_json::to_string_pretty(value)? + "\n")?;
    let _ = std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600));
    std::fs::rename(&tmp_path, path)?;
    Ok(())
}
