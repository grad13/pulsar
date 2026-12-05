//! Filesystem path resolution for the state database (env overrides, XDG defaults).

use std::env;
use std::path::PathBuf;

/// Legacy state file stems that all collapse into the unified `pulsar.sqlite`.
const LEGACY_UNIFIED_STEMS: [&str; 4] = ["state", "config", "seats", "outbox"];
const LEGACY_PATH_ENV_VARS: [&str; 4] = ["PULSAR_STATE", "PULSAR_SEATS", "PULSAR_CONFIG", "PULSAR_OUTBOX"];

/// Return the trimmed value of `var` when it is set and non-empty.
fn non_empty_env(var: &str) -> Option<String> {
    let value = env::var(var).ok()?;
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

pub fn expand_tilde(raw: &str) -> PathBuf {
    if let Some(rest) = raw.strip_prefix("~/") {
        if let Ok(home) = env::var("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    PathBuf::from(raw)
}

pub fn xdg_state_home() -> PathBuf {
    if let Some(state_home) = non_empty_env("XDG_STATE_HOME") {
        return expand_tilde(&state_home);
    }
    let home = env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join(".local").join("state")
}

fn sqlite_for_env_path(raw: &str) -> PathBuf {
    let legacy_path = expand_tilde(raw);
    let stem = legacy_path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    if LEGACY_UNIFIED_STEMS.contains(&stem) {
        legacy_path.with_file_name("pulsar.sqlite")
    } else {
        legacy_path.with_extension("sqlite")
    }
}

pub fn default_state_db_path() -> PathBuf {
    if let Some(db_path) = non_empty_env("PULSAR_DB") {
        return expand_tilde(&db_path);
    }
    for var in LEGACY_PATH_ENV_VARS {
        if let Some(legacy_path) = non_empty_env(var) {
            return sqlite_for_env_path(&legacy_path);
        }
    }
    xdg_state_home().join("pulsar").join("pulsar.sqlite")
}
