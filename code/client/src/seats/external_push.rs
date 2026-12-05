//! Optional external push hook (`PULSAR_EXTERNAL_PUSH_ROLE` + `PULSAR_EXTERNAL_PUSH_SCRIPT`).

use super::PushOutcome;
use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

pub fn external_push_role() -> Option<String> {
    env::var("PULSAR_EXTERNAL_PUSH_ROLE")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn external_script_path() -> Option<PathBuf> {
    env::var("PULSAR_EXTERNAL_PUSH_SCRIPT")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn is_node_script(path: &Path) -> bool {
    matches!(
        path.extension().and_then(|e| e.to_str()),
        Some("ts" | "js" | "mjs" | "cjs")
    )
}

fn find_node_binary() -> Option<PathBuf> {
    if let Ok(path_var) = env::var("PATH") {
        for dir in env::split_paths(&path_var) {
            let candidate = dir.join("node");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    for fallback in ["/opt/homebrew/bin/node", "/usr/local/bin/node", "/usr/bin/node"] {
        let candidate = PathBuf::from(fallback);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

pub fn external_push_configured() -> bool {
    let Some(_role) = external_push_role() else {
        return false;
    };
    let Some(script) = external_script_path() else {
        return false;
    };
    if !script.is_file() {
        return false;
    }
    !is_node_script(&script) || find_node_binary().is_some()
}

pub fn diagnose_external_push_driver() -> String {
    let Some(role) = external_push_role() else {
        return "not configured (set PULSAR_EXTERNAL_PUSH_ROLE and PULSAR_EXTERNAL_PUSH_SCRIPT)".into();
    };
    let Some(script) = external_script_path() else {
        return format!("WARNING: PULSAR_EXTERNAL_PUSH_ROLE={role} set without PULSAR_EXTERNAL_PUSH_SCRIPT");
    };
    if !script.is_file() {
        return format!("WARNING: missing {}", script.display());
    }
    if is_node_script(&script) {
        match find_node_binary() {
            Some(node) => format!("OK (role={role}, `{} {}`)", node.display(), script.display()),
            None => "WARNING: `node` not found in PATH or /opt/homebrew/bin".into(),
        }
    } else {
        format!("OK (role={role}, `{}`)", script.display())
    }
}

pub fn push_to_external(nudge: &str) -> PushOutcome {
    let Some(script) = external_script_path() else {
        return PushOutcome::Unaddressable("external-script-not-configured".into());
    };
    if !script.is_file() {
        return PushOutcome::Unaddressable("external-script-missing".into());
    }
    let output = if is_node_script(&script) {
        let Some(node) = find_node_binary() else {
            return PushOutcome::Unaddressable("node-missing".into());
        };
        Command::new(&node).arg(&script).arg(nudge).output()
    } else {
        Command::new(&script).arg(nudge).output()
    };
    match output {
        Ok(out) if out.status.success() => PushOutcome::Delivered("external-push"),
        Ok(out) => {
            let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
            PushOutcome::Failed(format!("external-push exit {:?}: {err}", out.status.code()))
        }
        Err(err) => PushOutcome::Failed(format!("external-push spawn error: {err}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diagnose_returns_non_empty_status() {
        assert!(!diagnose_external_push_driver().is_empty());
    }
}
