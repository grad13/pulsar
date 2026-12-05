//! Native push dispatch to local seats (Antigravity agentapi / Codex queue) and AGY driver diagnostics.

use pulsar_core::state_db::{SeatRecord, StateDb};
use pulsar_core::types::SeatKind;
use std::env;
use std::process::Command;

use super::claude_push::push_claude;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushOutcome {
    Delivered(&'static str),
    Unaddressable(String),
    Failed(String),
}

/// Deliver a native push nudge to a local seat without terminal keystroke injection.
pub fn push_to_seat(db: &StateDb, seat: &SeatRecord, nudge: &str) -> PushOutcome {
    match seat.kind {
        SeatKind::Agy => push_agy(db, seat, nudge),
        SeatKind::Claude => push_claude(seat, nudge),
        SeatKind::Codex => push_codex(seat, nudge),
    }
}

fn find_agy_binary() -> Option<std::path::PathBuf> {
    if let Ok(path_var) = env::var("PATH") {
        for dir in env::split_paths(&path_var) {
            let candidate = dir.join("agy");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    for fallback in ["/opt/homebrew/bin/agy", "/usr/local/bin/agy"] {
        let candidate = std::path::PathBuf::from(fallback);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

pub fn diagnose_agy_push_driver() -> String {
    match find_agy_binary() {
        Some(agy) => format!("OK (using `{} agentapi`)", agy.display()),
        None => "WARNING: `agy` not found in PATH or /opt/homebrew/bin".into(),
    }
}

fn push_agy(db: &StateDb, seat: &SeatRecord, nudge: &str) -> PushOutcome {
    let creds = match db.load_agy_session(&seat.target) {
        Ok(Some(c)) => c,
        _ => return PushOutcome::Unaddressable("no-agy-session-creds".into()),
    };
    let Some(agy_bin) = find_agy_binary() else {
        return PushOutcome::Unaddressable("agy-missing".into());
    };
    let mut cmd = Command::new(&agy_bin);
    cmd.args(["agentapi", "send-message", "--title", "Pulsar", &seat.target, nudge])
        .env("ANTIGRAVITY_LS_ADDRESS", &creds.ls_address);
    if let Some(ref csrf) = creds.csrf_token {
        cmd.env("ANTIGRAVITY_CSRF_TOKEN", csrf);
    }
    match cmd.output() {
        Ok(out) if out.status.success() => PushOutcome::Delivered("agy-agentapi"),
        Ok(out) => {
            let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
            PushOutcome::Failed(format!("agy agentapi exit {:?}: {err}", out.status.code()))
        }
        Err(e) => PushOutcome::Failed(format!("agy spawn error: {e}")),
    }
}

fn push_codex(seat: &SeatRecord, nudge: &str) -> PushOutcome {
    let mut cmd = Command::new("codex");
    cmd.args(["queue", "--thread", &seat.target, "--resume", "--message", nudge]);
    if let Some(ref home) = seat.codex_home {
        cmd.env("CODEX_HOME", home);
    }
    match cmd.output() {
        Ok(out) if out.status.success() => PushOutcome::Delivered("codex-queue"),
        Ok(out) => {
            let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
            if err.contains("-32600") || err.contains("-32603") {
                PushOutcome::Unaddressable(format!("codex-dead: {err}"))
            } else {
                PushOutcome::Failed(format!("codex exit {:?}: {err}", out.status.code()))
            }
        }
        Err(e) => PushOutcome::Failed(format!("codex spawn error: {e}")),
    }
}
