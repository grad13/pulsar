//! Native push dispatch to local seats (Antigravity agentapi / Codex queue) and AGY driver diagnostics.

use pulsar_core::state_db::{AgySessionCreds, SeatRecord, StateDb};
use pulsar_core::types::SeatKind;
use std::env;
use std::net::{TcpStream, ToSocketAddrs};
use std::process::Command;
use std::time::Duration;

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

fn tcp_endpoint_alive(ls_address: &str) -> bool {
    let bare = ls_address
        .trim()
        .strip_prefix("http://")
        .or_else(|| ls_address.trim().strip_prefix("https://"))
        .unwrap_or(ls_address.trim());
    let Ok(addrs) = bare.to_socket_addrs() else {
        return false;
    };
    let timeout = Duration::from_millis(50);
    for addr in addrs {
        if TcpStream::connect_timeout(&addr, timeout).is_ok() {
            return true;
        }
    }
    false
}

/// Resolves and caches `agy_sessions` credentials for `conv_id` by checking active
/// Antigravity LS endpoints registered by the `pulsar-arm` startup sidecar.
pub fn resolve_agy_session_from_ls(db: &mut StateDb, conv_id: &str) -> Option<AgySessionCreds> {
    if let Ok(Some(existing)) = db.load_agy_session(conv_id) {
        return Some(existing);
    }
    let agy_bin = find_agy_binary()?;
    let endpoints = db.list_agy_ls_endpoints().ok()?;
    for ep in endpoints {
        if !tcp_endpoint_alive(&ep.ls_address) {
            let _ = db.remove_agy_ls_endpoint(&ep.ls_address);
            continue;
        }
        let mut cmd = Command::new(&agy_bin);
        cmd.args(["agentapi", "get-conversation-metadata", conv_id])
            .env("ANTIGRAVITY_LS_ADDRESS", &ep.ls_address);
        if let Some(ref csrf) = ep.csrf_token {
            cmd.env("ANTIGRAVITY_CSRF_TOKEN", csrf);
        }
        if let Ok(out) = cmd.output() {
            if out.status.success() {
                let _ = db.save_agy_session(conv_id, &ep.ls_address, ep.csrf_token.as_deref());
                return db.load_agy_session(conv_id).ok().flatten();
            }
        }
    }
    None
}

fn push_agy(db: &StateDb, seat: &SeatRecord, nudge: &str) -> PushOutcome {
    let creds = match db.load_agy_session(&seat.target) {
        Ok(Some(c)) => c,
        _ => match StateDb::open_default()
            .ok()
            .and_then(|mut rw| resolve_agy_session_from_ls(&mut rw, &seat.target))
        {
            Some(c) => c,
            None => return PushOutcome::Unaddressable("no-agy-session-creds".into()),
        },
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
