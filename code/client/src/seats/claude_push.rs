//! Claude Code native push: messaging-socket NDJSON framing, permission-mode lookup, and socket delivery.

use pulsar_core::state_db::{expand_tilde, SeatRecord};
use serde_json::json;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;
use uuid::Uuid;

use super::liveness::verify_claude_socket;
use super::push::PushOutcome;

fn normalize_claude_socket(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("unix://") {
        rest.to_string()
    } else if let Some(rest) = trimmed.strip_prefix("uds:/") {
        format!("/{rest}")
    } else {
        trimmed.to_string()
    }
}

fn latest_claude_permission_mode(seat: &SeatRecord) -> String {
    let (Some(session_id), Some(cwd)) = (seat.session_id.as_deref(), seat.cwd.as_deref()) else {
        return String::new();
    };
    if session_id.is_empty() || cwd.is_empty() {
        return String::new();
    }
    let base = seat
        .claude_config_dir
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(expand_tilde)
        .unwrap_or_else(|| {
            let xdg = expand_tilde("~/.config/claude");
            if xdg.is_dir() {
                xdg
            } else {
                expand_tilde("~/.claude")
            }
        });
    let encoded: String = cwd
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let jsonl = base.join("projects").join(encoded).join(format!("{session_id}.jsonl"));
    let Ok(mut file) = fs::File::open(&jsonl) else {
        return String::new();
    };
    let Ok(meta) = file.metadata() else {
        return String::new();
    };
    let size = meta.len();
    if size == 0 {
        return String::new();
    }
    let start = size.saturating_sub(32768);
    if file.seek(SeekFrom::Start(start)).is_err() {
        return String::new();
    }
    let mut buf = Vec::new();
    if file.read_to_end(&mut buf).is_err() {
        return String::new();
    }
    let text = String::from_utf8_lossy(&buf);
    for line in text.lines().rev() {
        if !line.contains("permissionMode") {
            continue;
        }
        if let Ok(record) = serde_json::from_str::<serde_json::Value>(line) {
            if let Some(mode) = record.get("permissionMode").and_then(|v| v.as_str()) {
                return mode.to_string();
            }
        }
    }
    String::new()
}

pub fn build_claude_ndjson(nudge: &str, token: Option<&str>, from_mode: &str) -> String {
    let mode_attr = if from_mode.is_empty() {
        String::new()
    } else {
        format!(" from-mode=\"{from_mode}\"")
    };
    let content = format!(
        "<cross-session-message from=\"pulsar\" from-name=\"pulsar\"{mode_attr}>\n{nudge}\n</cross-session-message>"
    );
    let payload = json!({
        "msgV": 1,
        "msg_id": Uuid::new_v4().to_string(),
        "type": "user",
        "message": {
            "role": "user",
            "content": content,
        },
        "priority": "next",
        "from": "pulsar",
    });
    let mut lines = Vec::new();
    if let Some(tok) = token.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(json!({ "type": "auth", "token": tok }).to_string());
    }
    lines.push(payload.to_string());
    format!("{}\n", lines.join("\n"))
}

pub(super) fn push_claude(seat: &SeatRecord, nudge: &str) -> PushOutcome {
    let normalized = normalize_claude_socket(&seat.target);
    let sock_path = Path::new(&normalized);
    if let Err(e) = verify_claude_socket(sock_path) {
        return PushOutcome::Unaddressable(format!("target-absent: {e}"));
    }
    let mode = latest_claude_permission_mode(seat);
    let from_mode = if mode == "bypassPermissions" {
        "bypass"
    } else {
        ""
    };
    let wire = build_claude_ndjson(nudge, seat.messaging_token.as_deref(), from_mode);

    let mut stream = match UnixStream::connect(sock_path) {
        Ok(s) => s,
        Err(e) => return PushOutcome::Unaddressable(format!("connect-failed: {e}")),
    };
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    if let Err(e) = stream.write_all(wire.as_bytes()) {
        return PushOutcome::Failed(format!("claude socket write: {e}"));
    }
    let _ = stream.shutdown(Shutdown::Write);
    let mut reply_buf = [0u8; 4096];
    let reply = match stream.read(&mut reply_buf) {
        Ok(n) if n > 0 => String::from_utf8_lossy(&reply_buf[..n]).trim().to_string(),
        _ => String::new(),
    };
    if !reply.is_empty() {
        let lower = reply.to_ascii_lowercase();
        if lower.contains("\"error\"") || lower.contains("rejected") || lower.contains("unauthorized") {
            return PushOutcome::Failed(format!("claude-socket rejected: {reply}"));
        }
    }
    PushOutcome::Delivered("claude-socket")
}
