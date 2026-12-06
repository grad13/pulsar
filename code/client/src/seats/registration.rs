//! Seat registration: runtime detection, auto-registration, and self-healing seat refresh.

use anyhow::Result;
use pulsar_core::identity::infer_topics_from_cwd;
use pulsar_core::state_db::{SeatRecord, StateDb};
use pulsar_core::types::SeatKind;
use std::env;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) fn now_epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn auto_register_seat(db: &mut StateDb, agent: &str) -> Result<bool> {
    let cwd = env::current_dir()
        .ok()
        .map(|p| p.to_string_lossy().into_owned());
    let teams = env::current_dir()
        .map(|p| infer_topics_from_cwd(&p))
        .unwrap_or_default();

    let detected: Option<(SeatKind, String)> = if let Ok(conversation_id) = env::var("ANTIGRAVITY_CONVERSATION_ID") {
        let trimmed = conversation_id.trim();
        if !trimmed.is_empty() {
            Some((SeatKind::Agy, trimmed.to_string()))
        } else {
            None
        }
    } else if let Ok(socket) = env::var("CLAUDE_CODE_MESSAGING_SOCKET") {
        let trimmed = socket.trim();
        if !trimmed.is_empty() {
            Some((SeatKind::Claude, trimmed.to_string()))
        } else {
            None
        }
    } else if let Ok(thread_id) = env::var("CODEX_THREAD_ID") {
        let trimmed = thread_id.trim();
        if !trimmed.is_empty() {
            Some((SeatKind::Codex, trimmed.to_string()))
        } else {
            None
        }
    } else {
        None
    };

    let Some((kind, target)) = detected else {
        return Ok(false);
    };
    let seat = SeatRecord {
        name: agent.to_string(),
        kind,
        target,
        updated_at: now_epoch(),
        cwd,
        is_auto: true,
        teams,
        session_id: env::var("CLAUDE_SESSION_ID")
            .or_else(|_| env::var("CLAUDE_CODE_SESSION_ID"))
            .ok(),
        claude_config_dir: env::var("CLAUDE_CONFIG_DIR").ok(),
        messaging_token: env::var("CLAUDE_CODE_MESSAGING_TOKEN").ok(),
        pid: Some(std::process::id() as i64),
        codex_home: env::var("CODEX_HOME").ok(),
    };
    db.upsert_seat(&seat)?;
    Ok(true)
}

/// Self-healing seat maintenance: if running inside a supported runtime and the current
/// effective seat is missing (or stale), upsert it and refresh `updated_at` + AGY creds.
pub fn ensure_current_seat(db: &mut StateDb, agent: &str) {
    if let (Ok(conversation_id), Ok(ls_addr)) = (
        env::var("ANTIGRAVITY_CONVERSATION_ID"),
        env::var("ANTIGRAVITY_LS_ADDRESS"),
    ) {
        if !conversation_id.trim().is_empty() && !ls_addr.trim().is_empty() {
            let csrf = env::var("ANTIGRAVITY_CSRF_TOKEN").ok();
            let _ = db.save_agy_session(conversation_id.trim(), ls_addr.trim(), csrf.as_deref());
            if let Ok(mut watch) = pulsar_core::watch_store::WatchStore::open_default() {
                if let Ok(statuses) = watch.get_seat_statuses() {
                    if let Some(st) = statuses.into_iter().find(|s| s.seat_name == agent) {
                        if st.state == "unaddressable" && st.reason == "no-agy-session-creds" {
                            let _ = watch.record_seat_result(
                                agent,
                                SeatKind::Agy,
                                "addressable",
                                "agy-creds-pending-replay",
                                0,
                                0.0,
                                st.last_unread_seq,
                            );
                        }
                    }
                }
            }
        }
    }
    if let Ok(seats) = db.list_seats() {
        if let Some(mut existing) = seats.into_iter().find(|s| s.name == agent) {
            let mut dirty = false;
            if existing.teams.is_empty() {
                let inferred = env::current_dir()
                    .map(|p| infer_topics_from_cwd(&p))
                    .unwrap_or_default();
                if !inferred.is_empty() {
                    existing.teams = inferred;
                    dirty = true;
                }
            }
            // Refresh updated_at so long-running sessions never expire out of local seats.
            if now_epoch() - existing.updated_at >= 3600 {
                existing.updated_at = now_epoch();
                dirty = true;
            }
            if dirty {
                let _ = db.upsert_seat(&existing);
            }
            return;
        }
    }
    let _ = auto_register_seat(db, agent);
}

/// Ensures `topic` is recorded in the local seat's `teams` list (e.g. after claiming a role).
pub fn ensure_seat_topic(db: &mut StateDb, agent: &str, topic: &str) {
    if topic.is_empty() {
        return;
    }
    if let Ok(seats) = db.list_seats() {
        if let Some(mut existing) = seats.into_iter().find(|s| s.name == agent) {
            if !existing.teams.iter().any(|t| t == topic) {
                existing.teams.push(topic.to_string());
                existing.updated_at = now_epoch();
                let _ = db.upsert_seat(&existing);
            }
        }
    }
}
