//! Shared fast (<5ms) watch-cache poll used by the runtime hooks (cooldown, streak cap, cursor advance).

use super::util::now_epoch;
use crate::commands::{format_message_line_with_roles, load_role_holders_cached};
use anyhow::Result;
use pulsar_core::identity::resolve_effective_identity;
use pulsar_core::state_db::StateDb;
use pulsar_core::types::{CursorBucket, ServerSeq};
use pulsar_core::watch_store::WatchStore;
use std::collections::{HashMap, HashSet};

const HOOK_COOLDOWN_SECS: i64 = 5;
const MAX_POST_STREAK: i64 = 5;
const MAX_HOOK_INJECT_LINES: usize = 10;

/// Keeps the newest `limit` rendered lines in chronological order, prepending a skip note if truncated.
fn select_newest_lines(lines: Vec<String>, limit: usize) -> Vec<String> {
    if lines.len() <= limit {
        return lines;
    }
    let skipped = lines.len() - limit;
    let mut out = Vec::with_capacity(limit + 1);
    out.push(format!(
        "... ({skipped} older unread message(s) skipped; run `pulsar history <topic>` to inspect)"
    ));
    out.extend(lines.into_iter().skip(skipped));
    out
}

/// Shared fast (<5ms) cache poll returning rendered unread lines (if any).
pub(super) fn poll_cached_unread(runtime: &str, event: &str, claude_sid: &str) -> Result<Option<String>> {
    let mut db = StateDb::open_default()?;
    let Some(cfg) = db.load_config()? else {
        return Ok(None);
    };
    let identity = resolve_effective_identity(&cfg.agent, claude_sid);
    crate::seats::ensure_current_seat(&mut db, &identity.agent);
    let now = now_epoch();

    if let Ok(Some(last)) = db.get_hook_cooldown(runtime, event, &identity.agent) {
        if now - last < HOOK_COOLDOWN_SECS {
            return Ok(None);
        }
    }
    if runtime == "agy" && event == "post" {
        let streak = db.get_hook_streak(&identity.agent).unwrap_or(0);
        if streak >= MAX_POST_STREAK {
            return Ok(None);
        }
    }

    let watch = match WatchStore::open_default() {
        Ok(w) => w,
        Err(_) => return Ok(None),
    };
    let teams = db.effective_monitored_teams()?;
    let instance_id = watch
        .latest_cursor_instance()
        .ok()
        .flatten()
        .or_else(|| db.current_instance_id().ok().flatten())
        .unwrap_or_default();
    let mut after_map = HashMap::new();
    for team in &teams {
        let cursor = db
            .get_hub_cursor(&instance_id, CursorBucket::TakeCursors, team, &identity.agent)
            .unwrap_or(ServerSeq(0));
        after_map.insert(team.clone(), cursor);
    }
    let mut recipients: HashSet<String> = HashSet::new();
    recipients.insert(identity.agent.clone());
    if let Ok(held_roles) = watch.fast_cached_held_roles(&identity.agent) {
        for role in held_roles.keys() {
            recipients.insert(role.clone());
            recipients.insert(format!("role:{role}"));
        }
    }

    let Some((cache_instance_id, collected)) =
        watch.fast_cache_poll(&teams, &recipients, &identity.agent, &after_map)?
    else {
        return Ok(None);
    };

    let role_holders = load_role_holders_cached();
    let mut lines = Vec::new();
    let mut max_seqs: Vec<(String, ServerSeq)> = Vec::new();
    for (team, messages) in collected {
        let mut max_seq = 0i64;
        for message in messages {
            max_seq = max_seq.max(message.seq);
            lines.push(format_message_line_with_roles(&team, &message, &role_holders));
        }
        if max_seq > 0 {
            max_seqs.push((team, ServerSeq(max_seq)));
        }
    }

    if lines.is_empty() {
        if runtime == "agy" && event == "post" {
            let _ = db.set_hook_streak(&identity.agent, 0);
        }
        return Ok(None);
    }

    let _ = db.set_hook_cooldown(runtime, event, &identity.agent, now);
    if runtime == "agy" && event == "post" {
        let streak = db.get_hook_streak(&identity.agent).unwrap_or(0);
        let _ = db.set_hook_streak(&identity.agent, streak + 1);
    }

    // Advance TakeCursors once injected so PreInvocation and PostInvocation never duplicate the same messages.
    if matches!(event, "pre" | "post" | "PostToolUse" | "Stop") {
        let _ = db.set_current_instance(&cache_instance_id);
        for (team, seq) in max_seqs {
            let _ = db.set_hub_cursor(&cache_instance_id, CursorBucket::TakeCursors, &team, &identity.agent, seq);
        }
    }

    Ok(Some(select_newest_lines(lines, MAX_HOOK_INJECT_LINES).join("\n")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_newest_lines_keeps_latest_entries_instead_of_oldest() {
        let input: Vec<String> = (1..=15).map(|i| format!("msg-{i}")).collect();
        let selected = select_newest_lines(input, 10);
        assert_eq!(selected.len(), 11);
        assert!(selected[0].contains("5 older unread message(s) skipped"));
        assert_eq!(selected[1], "msg-6");
        assert_eq!(selected[10], "msg-15");
    }
}
