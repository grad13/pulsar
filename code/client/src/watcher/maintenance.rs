//! Periodic background ticks: outbox auto-flush and maintenance (dead seats, degraded recovery, role leases, WAL).

use crate::client::{ApiFailure, RelayClient};
use crate::seats::{format_nudge_with_roles, push_to_seat, seat_is_alive, PushOutcome};
use anyhow::Result;
use pulsar_core::policy::canonical_role_recipient;
use pulsar_core::state_db::StateDb;
use pulsar_core::types::{CursorBucket, RoleRecord, SeatKind, ServerSeq};
use pulsar_core::watch_store::{SeatStatus, WatchStore};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

fn now_epoch_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn seat_needs_agy_replay(status: &SeatStatus) -> bool {
    (status.state == "unaddressable" && status.reason == "no-agy-session-creds")
        || (status.state == "addressable" && status.reason == "agy-creds-pending-replay")
}

fn seat_needs_degraded_retry(status: &SeatStatus, now: f64) -> bool {
    status.state == "degraded" && status.next_retry_at <= now
}

/// Replays missed cached messages for seats that recovered from `no-agy-session-creds`
/// or are due for a `degraded` push retry (`next_retry_at <= now`).
pub(super) async fn replay_recovered_agy_seats(client: &RelayClient) -> Result<()> {
    let mut db = StateDb::open_default()?;
    let Ok(mut watch) = WatchStore::open_default() else {
        return Ok(());
    };
    let Ok(statuses) = watch.get_seat_statuses() else {
        return Ok(());
    };
    let seats = db.list_seats()?;
    let role_holders = watch.load_active_role_holders().unwrap_or_default();
    let teams = db.effective_monitored_teams().unwrap_or_default();
    let instance_id = watch
        .latest_cursor_instance()
        .ok()
        .flatten()
        .or_else(|| db.current_instance_id().ok().flatten())
        .unwrap_or_default();
    let now = now_epoch_f64();

    for status in statuses {
        let agy_replay = seat_needs_agy_replay(&status);
        let degraded_retry = seat_needs_degraded_retry(&status, now);
        if !agy_replay && !degraded_retry {
            continue;
        }
        let Some(seat) = seats.iter().find(|s| s.name == status.seat_name) else {
            continue;
        };
        if !seat_is_alive(&db, seat) {
            continue;
        }
        if agy_replay
            && (seat.kind != SeatKind::Agy || !matches!(db.load_agy_session(&seat.target), Ok(Some(_))))
        {
            continue;
        }

        let mut recipients = HashSet::new();
        recipients.insert(seat.name.clone());
        recipients.insert("all".to_string());
        for (role, holder) in &role_holders {
            if holder == &seat.name {
                recipients.insert(role.clone());
                recipients.insert(format!("role:{role}"));
            }
        }
        let mut after_map = HashMap::new();
        for team in &teams {
            let cur = if instance_id.is_empty() {
                ServerSeq(0)
            } else {
                db.get_hub_cursor(&instance_id, CursorBucket::TakeCursors, team, &seat.name)
                    .unwrap_or(ServerSeq(0))
            };
            after_map.insert(team.clone(), cur);
        }

        let mut replayed = 0usize;
        let mut last_seq = status.last_unread_seq;
        let mut push_err: Option<String> = None;
        if let Ok(Some((cache_instance, collected))) =
            watch.fast_cache_poll(&teams, &recipients, &seat.name, &after_map)
        {
            for (team, mut messages) in collected {
                messages.sort_by_key(|m| m.seq);
                for msg in messages {
                    if msg.to == "all"
                        && team != "general"
                        && !seat.teams.iter().any(|t| t == &team)
                        && !role_holders.iter().any(|(r, h)| h == &seat.name && r == &team)
                    {
                        continue;
                    }
                    let nudge = format_nudge_with_roles(&team, &msg, &role_holders);
                    match push_to_seat(&db, seat, &nudge) {
                        PushOutcome::Delivered(driver) => {
                            replayed += 1;
                            last_seq = last_seq.max(msg.seq);
                            eprintln!(
                                "{} pulsar watch: replay topic={} msg={} seat={} kind={} result={}",
                                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                                team, msg.seq, seat.name, seat.kind, driver
                            );
                            let _ = db.set_hub_cursor(
                                &cache_instance,
                                CursorBucket::TakeCursors,
                                &team,
                                &seat.name,
                                ServerSeq(msg.seq),
                            );
                            if let Some(role) = canonical_role_recipient(&msg.to) {
                                if role_holders.get(role).is_some_and(|h| h == &seat.name) {
                                    let _ = client
                                        .post_json(
                                            "/v2/roles/ack",
                                            &json!({"role": role, "agent": seat.name, "team": team, "seq": msg.seq}),
                                        )
                                        .await;
                                }
                            }
                        }
                        PushOutcome::Unaddressable(reason) => {
                            push_err = Some(reason);
                            break;
                        }
                        PushOutcome::Failed(err) => {
                            push_err = Some(err);
                            break;
                        }
                    }
                }
                if push_err.is_some() {
                    break;
                }
            }
        }
        if let Some(err) = push_err {
            let next_backoff = (status.backoff_sec.max(15) * 2).min(60);
            let _ = watch.record_seat_result(
                &seat.name,
                seat.kind,
                "degraded",
                &err,
                next_backoff,
                now + next_backoff as f64,
                last_seq,
            );
        } else {
            let reason = if replayed > 0 { "replayed" } else { "recovered" };
            let _ = watch.record_seat_result(
                &seat.name,
                seat.kind,
                "addressable",
                reason,
                0,
                0.0,
                last_seq,
            );
        }
    }
    Ok(())
}

pub(super) async fn flush_outbox_tick(client: &RelayClient) -> Result<()> {
    let mut db = StateDb::open_default()?;
    for item in db.list_pending_outbox()? {
        let payload = serde_json::to_value(&item)?;
        match client.post_json("/v2/send", &payload).await {
            Ok(_) => {
                db.remove_outbox(&item.wire_id)?;
            }
            Err(e) => {
                if let Some(api_err) = e.downcast_ref::<ApiFailure>() {
                    if (400..500).contains(&api_err.status) && api_err.status != 429 {
                        let err_text = api_err.to_string();
                        db.fail_outbox(&item.wire_id, &err_text)?;
                        if let Ok(seats) = db.list_seats() {
                            if let Some(sender_seat) = seats.into_iter().find(|s| s.name == item.from) {
                                if seat_is_alive(&db, &sender_seat) {
                                    let notice = format!(
                                        "[Pulsar outbox-failed] [{}] -> {}: {} (run `pulsar sync --retry-failed` after fixing)",
                                        item.team, item.to, err_text
                                    );
                                    let _ = push_to_seat(&db, &sender_seat, &notice);
                                }
                            }
                        }
                        continue;
                    }
                }
                break;
            }
        }
    }
    Ok(())
}

pub(super) async fn run_maintenance_tick(client: &RelayClient) -> Result<()> {
    let mut db = StateDb::open_default()?;
    let seats = db.list_seats()?;
    let mut live_names = HashSet::new();
    let mut live_seats = Vec::new();
    let mut dead_names = HashSet::new();
    for seat in &seats {
        if seat_is_alive(&db, seat) {
            live_names.insert(seat.name.clone());
            live_seats.push(seat.clone());
        } else {
            dead_names.insert(seat.name.clone());
        }
    }

    // 1. Release server roles for dead local holders BEFORE deleting local seats.
    if let Ok(resp) = client.get_json("/v2/roles", &[]).await {
        if let Some(role_items) = resp.get("roles").and_then(Value::as_array) {
            let mut records = Vec::new();
            let now_secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            for item in role_items {
                if let Ok(mut record) = serde_json::from_value::<RoleRecord>(item.clone()) {
                    if record.active && live_names.contains(&record.holder) {
                        if let Ok(expires_at) = chrono::DateTime::parse_from_rfc3339(&record.expires_at) {
                            if expires_at.timestamp() - now_secs < 12 * 3600 {
                                let _ = client
                                    .post_json(
                                        "/v2/roles/claim",
                                        &json!({
                                            "role": record.role,
                                            "agent": record.holder,
                                            "base_agent": record.holder_base_agent,
                                            "takeover": false,
                                            "ttl_sec": 86400,
                                        }),
                                    )
                                    .await;
                            }
                        }
                    } else if record.active
                        && !record.holder.is_empty()
                        && (dead_names.contains(&record.holder)
                            || crate::seats::local_holder_is_dead(&db, &record.holder))
                    {
                        if client
                            .post_json(
                                "/v2/roles/release",
                                &json!({
                                    "role": record.role,
                                    "agent": record.holder,
                                }),
                            )
                            .await
                            .is_ok()
                        {
                            eprintln!(
                                "{} pulsar watch: auto-released role={} from dead local holder={}",
                                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                                record.role,
                                record.holder
                            );
                            record.active = false;
                            record.holder.clear();
                        }
                    }
                    records.push(record);
                }
            }
            if let Ok(mut watch) = WatchStore::open_default() {
                let _ = watch.cache_roles(&records);
                watch.checkpoint_wal();
            }
        }
    }

    // 2. Remove dead local seats and prune stale seat_status rows after role release.
    for dead in &dead_names {
        let _ = db.remove_seat(dead);
    }
    if let Ok(mut watch) = WatchStore::open_default() {
        for dead in &dead_names {
            let _ = watch.remove_seat_status(dead);
        }
        let live_names_vec: Vec<String> = live_seats.iter().map(|s| s.name.clone()).collect();
        let _ = watch.prune_stale_seat_statuses(&live_names_vec, 3600.0);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(state: &str, reason: &str) -> SeatStatus {
        SeatStatus {
            seat_name: "antigravity-a6bb69db".into(),
            kind: SeatKind::Agy.to_string(),
            state: state.into(),
            reason: reason.into(),
            since: 0.0,
            last_attempt_at: 0.0,
            next_retry_at: 0.0,
            backoff_sec: 0,
            last_unread_seq: 278,
        }
    }

    #[test]
    fn seat_needs_agy_replay_matches_unarmed_and_pending_replay_states() {
        assert!(seat_needs_agy_replay(&status("unaddressable", "no-agy-session-creds")));
        assert!(seat_needs_agy_replay(&status("addressable", "agy-creds-pending-replay")));
        assert!(!seat_needs_agy_replay(&status("addressable", "agy-agentapi")));
        assert!(!seat_needs_agy_replay(&status("unaddressable", "dead-seat")));
    }
}
