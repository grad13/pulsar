//! Incoming message processing: dedupe/cursor bookkeeping, seat matching, push dispatch, and role ack.

use crate::client::RelayClient;
use crate::seats::{
    external_push_configured, external_push_role, format_nudge_with_roles, push_to_external,
    push_to_seat, seat_is_alive, PushOutcome,
};
use pulsar_core::policy::{canonical_role_recipient, is_role_address};
use pulsar_core::state_db::{SeatRecord, StateDb};
use pulsar_core::types::{CursorBucket, ServerSeq, WireMessage};
use pulsar_core::watch_store::WatchStore;
use serde_json::json;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

fn now_epoch_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub(super) fn process_incoming_message(
    live_instance: &str,
    msg: &WireMessage,
    watch_store: &mut WatchStore,
) {
    let already_seen_seq = if !live_instance.is_empty() && msg.seq > 0 {
        watch_store
            .load_cursors(live_instance, std::slice::from_ref(&msg.team))
            .ok()
            .and_then(|m| m.get(&msg.team).copied())
            .is_some_and(|prev| prev.0 >= msg.seq)
    } else {
        false
    };
    let _ = watch_store.cache_message(live_instance, &msg.team, msg);
    let _ = watch_store.save_cursor(live_instance, &msg.team, ServerSeq(msg.seq));
    if already_seen_seq {
        return;
    }
    if !msg.wire_id.is_empty() && !watch_store.mark_wire_id_seen(&msg.wire_id).unwrap_or(true) {
        return;
    }

    if let Ok(mut db) = StateDb::open_default() {
        let role_holders = watch_store.load_active_role_holders().unwrap_or_default();
        let (ack_targets, delivered_seats) =
            dispatch_to_matching_seats(&db, watch_store, msg, &role_holders);

        if let Some(ext_role) = external_push_role() {
            if external_matches_message(&ext_role, msg, &role_holders) && external_push_configured() {
                let nudge = format_nudge_with_roles(&msg.team, msg, &role_holders);
                let team = msg.team.clone();
                let seq = msg.seq;
                let ack_role = canonical_role_recipient(&msg.to)
                    .filter(|r| role_holders.get(*r).is_some_and(|h| h == &ext_role))
                    .map(ToString::to_string);
                let cfg_opt = db.load_config().ok().flatten();
                tokio::spawn(async move {
                    let outcome = tokio::task::spawn_blocking(move || push_to_external(&nudge)).await;
                    match outcome {
                        Ok(PushOutcome::Delivered(via)) => {
                            eprintln!(
                                "{} pulsar watch: delivered topic={} msg={} seat={ext_role} via={via}",
                                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                                team, seq
                            );
                            if let (Some(role), Some(cfg)) = (ack_role, cfg_opt) {
                                if let Ok(client) = RelayClient::from_config(&cfg) {
                                    let _ = client
                                        .post_json(
                                            "/v2/roles/ack",
                                            &json!({"role": role, "agent": ext_role, "team": team, "seq": seq}),
                                        )
                                        .await;
                                }
                            }
                        }
                        Ok(PushOutcome::Unaddressable(reason)) => eprintln!(
                            "{} pulsar watch: skip topic={} msg={} seat={ext_role} reason={reason}",
                            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                            team, seq
                        ),
                        Ok(PushOutcome::Failed(err)) => eprintln!(
                            "{} pulsar watch: fail topic={} msg={} seat={ext_role} err={err}",
                            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                            team, seq
                        ),
                        Err(err) => eprintln!(
                            "{} pulsar watch: fail topic={} msg={} seat={ext_role} err={err}",
                            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                            team, seq
                        ),
                    }
                });
            }
        }

        if !live_instance.is_empty() && msg.seq > 0 {
            for seat_name in &delivered_seats {
                let _ = db.set_hub_cursor(
                    live_instance,
                    CursorBucket::TakeCursors,
                    &msg.team,
                    seat_name,
                    ServerSeq(msg.seq),
                );
            }
        }

        if !ack_targets.is_empty() {
            if let Ok(Some(cfg)) = db.load_config() {
                if let Ok(client) = RelayClient::from_config(&cfg) {
                    let team = msg.team.clone();
                    let seq = msg.seq;
                    tokio::spawn(async move {
                        for (role, holder) in ack_targets {
                            let _ = client
                                .post_json(
                                    "/v2/roles/ack",
                                    &json!({"role": role, "agent": holder, "team": team, "seq": seq}),
                                )
                                .await;
                        }
                    });
                }
            }
        }
    }
}

fn dispatch_to_matching_seats(
    db: &StateDb,
    watch_store: &mut WatchStore,
    msg: &WireMessage,
    role_holders: &HashMap<String, String>,
) -> (Vec<(String, String)>, Vec<String>) {
    let Ok(seats) = db.list_seats() else {
        return (Vec::new(), Vec::new());
    };
    let nudge = format_nudge_with_roles(&msg.team, msg, role_holders);
    let target_role = canonical_role_recipient(&msg.to);
    let mut delivered_role_targets = Vec::new();
    let mut delivered_seats = Vec::new();
    for seat in seats {
        if !seat_matches_message(&seat, msg, role_holders) {
            continue;
        }
        if !seat_is_alive(db, &seat) {
            let _ = watch_store.record_seat_result(
                &seat.name,
                seat.kind,
                "unaddressable",
                "dead-seat",
                60,
                0.0,
                msg.seq,
            );
            continue;
        }
        match push_to_seat(db, &seat, &nudge) {
            PushOutcome::Delivered(driver) => {
                eprintln!(
                    "{} pulsar watch: push topic={} msg={} seat={} kind={} result={}",
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                    msg.team, msg.seq, seat.name, seat.kind, driver
                );
                let _ = watch_store.record_seat_result(
                    &seat.name,
                    seat.kind,
                    "addressable",
                    driver,
                    0,
                    0.0,
                    msg.seq,
                );
                delivered_seats.push(seat.name.clone());
                if let Some(role) = target_role {
                    if role_holders.get(role).is_some_and(|h| h == &seat.name) {
                        delivered_role_targets.push((role.to_string(), seat.name.clone()));
                    }
                }
            }
            PushOutcome::Unaddressable(reason) => {
                eprintln!(
                    "{} pulsar watch: skip topic={} msg={} seat={} kind={} reason={}",
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                    msg.team, msg.seq, seat.name, seat.kind, reason
                );
                let _ = watch_store.record_seat_result(
                    &seat.name,
                    seat.kind,
                    "unaddressable",
                    &reason,
                    60,
                    0.0,
                    msg.seq,
                );
            }
            PushOutcome::Failed(err) => {
                eprintln!(
                    "{} pulsar watch: fail topic={} msg={} seat={} kind={} err={}",
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
                    msg.team, msg.seq, seat.name, seat.kind, err
                );
                let retry_at = now_epoch_f64() + 15.0;
                let _ = watch_store.record_seat_result(
                    &seat.name,
                    seat.kind,
                    "degraded",
                    &err,
                    15,
                    retry_at,
                    msg.seq,
                );
            }
        }
    }
    (delivered_role_targets, delivered_seats)
}

pub(super) fn seat_matches_message(
    seat: &SeatRecord,
    msg: &WireMessage,
    role_holders: &HashMap<String, String>,
) -> bool {
    if msg.from == seat.name {
        return false;
    }
    if msg.to == seat.name {
        return true;
    }
    if msg.to == "all" {
        return msg.team == "general"
            || seat.teams.iter().any(|t| t == &msg.team)
            || role_holders.iter().any(|(role, holder)| {
                holder == &seat.name
                    && (role == &msg.team
                        || role
                            .strip_prefix(&msg.team)
                            .is_some_and(|rest| rest.starts_with('-')))
            });
    }
    if is_role_address(&msg.team, &msg.to) {
        if let Some(holder) = role_holders.get(&msg.team) {
            return holder == &seat.name;
        }
        return seat.teams.iter().any(|t| t == &msg.team);
    }
    let target_role = msg.to.strip_prefix("role:").unwrap_or(&msg.to);
    role_holders.get(target_role).is_some_and(|h| h == &seat.name)
}

pub(super) fn external_matches_message(
    ext_role: &str,
    msg: &WireMessage,
    role_holders: &HashMap<String, String>,
) -> bool {
    if msg.from == ext_role {
        return false;
    }
    if msg.to == ext_role || msg.to == format!("role:{ext_role}") {
        return true;
    }
    if is_role_address(&msg.team, &msg.to) {
        return role_holders.get(&msg.team).is_some_and(|h| h == ext_role);
    }
    let target_role = msg.to.strip_prefix("role:").unwrap_or(&msg.to);
    role_holders.get(target_role).is_some_and(|h| h == ext_role)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulsar_core::types::SeatKind;

    #[test]
    fn seat_matches_sub_role_and_prefixed_sub_role() {
        let seat = SeatRecord {
            name: "antigravity-f4fec36f".into(),
            kind: SeatKind::Agy,
            target: "conv".into(),
            updated_at: 0,
            cwd: None,
            is_auto: true,
            teams: vec!["backend".into()],
            session_id: None,
            claude_config_dir: None,
            messaging_token: None,
            pid: None,
            codex_home: None,
        };
        let mut holders = HashMap::new();
        holders.insert("backend-exp".into(), "antigravity-f4fec36f".into());
        let msg = WireMessage {
            seq: 1,
            wire_id: "w".into(),
            team: "backend".into(),
            sub_topic: None,
            from: "antigravity-eb59c70b".into(),
            to: "backend-exp".into(),
            body: "hi".into(),
            at: "2026-12-05T00:00:00Z".into(),
        };
        assert!(seat_matches_message(&seat, &msg, &holders));
        let mut prefixed = msg.clone();
        prefixed.to = "role:backend-exp".into();
        assert!(seat_matches_message(&seat, &prefixed, &holders));
    }
}
