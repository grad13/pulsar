//! Periodic background ticks: outbox auto-flush and maintenance (dead seats, degraded recovery, role leases, WAL).

use crate::client::{ApiFailure, RelayClient};
use crate::seats::{push_to_seat, seat_is_alive};
use anyhow::Result;
use pulsar_core::state_db::StateDb;
use pulsar_core::types::RoleRecord;
use pulsar_core::watch_store::WatchStore;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};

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
    let mut removed_names = Vec::new();
    for seat in &seats {
        if seat_is_alive(&db, seat) {
            live_names.insert(seat.name.clone());
            live_seats.push(seat.clone());
        } else {
            let _ = db.remove_seat(&seat.name);
            removed_names.push(seat.name.clone());
        }
    }

    if let Ok(mut watch) = WatchStore::open_default() {
        for dead in &removed_names {
            let _ = watch.remove_seat_status(dead);
        }
        let live_names_vec: Vec<String> = live_seats.iter().map(|s| s.name.clone()).collect();
        let _ = watch.prune_stale_seat_statuses(&live_names_vec, 3600.0);
        let now_epoch_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        if let Ok(statuses) = watch.get_seat_statuses() {
            for status in statuses {
                if status.state == "degraded" && (now_epoch_secs - status.last_attempt_at) >= 60.0 {
                    if let Some(seat) = live_seats.iter().find(|s| s.name == status.seat_name) {
                        let _ = watch.record_seat_result(
                            &seat.name,
                            seat.kind,
                            "addressable",
                            "recovered",
                            0,
                            0.0,
                            status.last_unread_seq,
                        );
                    }
                } else if status.state == "unaddressable" && status.reason == "no-agy-session-creds" {
                    if let Some(seat) = live_seats.iter().find(|s| s.name == status.seat_name) {
                        if matches!(db.load_agy_session(&seat.target), Ok(Some(_))) {
                            let _ = watch.record_seat_result(
                                &seat.name,
                                seat.kind,
                                "addressable",
                                "agy-creds-recovered",
                                0,
                                0.0,
                                status.last_unread_seq,
                            );
                        }
                    }
                }
            }
        }
    }

    if let Ok(resp) = client.get_json("/v2/roles", &[]).await {
        if let Some(role_items) = resp.get("roles").and_then(Value::as_array) {
            let mut records = Vec::new();
            let now_secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            for item in role_items {
                if let Ok(record) = serde_json::from_value::<RoleRecord>(item.clone()) {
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
                        && crate::seats::local_holder_is_dead(&db, &record.holder)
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
    Ok(())
}
