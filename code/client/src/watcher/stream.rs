//! Relay intake: SSE stream consumer (`GET /v2/stream`), frame handling, and HTTP `/v2/poll` fallback.

use super::dispatch::process_incoming_message;
use crate::client::RelayClient;
use anyhow::{bail, Result};
use futures_util::StreamExt;
use pulsar_core::state_db::{ClientConfig, StateDb};
use pulsar_core::types::{ServerSeq, WireMessage};
use pulsar_core::watch_store::WatchStore;
use reqwest::Client;
use serde_json::{json, Value};
use std::time::Duration;

pub(super) async fn run_sse_session(
    http: &Client,
    cfg: &ClientConfig,
    watch_store: &mut WatchStore,
) -> Result<()> {
    let db = StateDb::open_default()?;
    let teams = db.effective_monitored_teams()?;
    let endpoint_key = cfg.endpoint.trim_end_matches('/').to_string();
    let instance_id = watch_store
        .get_endpoint_instance(&endpoint_key)
        .ok()
        .flatten()
        .or_else(|| db.current_instance_id().ok().flatten())
        .unwrap_or_default();
    let cursors = watch_store.load_cursors(&instance_id, &teams)?;
    let teams_param: String = teams
        .iter()
        .map(|team| {
            let seq = cursors.get(team).copied().unwrap_or(ServerSeq(0));
            format!("{team}:{}", seq.0)
        })
        .collect::<Vec<_>>()
        .join(",");
    drop(db);

    let url = format!(
        "{}/v2/stream?teams={}",
        cfg.endpoint.trim_end_matches('/'),
        teams_param
    );
    let resp = http.get(&url).send().await?;
    if !resp.status().is_success() {
        bail!("SSE HTTP {}", resp.status());
    }

    let mut stream = resp.bytes_stream();
    let mut buf = String::new();
    let mut current_event = String::new();
    let mut current_data = String::new();
    let initial_instance = instance_id.clone();
    let mut live_instance = instance_id;
    let mut team_check = tokio::time::interval(Duration::from_secs(5));
    team_check.tick().await;

    loop {
        let next_chunk = tokio::select! {
            chunk = stream.next() => chunk,
            _ = team_check.tick() => {
                if let Ok(db) = StateDb::open_default() {
                    if let Ok(latest_teams) = db.effective_monitored_teams() {
                        if latest_teams != teams {
                            break;
                        }
                    }
                }
                continue;
            }
        };
        let Some(chunk) = next_chunk else {
            break;
        };
        let bytes = chunk?;
        buf.push_str(&String::from_utf8_lossy(&bytes));
        while let Some(newline_pos) = buf.find('\n') {
            let line = buf[..newline_pos].trim_end_matches('\r').to_string();
            buf.drain(..=newline_pos);
            if line.is_empty() {
                if !current_data.is_empty() {
                    let reconnect = handle_sse_frame(
                        &current_event,
                        &current_data,
                        &endpoint_key,
                        &initial_instance,
                        &mut live_instance,
                        watch_store,
                    );
                    if reconnect {
                        return Ok(());
                    }
                }
                current_event.clear();
                current_data.clear();
            } else if let Some(ev) = line.strip_prefix("event:") {
                current_event = ev.trim().to_string();
            } else if let Some(d) = line.strip_prefix("data:") {
                if !current_data.is_empty() {
                    current_data.push('\n');
                }
                current_data.push_str(d.trim());
            }
        }
    }
    Ok(())
}

pub(super) async fn run_fallback_poll(
    client: &RelayClient,
    watch_store: &mut WatchStore,
) -> Result<()> {
    let db = StateDb::open_default()?;
    let teams = db.effective_monitored_teams()?;
    let instance_id = db.current_instance_id()?.unwrap_or_default();
    let cursors_map = watch_store.load_cursors(&instance_id, &teams)?;
    drop(db);

    let mut cursors = serde_json::Map::new();
    for team in &teams {
        let seq = cursors_map.get(team).copied().unwrap_or(ServerSeq(0));
        cursors.insert(team.clone(), json!(seq.0));
    }
    let resp = client
        .post_json("/v2/poll", &json!({ "cursors": cursors, "limit": 200 }))
        .await?;
    let live_instance = resp
        .get("server_instance_id")
        .and_then(Value::as_str)
        .unwrap_or(&instance_id)
        .to_string();
    if let Some(teams_obj) = resp.get("teams").and_then(Value::as_object) {
        for (team_name, info) in teams_obj {
            if let Some(messages) = info.get("messages").and_then(Value::as_array) {
                for message_value in messages {
                    if let Ok(msg) = serde_json::from_value::<WireMessage>(message_value.clone()) {
                        process_incoming_message(&live_instance, &msg, watch_store);
                    }
                }
            }
            if let Some(next_seq) = info.get("next_seq").and_then(Value::as_i64) {
                let _ = watch_store.save_cursor(&live_instance, team_name, ServerSeq(next_seq));
            }
        }
    }
    Ok(())
}

fn handle_sse_frame(
    event_type: &str,
    data: &str,
    endpoint_key: &str,
    initial_instance: &str,
    live_instance: &mut String,
    watch_store: &mut WatchStore,
) -> bool {
    if event_type == "hello" {
        if let Ok(hello_payload) = serde_json::from_str::<Value>(data) {
            if let Some(instance_id) = hello_payload.get("server_instance_id").and_then(Value::as_str) {
                *live_instance = instance_id.to_string();
                let _ = watch_store.set_endpoint_instance(endpoint_key, instance_id);
                if let Ok(mut db) = StateDb::open_default() {
                    let _ = db.set_current_instance(instance_id);
                }
                if instance_id != initial_instance {
                    return true;
                }
            }
        }
        return false;
    }
    if event_type != "message" {
        return false;
    }
    if let Ok(msg) = serde_json::from_str::<WireMessage>(data) {
        process_incoming_message(live_instance, &msg, watch_store);
    }
    false
}
