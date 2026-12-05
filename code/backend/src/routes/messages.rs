//! Send, batch send, poll, and history handlers.

use super::error::{raw_reply, require_object, status_u16, ApiErr, ApiResult};
use super::guards::check_scope;
use super::{HubState, MAX_LIMIT};
use crate::repo_messages::{history_messages, poll_messages, send_message, SendRequest};
use crate::repo_teams::touch_presence;
use axum::extract::{Path, Query, State};
use axum::Json;
use pulsar_core::policy::valid_name;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashMap, HashSet};

const MAX_POLL_TEAMS: usize = 100;
const MAX_BATCH_MESSAGES: usize = 100;

fn build_send_req(data: &Value, create_if_missing: bool, force: bool) -> SendRequest {
    let text = |key: &str| data.get(key).and_then(Value::as_str);
    SendRequest {
        team: text("team").unwrap_or("").into(),
        from: text("from").unwrap_or("").into(),
        to: text("to").unwrap_or("").into(),
        body: text("body").unwrap_or("").into(),
        wire_id: text("wire_id").map(Into::into),
        create_if_missing,
        force,
        base_agent: text("base_agent").unwrap_or("").into(),
        sub_topic: text("sub_topic").unwrap_or("").into(),
        created_at: text("at").map(Into::into),
    }
}

pub(super) async fn post_send(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    require_object(&data)?;
    let create_if_missing = data.get("create_if_missing").and_then(Value::as_bool).unwrap_or(true);
    let force = data.get("force").and_then(Value::as_bool).unwrap_or(false);
    let request = build_send_req(&data, create_if_missing, force);
    let (code, body, event) = send_message(&mut state.db.lock().unwrap(), request)?;
    if let Some(event) = event {
        state.broker.broadcast(&event);
        state.mirror_wake.notify_one();
    }
    raw_reply(code, body)
}

pub(super) async fn post_send_batch(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let items = data
        .get("messages")
        .and_then(Value::as_array)
        .filter(|items| !items.is_empty() && items.len() <= MAX_BATCH_MESSAGES)
        .ok_or_else(|| ApiErr::bad("invalid-batch-size", "messages must be an array of 1..100 items"))?;
    let mut results = Vec::with_capacity(items.len());
    let mut events = Vec::new();
    {
        let mut db = state.db.lock().unwrap();
        for item in items {
            if !item.is_object() {
                return Err(ApiErr::bad("invalid-message", "Each item must be an object"));
            }
            let (code, body, event) = send_message(&mut db, build_send_req(item, true, true))?;
            if code != 200 {
                return Ok((status_u16(code), Json(body)));
            }
            results.push(body);
            events.extend(event);
        }
    }
    for event in &events {
        state.broker.broadcast(event);
    }
    if !events.is_empty() {
        state.mirror_wake.notify_one();
    }
    state.ok(json!({ "count": results.len(), "results": results }))
}

fn parse_poll_cursors(obj: &Map<String, Value>) -> Result<BTreeMap<String, i64>, ApiErr> {
    let cursors_obj = match obj.get("cursors") {
        None => Map::new(),
        Some(Value::Object(map)) if map.len() <= MAX_POLL_TEAMS => map.clone(),
        _ => {
            return Err(ApiErr::bad(
                "invalid-cursors",
                format!("cursors must be an object with at most {MAX_POLL_TEAMS} teams"),
            ))
        }
    };
    let mut cursors = BTreeMap::new();
    for (team, value) in cursors_obj {
        let seq = value
            .as_i64()
            .ok_or_else(|| ApiErr::bad("invalid-cursor", "Cursor must be a non-negative integer"))?;
        cursors.insert(team, seq.max(0));
    }
    Ok(cursors)
}

fn parse_poll_recipients(obj: &Map<String, Value>) -> Result<Option<HashSet<String>>, ApiErr> {
    match obj.get("to") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(recipients)) => Ok(Some(
            recipients
                .iter()
                .filter_map(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(Into::into)
                .collect(),
        )),
        _ => Err(ApiErr::bad("invalid-to", "to must be an array")),
    }
}

pub(super) async fn post_poll(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let obj = require_object(&data)?;
    let cursors = parse_poll_cursors(obj)?;
    let to_filter = parse_poll_recipients(obj)?;
    let exclude_from = obj.get("exclude_from").and_then(Value::as_str).unwrap_or("");
    let limit = obj.get("limit").and_then(Value::as_i64).unwrap_or(200);
    if !(1..=MAX_LIMIT as i64).contains(&limit) {
        return Err(ApiErr::bad("invalid-limit", format!("limit must be 1..{MAX_LIMIT}")));
    }
    let db = state.db.lock().unwrap();
    if let Some(agent) = obj.get("agent").and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()) {
        let base_agent = obj.get("base_agent").and_then(Value::as_str).unwrap_or("").trim();
        let _ = touch_presence(&db.conn, agent, base_agent);
    }
    let (code, body) = poll_messages(&db, &cursors, to_filter.as_ref(), exclude_from, limit as usize)?;
    raw_reply(code, body)
}

pub(super) async fn get_history(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Query(params): Query<HashMap<String, String>>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let param = |key: &str| params.get(key).map(|s| s.trim()).unwrap_or("");
    let team_name = param("team");
    check_scope(team_name)?;
    if !valid_name(team_name) {
        return Err(ApiErr::bad("invalid-team", "Valid team query parameter is required"));
    }
    let limit: i64 = match params.get("limit").map(|s| s.parse::<i64>()) {
        None => 20,
        Some(Ok(n)) if (1..=MAX_LIMIT as i64).contains(&n) => n,
        _ => return Err(ApiErr::bad("invalid-limit", format!("limit must be 1..{MAX_LIMIT}"))),
    };
    let (code, body) = history_messages(
        &state.db.lock().unwrap(),
        team_name,
        param("agent"),
        limit as usize,
        param("sub"),
        param("q"),
        param("from"),
    )?;
    raw_reply(code, body)
}
