//! Health, team, presence, and sub-topic handlers.

use super::error::{require_object, ApiErr, ApiResult};
use super::guards::{check_legacy, check_scope};
use super::HubState;
use crate::repo_teams::{
    active_recipients, create_subtopic_on_demand, ensure_team, list_subtopics, list_teams,
    remove_presence, touch_presence, upsert_subtopic,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use pulsar_core::policy::{subtopic_format_error, valid_name, valid_subtopic, PROTOCOL_V1};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

pub(super) async fn get_v1_health(
    State(state): State<HubState>,
    token: Option<Path<String>>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let instance_id = state.db.lock().unwrap().server_instance_id.clone();
    Ok((
        StatusCode::OK,
        Json(json!({
            "protocol_version": PROTOCOL_V1,
            "status": "ok",
            "database": "ok",
            "sse": true,
            "server_instance_id": instance_id,
        })),
    ))
}

pub(super) async fn get_teams(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Query(params): Query<HashMap<String, String>>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let name = params.get("name").map(String::as_str).unwrap_or("");
    check_scope(name)?;
    let teams = list_teams(&state.db.lock().unwrap().conn, name)?;
    state.ok(json!({ "teams": teams }))
}

pub(super) async fn post_teams(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let team_name = data.get("team").and_then(Value::as_str).unwrap_or("").trim();
    check_scope(team_name)?;
    if !valid_name(team_name) {
        return Err(ApiErr::bad("invalid-team", "Valid team name is required"));
    }
    check_legacy(team_name)?;
    let (team, created) = {
        let mut db = state.db.lock().unwrap();
        if let Some(agent) = data.get("agent").and_then(Value::as_str) {
            let base_agent = data.get("base_agent").and_then(Value::as_str).unwrap_or("");
            let _ = touch_presence(&db.conn, agent.trim(), base_agent.trim());
        }
        ensure_team(&mut db, team_name)?
    };
    state.ok(json!({
        "team_id": team.team_id,
        "team_name": team.team_name,
        "current_seq": team.current_seq,
        "created": created,
    }))
}

pub(super) async fn get_presence(
    State(state): State<HubState>,
    token: Option<Path<String>>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let agents = active_recipients(&state.db.lock().unwrap().conn)?;
    state.ok(json!({ "agents": agents }))
}

pub(super) async fn post_presence_bye(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let agent = data.get("agent").and_then(Value::as_str).unwrap_or("").trim();
    if agent.is_empty() {
        return Err(ApiErr::bad("invalid-request", "agent is required"));
    }
    remove_presence(&state.db.lock().unwrap().conn, agent)?;
    state.ok(json!({ "removed": agent }))
}

pub(super) async fn get_subtopics(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Query(params): Query<HashMap<String, String>>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let team = params.get("team").map(|s| s.trim()).unwrap_or("");
    check_scope(team)?;
    if !team.is_empty() && !valid_name(team) {
        return Err(ApiErr::bad("invalid-team", "Invalid team name"));
    }
    let include_archived = matches!(
        params.get("include_archived").map(|s| s.trim().to_ascii_lowercase()).as_deref(),
        Some("1" | "true" | "yes")
    );
    let subtopics = list_subtopics(&state.db.lock().unwrap().conn, team, include_archived)?;
    state.ok(json!({ "subtopics": subtopics }))
}

pub(super) async fn post_subtopics(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let obj = require_object(&data)?;
    let team = obj.get("team").and_then(Value::as_str).unwrap_or("").trim();
    check_scope(team)?;
    let subtopic = obj.get("sub_topic").and_then(Value::as_str).unwrap_or("").trim();
    if !valid_name(team) || !valid_subtopic(subtopic) {
        return Err(ApiErr::bad("invalid-request", "Valid team and sub_topic are required"));
    }
    check_legacy(team)?;
    let create = obj.get("create").and_then(Value::as_bool).unwrap_or(false)
        || obj.get("action").and_then(Value::as_str).map(str::trim) == Some("create");
    if create {
        create_subtopic(&state, team, subtopic)
    } else {
        update_subtopic(&state, obj, team, subtopic)
    }
}

fn check_subtopic_format(team: &str, subtopic: &str) -> Result<(), ApiErr> {
    match subtopic_format_error(team, subtopic) {
        Some(err) => Err(ApiErr::bad(err.code, err.message)),
        None => Ok(()),
    }
}

fn create_subtopic(state: &HubState, team: &str, subtopic: &str) -> ApiResult {
    check_subtopic_format(team, subtopic)?;
    let (record, created, archived_previous) =
        create_subtopic_on_demand(&mut state.db.lock().unwrap(), team, subtopic)?;
    state.mirror_wake.notify_one();
    state.ok(json!({
        "subtopic": record,
        "created": created,
        "archived_previous": archived_previous,
    }))
}

fn update_subtopic(
    state: &HubState,
    obj: &Map<String, Value>,
    team: &str,
    subtopic: &str,
) -> ApiResult {
    let status = obj.get("status").and_then(Value::as_str);
    if status.is_some_and(|s| s != "active" && s != "archived") {
        return Err(ApiErr::bad("invalid-status", "status must be active or archived"));
    }
    let is_latest = match obj.get("is_latest") {
        None | Some(Value::Null) => None,
        Some(Value::Bool(flag)) => Some(*flag),
        _ => return Err(ApiErr::bad("invalid-is-latest", "is_latest must be boolean")),
    };
    let force = obj.get("force").and_then(Value::as_bool).unwrap_or(false);
    if status != Some("archived") && !force {
        check_subtopic_format(team, subtopic)?;
    }
    let record = upsert_subtopic(&mut state.db.lock().unwrap(), team, subtopic, status, is_latest)?;
    state.mirror_wake.notify_one();
    state.ok(json!({ "subtopic": record }))
}
