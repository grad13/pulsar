//! Role lease handlers: list, claim, release, and ack.

use super::error::{raw_reply, require_object, ApiErr, ApiResult};
use super::HubState;
use crate::repo_roles::{ack_role, claim_role, list_roles, release_role};
use axum::extract::{Path, State};
use axum::Json;
use pulsar_core::policy::{is_valid_role, valid_name};
use serde_json::{json, Map, Value};

const DEFAULT_TTL_SECS: i64 = 86400;
const MIN_TTL_SECS: i64 = 60;
const MAX_TTL_SECS: i64 = 604800;

pub(super) async fn get_roles(
    State(state): State<HubState>,
    token: Option<Path<String>>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let roles = list_roles(&state.db.lock().unwrap().conn)?;
    state.ok(json!({ "roles": roles }))
}

/// Reads the optional lease generation fence; a non-integer value never matches.
fn parse_fence(obj: &Map<String, Value>) -> Option<i64> {
    match obj.get("generation") {
        None => None,
        Some(Value::Null) => Some(-1),
        Some(value) => value.as_i64().or(Some(-1)),
    }
}

fn require_agent(obj: &Map<String, Value>) -> Result<&str, ApiErr> {
    let agent = obj.get("agent").and_then(Value::as_str).unwrap_or("");
    if !valid_name(agent) {
        return Err(ApiErr::bad("invalid-agent", "Valid agent name is required"));
    }
    Ok(agent)
}

/// Success bodies get the protocol stamp; error bodies pass through unchanged.
fn lease_reply(state: &HubState, code: u16, body: Value) -> ApiResult {
    if code == 200 {
        state.ok(body)
    } else {
        raw_reply(code, body)
    }
}

pub(super) async fn post_roles_claim(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let obj = require_object(&data)?;
    let role = obj.get("role").and_then(Value::as_str).unwrap_or("");
    if !is_valid_role(role) {
        return Err(ApiErr::bad("invalid-role", "Invalid role name"));
    }
    let agent = require_agent(obj)?;
    let base_agent = obj.get("base_agent").and_then(Value::as_str).filter(|s| valid_name(s)).unwrap_or(agent);
    let takeover = match obj.get("takeover") {
        None => false,
        Some(Value::Bool(flag)) => *flag,
        _ => return Err(ApiErr::bad("invalid-takeover", "takeover must be boolean")),
    };
    let after_seq = match obj.get("after_seq") {
        None => 0,
        Some(value) => value
            .as_i64()
            .filter(|&n| n >= 0)
            .ok_or_else(|| ApiErr::bad("invalid-cursor", "after_seq must be >= 0"))?,
    };
    let ttl_sec = match obj.get("ttl_sec") {
        None => DEFAULT_TTL_SECS,
        Some(value) => value
            .as_i64()
            .ok_or_else(|| ApiErr::bad("invalid-ttl", "ttl_sec must be integer"))?
            .clamp(MIN_TTL_SECS, MAX_TTL_SECS),
    };
    let (code, body) = claim_role(
        &mut state.db.lock().unwrap(),
        role,
        agent,
        base_agent,
        takeover,
        after_seq,
        ttl_sec,
    )?;
    lease_reply(&state, code, body)
}

pub(super) async fn post_roles_release(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let obj = require_object(&data)?;
    let role = obj.get("role").and_then(Value::as_str);
    if role.is_some_and(|r| !is_valid_role(r)) {
        return Err(ApiErr::bad("invalid-role", "Invalid role"));
    }
    let agent = require_agent(obj)?;
    let (code, body) = release_role(&mut state.db.lock().unwrap(), role, agent, parse_fence(obj))?;
    lease_reply(&state, code, body)
}

pub(super) async fn post_roles_ack(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Json(data): Json<Value>,
) -> ApiResult {
    state.auth(token.as_ref())?;
    let obj = require_object(&data)?;
    let role = obj.get("role").and_then(Value::as_str).unwrap_or("");
    if !is_valid_role(role) {
        return Err(ApiErr::bad("invalid-role", "Invalid role"));
    }
    let agent = require_agent(obj)?;
    let seq = obj
        .get("seq")
        .and_then(Value::as_i64)
        .filter(|&n| n >= 0)
        .ok_or_else(|| ApiErr::bad("invalid-seq", "seq must be a non-negative integer"))?;
    let team = obj
        .get("team")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let (code, body) = ack_role(&mut state.db.lock().unwrap(), role, agent, parse_fence(obj), seq, team)?;
    lease_reply(&state, code, body)
}
