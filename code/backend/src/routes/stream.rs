//! `GET /v2/stream`: SSE stream with a polled backlog followed by live broker events.

use super::error::ApiErr;
use super::guards::check_scope;
use super::HubState;
use crate::db::HubDb;
use crate::repo_messages::poll_messages;
use crate::repo_teams::touch_presence;
use axum::extract::{Path, Query, State};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream;
use pulsar_core::policy::valid_name;
use pulsar_core::types::WireMessage;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::convert::Infallible;
use std::time::Duration;

const BACKLOG_LIMIT: usize = 200;
const KEEPALIVE_SECS: u64 = 25;

type Cursors = BTreeMap<String, i64>;

/// Parses `teams=name[:seq],...` into per-team cursors.
fn parse_stream_cursors(params: &HashMap<String, String>) -> Result<Cursors, ApiErr> {
    let mut cursors = BTreeMap::new();
    let Some(raw) = params.get("teams").map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return Ok(cursors);
    };
    for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (team_name, seq) = match item.rsplit_once(':') {
            Some((team_name, seq_text)) => match seq_text.parse::<i64>() {
                Ok(n) => (team_name, n.max(0)),
                Err(_) => return Err(ApiErr::bad("invalid-cursor", "Invalid stream cursor")),
            },
            None => (item, 0),
        };
        check_scope(team_name)?;
        if !valid_name(team_name) {
            return Err(ApiErr::bad("invalid-team", "Invalid team name"));
        }
        cursors.insert(team_name.to_string(), seq);
    }
    Ok(cursors)
}

fn raise_cursor(sent_seq: &mut Cursors, team_name: &str, seq: i64) {
    let entry = sent_seq.entry(team_name.to_string()).or_insert(0);
    *entry = (*entry).max(seq);
}

/// Polls messages already past the cursors; returns them with the advanced cursors.
fn load_backlog(
    db: &HubDb,
    cursors: &Cursors,
    to_filter: Option<&HashSet<String>>,
    exclude_from: &str,
) -> (Vec<WireMessage>, Cursors) {
    let mut sent_seq = cursors.clone();
    let mut backlog = Vec::new();
    if cursors.is_empty() {
        return (backlog, sent_seq);
    }
    let Ok((200, poll_body)) = poll_messages(db, cursors, to_filter, exclude_from, BACKLOG_LIMIT) else {
        return (backlog, sent_seq);
    };
    let Some(teams_map) = poll_body.get("teams").and_then(Value::as_object) else {
        return (backlog, sent_seq);
    };
    for (team_name, info) in teams_map {
        if let Some(messages) = info.get("messages").and_then(Value::as_array) {
            for raw in messages {
                if let Ok(message) = serde_json::from_value::<WireMessage>(raw.clone()) {
                    raise_cursor(&mut sent_seq, team_name, message.seq);
                    backlog.push(message);
                }
            }
        }
        if let Some(next_seq) = info.get("next_seq").and_then(Value::as_i64) {
            raise_cursor(&mut sent_seq, team_name, next_seq);
        }
    }
    (backlog, sent_seq)
}

fn message_event(message: &WireMessage) -> Event {
    Event::default()
        .event("message")
        .id(format!("{}:{}", message.team, message.seq))
        .data(serde_json::to_string(message).unwrap_or_default())
}

pub(super) async fn get_stream(
    State(state): State<HubState>,
    token: Option<Path<String>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Err(error) = state.auth(token.as_ref()) {
        return error.into_response();
    }
    let cursors = match parse_stream_cursors(&params) {
        Ok(cursors) => cursors,
        Err(error) => return error.into_response(),
    };
    let to_filter: Option<HashSet<String>> = params
        .get("to")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|raw| raw.split(',').map(str::trim).filter(|s| !s.is_empty()).map(Into::into).collect());
    let exclude_from = params.get("exclude_from").map(|s| s.trim()).unwrap_or("").to_string();

    // Subscribe before reading the backlog so no message falls between the two.
    let subscription =
        state.broker.subscribe(cursors.keys().cloned().collect(), to_filter.clone(), exclude_from.clone());
    let (instance_id, backlog, sent_seq) = {
        let db = state.db.lock().unwrap();
        if let Some(agent) = params.get("agent").map(|s| s.trim()).filter(|s| !s.is_empty()) {
            let base_agent = params.get("base_agent").map(|s| s.trim()).unwrap_or("");
            let _ = touch_presence(&db.conn, agent, base_agent);
        }
        let (backlog, sent_seq) = load_backlog(&db, &cursors, to_filter.as_ref(), &exclude_from);
        (db.server_instance_id.clone(), backlog, sent_seq)
    };

    let mut initial: Vec<Result<Event, Infallible>> = vec![Ok(Event::default()
        .event("hello")
        .data(json!({ "server_instance_id": instance_id }).to_string()))];
    initial.extend(backlog.iter().map(|message| Ok(message_event(message))));
    let live = stream::unfold((subscription, sent_seq), |(mut subscription, mut sent_seq)| async move {
        while let Some(message) = subscription.rx.recv().await {
            let cursor = sent_seq.entry(message.team.clone()).or_insert(0);
            if message.seq <= *cursor {
                continue;
            }
            *cursor = message.seq;
            let event = message_event(&message);
            return Some((Ok::<Event, Infallible>(event), (subscription, sent_seq)));
        }
        None
    });
    Sse::new(futures_util::StreamExt::chain(stream::iter(initial), live))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(KEEPALIVE_SECS)).text("keepalive"))
        .into_response()
}
