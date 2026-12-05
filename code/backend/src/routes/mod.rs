//! Axum HTTP & SSE router for `pulsar-hub` (`/t/{token}/v2/*`, `/v1/health`, `/v2/*`).

mod cli;
mod error;
mod guards;
mod messages;
mod roles;
mod stream;
mod teams;

use crate::db::HubDb;
use crate::sse::SseBroker;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use error::{ApiErr, ApiResult};
use pulsar_core::policy::PROTOCOL_V2;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// Upper bound shared by `limit` parameters of poll and history.
const MAX_LIMIT: usize = 500;

#[derive(Clone)]
pub struct HubState {
    pub token: Option<String>,
    pub db: Arc<Mutex<HubDb>>,
    pub broker: SseBroker,
    pub mirror_wake: Arc<Notify>,
}

impl HubState {
    fn auth(&self, token: Option<&Path<String>>) -> Result<(), ApiErr> {
        let Some(expected) = self.token.as_deref().filter(|s| !s.is_empty()) else {
            return Ok(());
        };
        if token.map(|path| path.0.as_str()) == Some(expected) {
            Ok(())
        } else {
            Err(ApiErr::new(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Invalid or missing token",
            ))
        }
    }

    fn ok(&self, mut fields: Value) -> ApiResult {
        let instance_id = self.db.lock().unwrap().server_instance_id.clone();
        let obj = fields.as_object_mut().expect("json object");
        obj.insert("protocol_version".into(), json!(PROTOCOL_V2));
        obj.insert("server_instance_id".into(), json!(instance_id));
        Ok((StatusCode::OK, Json(fields)))
    }
}

pub fn build_router(state: HubState) -> Router {
    let api = Router::new()
        .route("/v1/health", get(teams::get_v1_health))
        .route("/cli/latest", get(cli::get_cli_latest))
        .route("/cli/pulsar", get(cli::get_cli_pulsar))
        .route("/v2/teams", get(teams::get_teams).post(teams::post_teams))
        .route("/v2/presence", get(teams::get_presence))
        .route("/v2/presence/bye", post(teams::post_presence_bye))
        .route("/v2/subtopics", get(teams::get_subtopics).post(teams::post_subtopics))
        .route("/v2/history", get(messages::get_history))
        .route("/v2/send", post(messages::post_send))
        .route("/v2/send-batch", post(messages::post_send_batch))
        .route("/v2/poll", post(messages::post_poll))
        .route("/v2/stream", get(stream::get_stream))
        .route("/v2/roles", get(roles::get_roles))
        .route("/v2/roles/claim", post(roles::post_roles_claim))
        .route("/v2/roles/release", post(roles::post_roles_release))
        .route("/v2/roles/ack", post(roles::post_roles_ack));

    Router::new()
        .nest("/t/{token}", api.clone())
        .merge(api)
        .with_state(state)
}
