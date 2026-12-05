//! HTTP error type and response aliases shared by route handlers.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use pulsar_core::types::ApiErrorEnvelope;
use serde_json::Value;

pub(super) struct ApiErr(StatusCode, Value);

impl ApiErr {
    pub(super) fn new(status: StatusCode, code: &str, message: impl Into<String>) -> Self {
        Self(
            status,
            serde_json::to_value(ApiErrorEnvelope::new(code, message)).unwrap(),
        )
    }

    pub(super) fn bad(code: &str, message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, code, message)
    }
}

impl From<anyhow::Error> for ApiErr {
    fn from(error: anyhow::Error) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "internal-error", error.to_string())
    }
}

impl IntoResponse for ApiErr {
    fn into_response(self) -> Response {
        (self.0, Json(self.1)).into_response()
    }
}

pub(super) type ApiResult = Result<(StatusCode, Json<Value>), ApiErr>;

pub(super) fn status_u16(code: u16) -> StatusCode {
    StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

/// Passes a repository `(status, body)` pair through unchanged.
pub(super) fn raw_reply(code: u16, body: Value) -> ApiResult {
    Ok((status_u16(code), Json(body)))
}

/// Extracts the JSON object of a request body or rejects it.
pub(super) fn require_object(data: &Value) -> Result<&serde_json::Map<String, Value>, ApiErr> {
    data.as_object()
        .ok_or_else(|| ApiErr::bad("invalid-request", "JSON object required"))
}
