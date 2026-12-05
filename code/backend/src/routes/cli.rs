//! Public CLI distribution endpoints: `GET/HEAD /cli/latest` and `GET/HEAD /cli/pulsar`.

use axum::extract::Query;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use pulsar_core::cli_dist::{
    bootstrap_script, cli_latest_json, default_hub_cli_dir, resolve_cli_binary,
};
use std::collections::HashMap;

pub(super) async fn get_cli_latest() -> Response {
    let body = cli_latest_json();
    let mut resp = (StatusCode::OK, body).into_response();
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    resp
}

pub(super) async fn get_cli_pulsar(Query(params): Query<HashMap<String, String>>) -> Response {
    let target = params.get("target").map(|s| s.trim()).unwrap_or("");
    if target.is_empty() {
        let mut resp = (StatusCode::OK, bootstrap_script()).into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/x-python; charset=utf-8"),
        );
        resp.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-store"),
        );
        return resp;
    }

    let cli_dir = default_hub_cli_dir();
    match resolve_cli_binary(&cli_dir, target) {
        Ok(Some(bytes)) => {
            let mut resp = (StatusCode::OK, bytes).into_response();
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-store"),
            );
            resp
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            format!("CLI binary not found for target '{target}'"),
        )
            .into_response(),
        Err(err) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{err:#}")).into_response(),
    }
}
