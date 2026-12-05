//! HTTP/JSON Relay & Hub client (single-primary path; no silent fallback).

use anyhow::{anyhow, bail, Result};
use pulsar_core::state_db::ClientConfig;
use reqwest::Client;
use serde_json::Value;
use std::time::Duration;

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct ApiFailure {
    pub status: u16,
    pub code: String,
    pub message: String,
    pub body: Value,
}

impl std::fmt::Display for ApiFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HTTP {}: {}", self.status, self.message)
    }
}

impl std::error::Error for ApiFailure {}

pub struct RelayClient {
    endpoints: Vec<String>,
    http: Client,
}

impl RelayClient {
    pub fn from_config(cfg: &ClientConfig) -> Result<Self> {
        Self::from_config_with_timeout(cfg, Duration::from_secs(15))
    }

    pub fn from_config_with_timeout(cfg: &ClientConfig, timeout: Duration) -> Result<Self> {
        let primary_endpoint = cfg.endpoint.trim_end_matches('/').to_string();
        if primary_endpoint.is_empty() {
            bail!("no primary endpoint configured");
        }
        let mut builder = Client::builder().timeout(timeout);
        if let Some(ref proxy_url) = cfg.proxy {
            if !proxy_url.trim().is_empty() {
                builder = builder.proxy(reqwest::Proxy::all(proxy_url)?);
            }
        }
        Ok(Self {
            endpoints: vec![primary_endpoint],
            http: builder.build()?,
        })
    }

    pub async fn get_json(&self, path: &str, query: &[(&str, String)]) -> Result<Value> {
        self.request(reqwest::Method::GET, path, Some(query), None)
            .await
    }

    pub async fn post_json(&self, path: &str, body: &Value) -> Result<Value> {
        self.request(reqwest::Method::POST, path, None, Some(body))
            .await
    }

    /// Execute a mutation strictly against the primary Hub.
    pub async fn post_json_primary_only(&self, path: &str, body: &Value) -> Result<Value> {
        self.post_json(path, body).await
    }

    async fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        query: Option<&[(&str, String)]>,
        body: Option<&Value>,
    ) -> Result<Value> {
        let mut last_err: Option<anyhow::Error> = None;
        for endpoint in &self.endpoints {
            let url = format!("{}{}", endpoint.trim_end_matches('/'), path);
            let mut req = self.http.request(method.clone(), &url);
            if let Some(params) = query {
                req = req.query(params);
            }
            if let Some(json_body) = body {
                req = req.json(json_body);
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let text = resp.text().await.unwrap_or_default();
                    let parsed: Value = serde_json::from_str(&text)
                        .unwrap_or_else(|_| serde_json::json!({"raw": text}));
                    if (200..300).contains(&status) {
                        return Ok(parsed);
                    }
                    // 4xx structured errors are authoritative (do not failover except 404/429)
                    if (400..500).contains(&status) && status != 429 {
                        let code = parsed
                            .pointer("/error/code")
                            .and_then(|v| v.as_str())
                            .unwrap_or("http-error")
                            .to_string();
                        let message = parsed
                            .pointer("/error/message")
                            .and_then(|v| v.as_str())
                            .unwrap_or(&text)
                            .to_string();
                        return Err(anyhow!(ApiFailure {
                            status,
                            code,
                            message,
                            body: parsed,
                        }));
                    }
                    last_err = Some(anyhow!("HTTP {status} from {endpoint}: {text}"));
                }
                Err(e) => {
                    last_err = Some(anyhow!("connection error to {endpoint}: {e}"));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("no endpoints configured")))
    }
}

pub fn redact_endpoint(url: &str) -> String {
    if let Some(idx) = url.find("/t/") {
        format!("{}/t/<redacted>", &url[..idx])
    } else {
        url.to_string()
    }
}

pub fn require_config(db: &pulsar_core::state_db::StateDb) -> Result<ClientConfig> {
    match db.load_config()? {
        Some(cfg) => Ok(cfg),
        None => bail!("not initialized; run `pulsar init --endpoint <URL> --agent <NAME>` first"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_config_uses_single_primary_endpoint_only() {
        let cfg = ClientConfig {
            agent: "antigravity".into(),
            endpoint: "http://127.0.0.1:8765/t/tok/".into(),
            fallback_endpoints: vec!["https://fallback.example/t/tok".into()],
            proxy: None,
            local_first: false,
            teams: vec!["pulsar".into()],
        };
        let client = RelayClient::from_config(&cfg).unwrap();
        assert_eq!(client.endpoints, vec!["http://127.0.0.1:8765/t/tok"]);
    }
}
