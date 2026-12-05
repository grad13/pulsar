//! Async Hub -> remote relay mirror worker with permanent 4xx poison-row isolation.

use crate::db::HubDb;
use crate::repo_messages::{mark_mirrored, pending_mirror_messages, MirrorItem};
use crate::repo_teams::list_subtopics;
use chrono::Utc;
use pulsar_core::policy::is_disabled_topic;
use pulsar_core::types::WireMessage;
use reqwest::Client;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

pub fn is_permanent_4xx(status: u16, body: &str) -> Option<Value> {
    if !(400..500).contains(&status) || status == 404 || status == 429 {
        return None;
    }
    let parsed: Value = serde_json::from_str(body).ok()?;
    parsed.get("error").cloned()
}

pub fn record_skipped_row(item: &MirrorItem, status: u16, detail: &Value, skipped_path: &Path) {
    let entry = json!({
        "at": Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
        "team": item.msg.as_ref().map(|m| m.team.as_str()).unwrap_or(""),
        "seq": item.seq,
        "wire_id": item.msg.as_ref().map(|m| m.wire_id.as_str()).unwrap_or(""),
        "status": status,
        "error": detail,
    });
    if let Some(parent) = skipped_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(skipped_path) {
        let _ = writeln!(file, "{}", entry);
    }
    eprintln!(
        "pulsar-hub mirror: quarantined poison row seq={} http={}",
        item.seq, status
    );
}

async fn post_batch(client: &Client, endpoint: &str, messages: &[&WireMessage]) -> Result<(), (Option<u16>, String)> {
    let items: Vec<Value> = messages
        .iter()
        .map(|message| {
            json!({
                "team": message.team,
                "from": message.from,
                "to": message.to,
                "body": message.body,
                "wire_id": message.wire_id,
                "at": message.at,
                "sub_topic": message.sub_topic.as_deref().unwrap_or(""),
                "create_if_missing": true,
                "force": true,
            })
        })
        .collect();
    let url = format!("{}/v2/send-batch", endpoint.trim_end_matches('/'));
    let resp = client
        .post(&url)
        .json(&json!({ "messages": items }))
        .send()
        .await
        .map_err(|e| (None, e.to_string()))?;
    let status = resp.status().as_u16();
    if resp.status().is_success() {
        return Ok(());
    }
    let text = resp.text().await.unwrap_or_default();
    Err((Some(status), text))
}

pub async fn run_mirror_worker(
    db: Arc<Mutex<HubDb>>,
    endpoint: String,
    wake: Arc<Notify>,
    interval_secs: u64,
    skipped_path: PathBuf,
) {
    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("reqwest client");
    let mut backoff = 30u64;
    let mut mirrored_subs: HashMap<(String, String), (String, bool)> = HashMap::new();

    loop {
        let (batch, changed_subs) = {
            let guard = db.lock().unwrap();
            let batch = pending_mirror_messages(&guard.conn, 50).unwrap_or_default();
            let subtopics = list_subtopics(&guard.conn, "", true).unwrap_or_default();
            let changed: Vec<_> = subtopics
                .into_iter()
                .filter(|subtopic| {
                    !is_disabled_topic(&subtopic.team)
                        && mirrored_subs.get(&(subtopic.team.clone(), subtopic.sub_topic.clone()))
                            != Some(&(subtopic.status.clone(), subtopic.is_latest))
                })
                .collect();
            (batch, changed)
        };

        if batch.is_empty() && changed_subs.is_empty() {
            wake.notified().await;
            if interval_secs > 0 {
                tokio::time::sleep(Duration::from_secs(interval_secs)).await;
            }
            continue;
        }

        let mut had_transient_err = false;
        if !batch.is_empty() {
            let sendable: Vec<&WireMessage> = batch.iter().filter_map(|i| i.msg.as_ref()).collect();
            if sendable.is_empty() {
                let guard = db.lock().unwrap();
                for item in &batch {
                    let _ = mark_mirrored(&guard.conn, &item.team_id, item.seq);
                }
            } else {
                match post_batch(&client, &endpoint, &sendable).await {
                    Ok(()) => {
                        let guard = db.lock().unwrap();
                        for item in &batch {
                            let _ = mark_mirrored(&guard.conn, &item.team_id, item.seq);
                        }
                    }
                    Err((Some(status), body)) if is_permanent_4xx(status, &body).is_some() => {
                        // Fall back to individual sends to isolate poison row(s)
                        for item in &batch {
                            let Some(ref msg) = item.msg else {
                                let guard = db.lock().unwrap();
                                let _ = mark_mirrored(&guard.conn, &item.team_id, item.seq);
                                continue;
                            };
                            match post_batch(&client, &endpoint, &[msg]).await {
                                Ok(()) => {
                                    let guard = db.lock().unwrap();
                                    let _ = mark_mirrored(&guard.conn, &item.team_id, item.seq);
                                }
                                Err((Some(item_status), item_body)) => {
                                    if let Some(detail) = is_permanent_4xx(item_status, &item_body) {
                                        record_skipped_row(item, item_status, &detail, &skipped_path);
                                        let guard = db.lock().unwrap();
                                        let _ = mark_mirrored(&guard.conn, &item.team_id, item.seq);
                                    } else {
                                        had_transient_err = true;
                                        break;
                                    }
                                }
                                Err((None, _)) => {
                                    had_transient_err = true;
                                    break;
                                }
                            }
                        }
                    }
                    Err((_, msg)) => {
                        eprintln!("pulsar-hub mirror warning (retry in {backoff}s): {msg}");
                        had_transient_err = true;
                    }
                }
            }
        }

        if !had_transient_err && !changed_subs.is_empty() {
            let url = format!("{}/v2/subtopics", endpoint.trim_end_matches('/'));
            for subtopic in changed_subs {
                let response = client
                    .post(&url)
                    .json(&json!({
                        "team": subtopic.team,
                        "sub_topic": subtopic.sub_topic,
                        "status": subtopic.status,
                        "is_latest": subtopic.is_latest,
                        "force": true,
                    }))
                    .send()
                    .await;
                if response.map(|r| r.status().is_success()).unwrap_or(false) {
                    mirrored_subs.insert((subtopic.team, subtopic.sub_topic), (subtopic.status, subtopic.is_latest));
                } else {
                    had_transient_err = true;
                    break;
                }
            }
        }

        if had_transient_err {
            tokio::time::sleep(Duration::from_secs(backoff)).await;
            backoff = (backoff * 2).min(300);
        } else {
            backoff = 30;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn permanent_4xx_detection_and_quarantine_log() {
        assert!(is_permanent_4xx(400, r#"{"error":{"code":"invalid-request"}}"#).is_some());
        assert!(is_permanent_4xx(404, r#"{"error":{"code":"not-found"}}"#).is_none());
        assert!(is_permanent_4xx(429, r#"{"error":{"code":"rate-limited"}}"#).is_none());
        assert!(is_permanent_4xx(500, r#"{"error":{"code":"internal"}}"#).is_none());

        let dir = tempdir().unwrap();
        let skipped = dir.path().join("mirror-skipped.jsonl");
        let item = MirrorItem {
            team_id: "t1".into(),
            team: "general".into(),
            seq: 7,
            msg: Some(WireMessage {
                seq: 7,
                wire_id: "w-poison".into(),
                team: "general".into(),
                from: "a".into(),
                to: "all".into(),
                at: "2026-12-01T00:00:00Z".into(),
                body: "bad".into(),
                sub_topic: None,
            }),
        };
        let detail = json!({"code": "invalid-request", "message": "poison"});
        record_skipped_row(&item, 400, &detail, &skipped);
        let content = std::fs::read_to_string(&skipped).unwrap();
        assert!(content.contains("w-poison"));
        assert!(content.contains("\"status\":400"));
    }
}
