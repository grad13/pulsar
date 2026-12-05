//! Pulsar Hub library (SQLite WAL storage, Axum HTTP/SSE router, and optional remote mirror).

pub mod db;
pub mod mirror;
mod repo;
pub mod routes;
pub mod sse;

// Stable module paths kept from the former flat layout.
pub use repo::{messages as repo_messages, roles as repo_roles, teams as repo_teams};

#[cfg(test)]
mod tests {
    use crate::db::HubDb;
    use crate::routes::{build_router, HubState};
    use crate::sse::SseBroker;
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};
    use tempfile::tempdir;
    use tokio::net::TcpListener;
    use tokio::sync::Notify;

    async fn spawn_test_hub(token: &str) -> (String, tempfile::TempDir) {
        let dir = tempdir().unwrap();
        let db = HubDb::open(dir.path().join("hub.sqlite")).unwrap();
        let state = HubState {
            token: Some(token.to_string()),
            db: Arc::new(Mutex::new(db)),
            broker: SseBroker::new(),
            mirror_wake: Arc::new(Notify::new()),
        };
        let app = build_router(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}/t/{token}"), dir)
    }

    #[tokio::test]
    async fn hub_send_poll_history_subtopics_and_roles_e2e() {
        let (base, _dir) = spawn_test_hub("secret-tok").await;
        let client = reqwest::Client::new();

        // 1. Unauthorized without token fails
        let bad = client
            .get(format!("{}/v2/teams", base.replace("/t/secret-tok", "")))
            .send()
            .await
            .unwrap();
        assert_eq!(bad.status(), 401);

        // 2. Create versioned subtopic <team>/v0.3.17
        let team = pulsar_core::topics::topic_catalog().versioned_topics[0].as_str();
        let sub_resp: Value = client
            .post(format!("{base}/v2/subtopics"))
            .json(&json!({"team": team, "sub_topic": "v0.3.17", "create": true}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(sub_resp["created"], true);
        assert_eq!(sub_resp["subtopic"]["is_latest"], true);

        // 3. Send a message to role:<team> (allowed even before anyone claims)
        let send_resp: Value = client
            .post(format!("{base}/v2/send"))
            .json(&json!({
                "team": team,
                "from": "sender-lead",
                "to": team,
                "body": "hello rust hub",
                "sub_topic": "v0.3.17"
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(send_resp["disposition"], "stored");
        assert_eq!(send_resp["server_seq"], 1);
        let wire_id = send_resp["wire_id"].as_str().unwrap().to_string();

        // 4. Duplicate wire_id is idempotent
        let dup_resp: Value = client
            .post(format!("{base}/v2/send"))
            .json(&json!({
                "team": team,
                "from": "sender-lead",
                "to": team,
                "body": "hello rust hub",
                "sub_topic": "v0.3.17",
                "wire_id": wire_id
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dup_resp["disposition"], "duplicate");
        assert_eq!(dup_resp["server_seq"], 1);

        // 5. Claim role and verify queued message is delivered
        let claim_resp: Value = client
            .post(format!("{base}/v2/roles/claim"))
            .json(&json!({"role": team, "agent": "antigravity-11111111"}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(claim_resp["holder"], "antigravity-11111111");
        assert_eq!(claim_resp["generation"], 1);
        assert_eq!(claim_resp["stock_count"], 1);
        assert_eq!(claim_resp["stocked_messages"][0]["body"], "hello rust hub");

        // 6. Another agent without takeover gets 409 role-occupied
        let conflict = client
            .post(format!("{base}/v2/roles/claim"))
            .json(&json!({"role": team, "agent": "antigravity-22222222"}))
            .send()
            .await
            .unwrap();
        assert_eq!(conflict.status(), 409);

        // 7. Ack and release
        let ack_resp: Value = client
            .post(format!("{base}/v2/roles/ack"))
            .json(&json!({"role": team, "agent": "antigravity-11111111", "generation": 1, "seq": 1}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ack_resp["delivered_seq"], 1);

        let poll_resp: Value = client
            .post(format!("{base}/v2/poll"))
            .json(&json!({"cursors": {team: 0}}))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(poll_resp["teams"][team]["messages"].as_array().unwrap().len(), 1);
    }
}
