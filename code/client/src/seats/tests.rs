//! Unit tests for seat liveness (AGY missing-creds grace window and dead language server).

use super::liveness::{local_holder_is_dead, seat_is_alive, AGY_MISSING_CREDS_GRACE_SECS};
use super::registration::now_epoch;
use pulsar_core::state_db::{SeatRecord, StateDb};
use pulsar_core::types::SeatKind;
use std::env;
use std::fs;
use std::net::TcpListener;
use uuid::Uuid;

#[test]
fn agy_seat_without_creds_expires_after_grace_window() {
    let dir = env::temp_dir().join(format!("pulsar-seats-test-{}", Uuid::new_v4()));
    fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("pulsar.sqlite");
    let mut db = StateDb::open(&db_path).unwrap();
    let now = now_epoch();

    let fresh = SeatRecord {
        name: "antigravity-fresh001".into(),
        kind: SeatKind::Agy,
        target: "fresh001-uuid".into(),
        updated_at: now,
        cwd: None,
        is_auto: true,
        teams: vec![],
        session_id: None,
        claude_config_dir: None,
        messaging_token: None,
        pid: None,
        codex_home: None,
    };
    db.upsert_seat(&fresh).unwrap();
    assert!(seat_is_alive(&db, &fresh));
    assert!(!local_holder_is_dead(&db, &fresh.name));

    let stale = SeatRecord {
        name: "antigravity-stale001".into(),
        kind: SeatKind::Agy,
        target: "stale001-uuid".into(),
        updated_at: now - AGY_MISSING_CREDS_GRACE_SECS - 1,
        cwd: None,
        is_auto: true,
        teams: vec![],
        session_id: None,
        claude_config_dir: None,
        messaging_token: None,
        pid: None,
        codex_home: None,
    };
    db.upsert_seat(&stale).unwrap();
    assert!(!seat_is_alive(&db, &stale));
    assert!(local_holder_is_dead(&db, &stale.name));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    db.save_agy_session(&fresh.target, &format!("127.0.0.1:{port}"), None)
        .unwrap();
    assert!(!seat_is_alive(&db, &fresh));
    assert!(local_holder_is_dead(&db, &fresh.name));
    drop(db);
    let _ = fs::remove_dir_all(&dir);
}
