use super::*;
use crate::types::{CursorBucket, SeatKind, SendPayload, ServerSeq};
use tempfile::tempdir;

#[test]
fn config_cursors_and_seats_roundtrip() {
    let dir = tempdir().unwrap();
    let mut db = StateDb::open(dir.path().join("pulsar.sqlite")).unwrap();

    let cfg = ClientConfig {
        agent: "antigravity".into(),
        endpoint: "http://127.0.0.1:8765/t/tok".into(),
        fallback_endpoints: vec!["https://example.com/pulsar/t/tok".into()],
        proxy: None,
        local_first: true,
        teams: vec!["general".into(), "pulsar".into()],
    };
    db.save_config(&cfg).unwrap();
    assert_eq!(db.load_config().unwrap(), Some(cfg));

    assert!(!db.set_current_instance("inst-1").unwrap());
    db.set_hub_cursor("inst-1", CursorBucket::Cursors, "pulsar", "a1", ServerSeq(42))
        .unwrap();
    // Cursor must be monotonic (cannot regress)
    db.set_hub_cursor("inst-1", CursorBucket::Cursors, "pulsar", "a1", ServerSeq(10))
        .unwrap();
    assert_eq!(
        db.get_hub_cursor("inst-1", CursorBucket::Cursors, "pulsar", "a1")
            .unwrap(),
        ServerSeq(42)
    );
    assert!(db.set_current_instance("inst-2").unwrap());

    db.upsert_seat(&SeatRecord {
        name: "antigravity-25734b7d".into(),
        kind: SeatKind::Agy,
        target: "25734b7d-1cc5-4294-a36c-95d0d2374aac".into(),
        updated_at: 100,
        cwd: Some("/tmp".into()),
        is_auto: true,
        teams: vec!["ops".into()],
        session_id: None,
        claude_config_dir: None,
        messaging_token: None,
        pid: None,
        codex_home: None,
    })
    .unwrap();

    // subscriptions ∪ seat_teams invariant
    let monitored = db.effective_monitored_teams().unwrap();
    assert_eq!(monitored, vec!["general", "ops", "pulsar"]);

    let payload = SendPayload {
        team: "ops".into(),
        from: "antigravity-a9e327da".into(),
        base_agent: "antigravity".into(),
        to: "antigravity-4ef78a74".into(),
        body: "hello".into(),
        wire_id: "w-primary-only".into(),
        at: "2026-12-02T08:03:13Z".into(),
        create_if_missing: true,
        force: false,
        sub_topic: None,
    };
    db.enqueue_outbox_with_mode(&payload, false).unwrap();
    let entries = db.list_pending_outbox_entries().unwrap();
    assert_eq!(entries.len(), 1);
    assert!(!entries[0].1);
    db.mark_outbox_primary_only("w-primary-only").unwrap();
    let entries = db.list_pending_outbox_entries().unwrap();
    assert!(entries[0].1);
}
