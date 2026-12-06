//! Unit tests for watcher seat matching.

use super::dispatch::seat_matches_message;
use pulsar_core::state_db::SeatRecord;
use pulsar_core::types::WireMessage;
use std::collections::HashMap;

#[test]
fn seat_matching_respects_self_exclusion_and_roles_cache() {
    let seat = SeatRecord {
        name: "antigravity-11111111".into(),
        kind: pulsar_core::types::SeatKind::Agy,
        target: "conv-1".into(),
        updated_at: 100,
        cwd: None,
        is_auto: true,
        teams: vec!["pulsar".into()],
        session_id: None,
        claude_config_dir: None,
        messaging_token: None,
        pid: None,
        codex_home: None,
    };
    let self_msg = WireMessage {
        seq: 1,
        wire_id: "w1".into(),
        team: "pulsar".into(),
        from: "antigravity-11111111".into(),
        to: "all".into(),
        at: "2026-12-01T00:00:00Z".into(),
        body: "hi".into(),
        sub_topic: None,
    };
    let holders = HashMap::new();
    assert!(!seat_matches_message(&seat, &self_msg, &holders));

    let other_all = WireMessage {
        from: "worker-b".into(),
        ..self_msg.clone()
    };
    assert!(seat_matches_message(&seat, &other_all, &holders));

    let other_team = WireMessage {
        team: "ops".into(),
        ..other_all
    };
    assert!(!seat_matches_message(&seat, &other_team, &holders));

    let mut custom_holders = HashMap::new();
    custom_holders.insert("frontend".to_string(), "antigravity-11111111".to_string());
    let frontend_msg = WireMessage {
        team: "frontend".into(),
        from: "backend".into(),
        to: "frontend".into(),
        ..self_msg.clone()
    };
    assert!(seat_matches_message(&seat, &frontend_msg, &custom_holders));

    // Empty seat.teams must NOT wildcard-receive broadcasts from unrelated topics.
    let empty_seat = SeatRecord {
        teams: Vec::new(),
        ..seat
    };
    let unrelated_broadcast = WireMessage {
        team: "backend".into(),
        from: "worker-b".into(),
        to: "all".into(),
        ..self_msg.clone()
    };
    assert!(!seat_matches_message(&empty_seat, &unrelated_broadcast, &holders));

    let general_broadcast = WireMessage {
        team: "general".into(),
        ..unrelated_broadcast.clone()
    };
    assert!(seat_matches_message(&empty_seat, &general_broadcast, &holders));

    let mut sub_holders = HashMap::new();
    sub_holders.insert("backend-exp".to_string(), "antigravity-11111111".to_string());
    assert!(seat_matches_message(&empty_seat, &unrelated_broadcast, &sub_holders));
}
