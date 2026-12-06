use super::*;

#[test]
fn validates_roles_and_normalizes_official_case() {
    let role = &official_roles()[0];
    assert_eq!(validate_role_name(&role.to_ascii_uppercase()).unwrap(), *role);
    assert_eq!(validate_role_name(role).unwrap(), *role);
    assert_eq!(validate_role_name("prover-abc123").unwrap(), "prover-abc123");
    assert!(validate_role_name("all").is_err());
    assert!(validate_role_name("general").is_err());
    assert!(validate_role_name("BadRole").is_err());
}

#[test]
fn expands_prover_role() {
    assert_eq!(
        expand_role_name("prover", "antigravity-25734b7d"),
        "prover-25734b7d"
    );
    assert_eq!(expand_role_name("ops", "antigravity-25734b7d"), "ops");
}

#[test]
fn validates_teams_and_legacy_rejection() {
    let topic = &allowed_teams()[0];
    let versioned = &topic_catalog().versioned_topics[0];
    assert!(validate_team(topic).is_ok());
    assert_eq!(validate_team("nonexistent-xyz").unwrap_err().code, "invalid-team");
    assert_eq!(
        validate_team(&format!("{versioned}-v1-1")).unwrap_err().code,
        "legacy-team-deprecated"
    );
}

#[test]
fn validates_subtopics_and_semver() {
    assert_eq!(parse_semver_subtopic("v1.2.34"), Some((1, 2, 34)));
    assert_eq!(parse_semver_subtopic("v1.2"), None);
    let versioned = &topic_catalog().versioned_topics[0];
    assert!(subtopic_format_error(versioned, "v0.3.17").is_none());
    assert!(subtopic_format_error(versioned, "bad").is_some());
    assert!(subtopic_format_error("experiment", "exp:45").is_none());
    assert!(subtopic_format_error("experiment", "45").is_some());
    assert!(validate_subtopic_syntax("-bad").is_err());
    assert!(validate_subtopic_syntax("a/b").is_err());
}

#[test]
fn unified_role_routing_and_canonical_recipient() {
    let id = uuid_v7();
    assert_eq!(id.len(), 36);
    assert_eq!(&id[14..15], "7");
    let role = &official_roles()[0];
    assert_eq!(role_subscription_topic(role), Some(role.as_str()));
    assert_eq!(role_subscription_topic(&format!("{role}-exp")), Some(role.as_str()));
    assert_eq!(role_subscription_topic("prover-abc"), Some("prover"));
    assert_eq!(role_subscription_topic("plutino"), Some("general"));
    assert_eq!(role_subscription_topic("fix-foo"), Some("general"));
    assert_eq!(role_subscription_topic("antigravity-a6bb69db"), None);
    assert_eq!(canonical_role_recipient("plutino"), Some("plutino"));
    assert_eq!(canonical_role_recipient("role:plutino"), Some("plutino"));
    assert_eq!(canonical_role_recipient("antigravity-a6bb69db"), None);
    assert_eq!(canonical_role_recipient("all"), None);
}
