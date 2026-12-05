//! Shared Pulsar topic, role, sub-topic, and identifier policy.

use crate::topics::topic_catalog;
use chrono::Utc;
use regex::Regex;
use std::sync::LazyLock;
use thiserror::Error;
use uuid::Uuid;

pub const PROTOCOL_V1: i64 = 1;
pub const PROTOCOL_V2: i64 = 2;

pub fn disabled_topic_name() -> &'static str {
    &topic_catalog().disabled_topic
}

pub fn is_disabled_topic(team: &str) -> bool {
    let disabled = disabled_topic_name();
    !disabled.is_empty() && team == disabled
}

pub fn allowed_teams() -> &'static [String] {
    &topic_catalog().allowed_teams
}

pub fn official_roles() -> &'static [String] {
    &topic_catalog().official_roles
}

pub const PROVER_ROLE_GUIDANCE: &str =
    "[Pulsar worker] Coordinate interface alignment, ownership/dependency negotiation, and shared blockers here. \
     Keep heavy artifacts and detailed logs in your project workspace.";

pub const FIXED_ROLE_GUIDANCE: &str =
    "[Pulsar role guide] When another agent contacts your role, ALWAYS follow the 3-step flow \
     to avoid leaving the sender blocked in silence: \
     (1) BEFORE starting any coding/investigation/tests, reply immediately to acknowledge & share your plan, \
     (2) do the work, \
     (3) reply again once completed with the result.";

static LEGACY_VERSIONED_TEAM_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^([a-z][a-z0-9-]*)-v([0-9]+)(?:-([0-9]+))?$").unwrap());
static CUSTOM_ROLE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9-]{1,31}$").unwrap());
static SEMVER_SUB_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^v([0-9]+)\.([0-9]+)\.([0-9]+)$").unwrap());
static EXP_SUB_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^exp:[A-Za-z0-9_-]+$").unwrap());
static INVALID_SUBTOPIC_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"[\s/\\"\[\]\x00-\x1f\x7f]"#).unwrap());
static INVALID_NAME_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"[./\\"\[\]\x00-\x1f\x7f]"#).unwrap());
static CONTROL_CHARS_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[\x00-\x1f\x7f]").unwrap());

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct PolicyError {
    pub code: &'static str,
    pub message: String,
}

impl PolicyError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

pub fn is_official_role(role: &str) -> bool {
    topic_catalog().official_roles.iter().any(|r| r == role)
}

pub fn is_allowed_team(team: &str) -> bool {
    topic_catalog().allowed_teams.iter().any(|t| t == team)
}

pub fn is_versioned_topic(team: &str) -> bool {
    topic_catalog().versioned_topics.iter().any(|t| t == team)
}

pub fn is_subtopic_required_team(team: &str) -> bool {
    topic_catalog()
        .subtopic_required_teams
        .iter()
        .any(|t| t == team)
}

pub fn normalize_role_name(role: &str) -> String {
    if let Some(official) = topic_catalog()
        .official_roles
        .iter()
        .find(|r| r.eq_ignore_ascii_case(role))
    {
        official.clone()
    } else {
        role.to_string()
    }
}

pub fn expand_role_name(role: &str, agent: &str) -> String {
    let normalized = normalize_role_name(role);
    if normalized == "prover" {
        let trimmed = agent.trim().to_ascii_lowercase();
        if !trimmed.is_empty() {
            let tail = trimmed.rsplit('-').next().unwrap_or("");
            let suffix: String = tail
                .chars()
                .filter(|c| c.is_ascii_alphanumeric())
                .take(12)
                .collect();
            if !suffix.is_empty() {
                return format!("prover-{suffix}");
            }
        }
    }
    normalized
}

pub fn is_valid_role(role: &str) -> bool {
    if is_official_role(role) {
        return true;
    }
    CUSTOM_ROLE_RE.is_match(role)
        && !topic_catalog()
            .reserved_non_roles
            .iter()
            .any(|r| r == role)
}

pub fn validate_role_name(role: &str) -> Result<String, PolicyError> {
    let normalized = normalize_role_name(role);
    if !is_valid_role(&normalized) {
        let mut official: Vec<&str> = topic_catalog()
            .official_roles
            .iter()
            .map(String::as_str)
            .collect();
        official.sort_unstable();
        return Err(PolicyError::new(
            "invalid-role",
            format!(
                "invalid role '{normalized}' (official: {}; custom: lowercase slug [a-z][a-z0-9-]{{1,31}})",
                official.join(", ")
            ),
        ));
    }
    Ok(normalized)
}

pub fn is_role_address(team: &str, recipient: &str) -> bool {
    is_official_role(team) && (recipient == team || recipient == format!("role:{team}"))
}

/// Returns the team topic a role should automatically subscribe to (including `<official>-*` sub-roles).
pub fn role_subscription_topic(role: &str) -> Option<&'static str> {
    if let Some(official) = topic_catalog().official_roles.iter().find(|r| r.as_str() == role) {
        return Some(official.as_str());
    }
    if role == "prover" || role.starts_with("prover-") {
        return Some("prover");
    }
    topic_catalog()
        .official_roles
        .iter()
        .map(String::as_str)
        .find(|official| {
            role.starts_with(official) && role.as_bytes().get(official.len()) == Some(&b'-')
        })
}

pub fn role_claim_guidance(role: &str) -> &'static str {
    if role == "prover" || role.starts_with("prover-") {
        PROVER_ROLE_GUIDANCE
    } else if is_official_role(role) || role == "fix" || role.starts_with("fix-") {
        FIXED_ROLE_GUIDANCE
    } else {
        ""
    }
}

pub fn legacy_team_replacement(team: &str) -> Option<(String, String)> {
    let caps = LEGACY_VERSIONED_TEAM_RE.captures(team)?;
    let parent = caps.get(1)?.as_str();
    if !is_versioned_topic(parent) {
        return None;
    }
    let major = caps.get(2)?.as_str();
    let minor = caps.get(3).map(|m| m.as_str()).unwrap_or("0");
    Some((parent.to_string(), format!("v{major}.{minor}.0")))
}

pub fn validate_team(team: &str) -> Result<(), PolicyError> {
    if is_disabled_topic(team) {
        return Err(PolicyError::new(
            "invalid-team",
            format!("topic '{team}' is retired and disabled by policy"),
        ));
    }
    if let Some((parent, sub)) = legacy_team_replacement(team) {
        return Err(PolicyError::new(
            "legacy-team-deprecated",
            format!(
                "team '{team}' is retired; use parent topic '{parent}' with '--sub {sub}' instead \
                 (allowed: {})",
                allowed_teams().join(", ")
            ),
        ));
    }
    if !is_allowed_team(team) {
        return Err(PolicyError::new(
            "invalid-team",
            format!(
                "team '{team}' is not allowed by Pulsar policy (allowed: {})",
                allowed_teams().join(", ")
            ),
        ));
    }
    Ok(())
}

const MAX_IDENTIFIER_LEN: usize = 128;

/// Shared identifier shape check: bounded length, no leading '-', not `.`/`..`, no forbidden chars.
fn is_safe_identifier(value: &str, forbidden_chars: &Regex) -> bool {
    if value.is_empty() || value.len() > MAX_IDENTIFIER_LEN {
        return false;
    }
    if value.starts_with('-') || value == "." || value == ".." {
        return false;
    }
    !forbidden_chars.is_match(value)
}

pub fn valid_name(name: &str) -> bool {
    is_safe_identifier(name, &INVALID_NAME_RE)
}

pub fn valid_subtopic(sub_topic: &str) -> bool {
    is_safe_identifier(sub_topic, &INVALID_SUBTOPIC_RE)
}

pub fn validate_subtopic_syntax(sub_topic: &str) -> Result<String, PolicyError> {
    let trimmed = sub_topic.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if !valid_subtopic(trimmed) {
        return Err(PolicyError::new(
            "invalid-subtopic",
            format!(
                "invalid sub-topic '{trimmed}' (no spaces, slashes, quotes, brackets, or leading '-'; e.g. task-469 or v1.0.28)"
            ),
        ));
    }
    Ok(trimmed.to_string())
}

pub fn parse_semver_subtopic(sub_topic: &str) -> Option<(u64, u64, u64)> {
    let caps = SEMVER_SUB_RE.captures(sub_topic)?;
    Some((
        caps.get(1)?.as_str().parse().ok()?,
        caps.get(2)?.as_str().parse().ok()?,
        caps.get(3)?.as_str().parse().ok()?,
    ))
}

pub fn subtopic_format_error(team: &str, sub_topic: &str) -> Option<PolicyError> {
    let (matches_format, expected_format) = if is_versioned_topic(team) {
        (SEMVER_SUB_RE.is_match(sub_topic), "vX.Y.Z (e.g. v1.0.0)")
    } else if team == "experiment" {
        (EXP_SUB_RE.is_match(sub_topic), "exp:<ID> (e.g. exp:45)")
    } else {
        return None;
    };
    if matches_format {
        None
    } else {
        Some(PolicyError::new(
            "invalid-subtopic-format",
            format!("Invalid sub-topic '{sub_topic}' for '{team}' (expected format: {expected_format})"),
        ))
    }
}

pub fn version_check_hint(_team: &str) -> &'static str {
    "Check the actual version first (e.g. `pulsar sub list <topic>`)"
}

pub fn require_version_subtopic(
    team: &str,
    sub_topic: &str,
    command_label: &str,
) -> Result<(), PolicyError> {
    if !is_versioned_topic(team) {
        return Ok(());
    }
    let version = sub_topic.trim();
    let hint = version_check_hint(team);
    if version.is_empty() {
        return Err(PolicyError::new(
            "subtopic-required",
            format!(
                "version (--sub vX.Y.Z) is now mandatory for '{team}'. {hint}, then retry: \
                 `pulsar {command_label} {team} --sub vX.Y.Z` \
                 (if that version does not exist yet on Pulsar, create it with `pulsar sub create {team} vX.Y.Z`)."
            ),
        ));
    }
    if !SEMVER_SUB_RE.is_match(version) {
        return Err(PolicyError::new(
            "invalid-subtopic-format",
            format!("invalid version '{version}' for '{team}' (expected vX.Y.Z). {hint}, then retry with `--sub vX.Y.Z`."),
        ));
    }
    Ok(())
}

pub fn sanitize_label(label: &str) -> String {
    let cleaned = CONTROL_CHARS_RE.replace_all(label, "");
    if cleaned.is_empty() {
        "?".to_string()
    } else {
        cleaned.into_owned()
    }
}

pub fn now_utc() -> String {
    Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()
}

pub fn uuid_v7() -> String {
    Uuid::now_v7().to_string()
}

#[cfg(test)]
mod tests {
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
    fn uuid_v7_format() {
        let id = uuid_v7();
        assert_eq!(id.len(), 36);
        assert_eq!(&id[14..15], "7");
        let role = &official_roles()[0];
        assert_eq!(role_subscription_topic(role), Some(role.as_str()));
        assert_eq!(role_subscription_topic(&format!("{role}-exp")), Some(role.as_str()));
        assert_eq!(role_subscription_topic("prover-abc"), Some("prover"));
        assert_eq!(role_subscription_topic("fix-foo"), None);
    }
}
