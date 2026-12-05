//! Team-name guards shared by route handlers.

use super::error::ApiErr;
use pulsar_core::policy::{is_disabled_topic, legacy_team_replacement};

/// Rejects any topic explicitly disabled in `topics.json`.
pub(super) fn check_scope(team: &str) -> Result<(), ApiErr> {
    if is_disabled_topic(team) {
        return Err(ApiErr::bad(
            "invalid-team",
            format!("Topic '{team}' is retired and disabled by policy."),
        ));
    }
    Ok(())
}

/// Rejects retired team names that were folded into a topic's sub-topic.
pub(super) fn check_legacy(team: &str) -> Result<(), ApiErr> {
    if let Some((parent, sub)) = legacy_team_replacement(team) {
        return Err(ApiErr::bad(
            "legacy-team-deprecated",
            format!("Team '{team}' is retired; use topic '{parent}' with sub_topic '{sub}' instead"),
        ));
    }
    Ok(())
}
