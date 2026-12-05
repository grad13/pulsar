//! Whether a message may be posted to `team/sub_topic`, with actionable error hints.

use super::subtopics::{get_subtopic, list_subtopics};
use anyhow::Result;
use pulsar_core::policy::{
    is_subtopic_required_team, is_versioned_topic, subtopic_format_error, version_check_hint,
};
use pulsar_core::types::{ApiErrorBody, ApiErrorEnvelope, SubtopicRecord};
use rusqlite::Connection;

const ACTIVE_PREVIEW_COUNT: usize = 10;

type PostingError = (u16, ApiErrorEnvelope);

fn latest_of(active_subs: &[SubtopicRecord]) -> Option<&str> {
    active_subs.iter().find(|s| s.is_latest).map(|s| s.sub_topic.as_str())
}

pub fn posting_subtopic_error(
    conn: &Connection,
    team_name: &str,
    sub_topic: &str,
) -> Result<Option<PostingError>> {
    if is_subtopic_required_team(team_name) && sub_topic.is_empty() {
        return missing_subtopic_error(conn, team_name).map(Some);
    }
    if sub_topic.is_empty() {
        return Ok(None);
    }
    if let Some(format_error) = subtopic_format_error(team_name, sub_topic) {
        return Ok(Some((400, ApiErrorEnvelope::new(format_error.code, format_error.message))));
    }
    match get_subtopic(conn, team_name, sub_topic)? {
        None if is_subtopic_required_team(team_name) => {
            let active_subs = list_subtopics(conn, team_name, false)?;
            let hint = match latest_of(&active_subs) {
                Some(latest) => format!("latest: {latest}"),
                None => "no latest set yet".to_string(),
            };
            Ok(Some((
                400,
                ApiErrorEnvelope::new(
                    "subtopic-not-found",
                    format!(
                        "Sub-topic '{team_name}/{sub_topic}' does not exist ({hint}). \
                         Create it with: pulsar sub create {team_name} {sub_topic}"
                    ),
                ),
            )))
        }
        Some(existing) if existing.status == "archived" => {
            let active_subs = list_subtopics(conn, team_name, false)?;
            let extra = match latest_of(&active_subs) {
                Some(latest) => format!(" (latest: {latest}; pass --force to post anyway)"),
                None => " (pass --force to post anyway)".to_string(),
            };
            Ok(Some((
                400,
                ApiErrorEnvelope::new(
                    "subtopic-archived",
                    format!("Sub-topic '{team_name}/{sub_topic}' is archived{extra}"),
                ),
            )))
        }
        _ => Ok(None),
    }
}

/// Error for a sub-topic-required team posted to without `--sub`.
fn missing_subtopic_error(conn: &Connection, team_name: &str) -> Result<PostingError> {
    if is_versioned_topic(team_name) {
        let hint = version_check_hint(team_name);
        return Ok((
            400,
            ApiErrorEnvelope::new(
                "subtopic-required",
                format!(
                    "Version (--sub vX.Y.Z) is now mandatory to participate in '{team_name}'. \
                     {hint}, then retry with `--sub vX.Y.Z` \
                     (if that version does not exist yet on Pulsar, run `pulsar sub create {team_name} vX.Y.Z`)."
                ),
            ),
        ));
    }
    let active_subs = list_subtopics(conn, team_name, false)?;
    let latest = latest_of(&active_subs).map(str::to_string);
    let names: Vec<String> = active_subs
        .iter()
        .take(ACTIVE_PREVIEW_COUNT)
        .map(|s| s.sub_topic.clone())
        .collect();
    let mut hint = match &latest {
        Some(latest) => format!("latest: {latest}"),
        None => "no latest set yet".to_string(),
    };
    if !names.is_empty() {
        hint.push_str(&format!("; active: {}", names.join(", ")));
    }
    let suggest = match &latest {
        Some(latest) => format!(" --sub {latest}"),
        None => " --sub <sub_topic>".to_string(),
    };
    Ok((
        400,
        ApiErrorEnvelope {
            error: ApiErrorBody {
                code: "subtopic-required".into(),
                message: format!("Topic '{team_name}' requires --sub ({hint}; retry with{suggest})"),
                latest,
                active: Some(names),
            },
        },
    ))
}
