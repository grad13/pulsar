//! JSON-backed topic and official-role catalog (`topics.json`).

use serde::Deserialize;
use std::path::PathBuf;
use std::sync::LazyLock;

const BUILTIN_TOPICS_JSON: &str = include_str!("../topics.json");

#[derive(Debug, Deserialize)]
struct RawTopicEntry {
    name: String,
    #[serde(default)]
    official_role: bool,
    #[serde(default)]
    subtopic: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawTopicConfig {
    topics: Vec<RawTopicEntry>,
    #[serde(default)]
    reserved_non_roles: Vec<String>,
    #[serde(default, alias = "station_only_topic")]
    disabled_topic: String,
}

#[derive(Debug, Clone)]
pub struct TopicCatalog {
    pub allowed_teams: Vec<String>,
    pub official_roles: Vec<String>,
    pub versioned_topics: Vec<String>,
    pub subtopic_required_teams: Vec<String>,
    pub reserved_non_roles: Vec<String>,
    pub disabled_topic: String,
}

impl TopicCatalog {
    pub fn from_json_str(raw: &str) -> Result<Self, serde_json::Error> {
        let cfg: RawTopicConfig = serde_json::from_str(raw)?;
        let mut allowed_teams = Vec::new();
        let mut official_roles = Vec::new();
        let mut versioned_topics = Vec::new();
        let mut subtopic_required_teams = Vec::new();

        for entry in cfg.topics {
            let name = entry.name.trim().to_ascii_lowercase();
            if name.is_empty() {
                continue;
            }
            if !allowed_teams.contains(&name) {
                allowed_teams.push(name.clone());
            }
            if entry.official_role && !official_roles.contains(&name) {
                official_roles.push(name.clone());
            }
            match entry.subtopic.as_deref().map(str::trim) {
                Some("versioned") => {
                    if !versioned_topics.contains(&name) {
                        versioned_topics.push(name.clone());
                    }
                    if !subtopic_required_teams.contains(&name) {
                        subtopic_required_teams.push(name.clone());
                    }
                }
                Some("experiment") | Some("required") => {
                    if !subtopic_required_teams.contains(&name) {
                        subtopic_required_teams.push(name.clone());
                    }
                }
                _ => {}
            }
        }

        Ok(Self {
            allowed_teams,
            official_roles,
            versioned_topics,
            subtopic_required_teams,
            reserved_non_roles: cfg
                .reserved_non_roles
                .into_iter()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty())
                .collect(),
            disabled_topic: cfg.disabled_topic.trim().to_ascii_lowercase(),
        })
    }
}

fn external_topics_path() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("PULSAR_TOPICS_FILE") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    let default_path = crate::state_db::expand_tilde("~/.config/pulsar/topics.json");
    if default_path.is_file() {
        return Some(default_path);
    }
    None
}

static CATALOG: LazyLock<TopicCatalog> = LazyLock::new(|| {
    if let Some(path) = external_topics_path() {
        let raw = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read topics config {}: {e}", path.display()));
        return TopicCatalog::from_json_str(&raw)
            .unwrap_or_else(|e| panic!("invalid topics JSON {}: {e}", path.display()));
    }
    TopicCatalog::from_json_str(BUILTIN_TOPICS_JSON)
        .expect("builtin code/core/topics.json must be valid JSON")
});

pub fn topic_catalog() -> &'static TopicCatalog {
    &CATALOG
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_topics_json_loads_expected_catalog() {
        let cat = TopicCatalog::from_json_str(BUILTIN_TOPICS_JSON).unwrap();
        assert!(cat.allowed_teams.iter().any(|t| t == "general"));
        assert!(cat.allowed_teams.iter().any(|t| t == "hello"));
        assert!(!cat.official_roles.is_empty());
        assert!(!cat.versioned_topics.is_empty());
        assert!(!cat.official_roles.iter().any(|r| r == "general"));
    }

    #[test]
    fn custom_topics_json_adds_new_topic_and_role() {
        let raw = r#"{
            "topics": [
                {"name": "apollo", "official_role": true, "subtopic": "versioned"}
            ],
            "reserved_non_roles": ["all"]
        }"#;
        let cat = TopicCatalog::from_json_str(raw).unwrap();
        assert_eq!(cat.allowed_teams, vec!["apollo"]);
        assert_eq!(cat.official_roles, vec!["apollo"]);
        assert_eq!(cat.versioned_topics, vec!["apollo"]);
        assert_eq!(cat.subtopic_required_teams, vec!["apollo"]);
    }
}
