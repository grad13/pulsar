//! Agent identity resolution and CWD topic inference.

use crate::policy::is_official_role;
use regex::Regex;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::env;
use std::path::Path;
use std::sync::LazyLock;

static UUID7_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[0-9a-f]{8}-?[0-9a-f]{4}-?7[0-9a-f]{3}-?[0-9a-f]{4}-?[0-9a-f]{12}$").unwrap()
});

const AUTO_IDENTITY_ENVS: &[(&str, &str)] = &[
    ("ANTIGRAVITY_CONVERSATION_ID", "antigravity"),
    ("CODEX_THREAD_ID", "codex"),
    ("CLAUDE_SESSION_ID", "claude"),
    ("CLAUDE_CODE_SESSION_ID", "claude"),
];

/// Compute the 8-character thread token matching Python Pulsar's invariant:
/// - Canonical UUIDv7 (version nibble 7) -> first 8 lowercase hex chars of SHA-256 over the canonical lowercase string.
/// - All other IDs -> first 8 lowercase ASCII alphanumeric chars.
pub fn short_thread_token(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let canonical = trimmed.to_ascii_lowercase();
    if UUID7_RE.is_match(&canonical) {
        let digest = Sha256::digest(canonical.as_bytes());
        return hex::encode(digest)[..8].to_string();
    }
    trimmed
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_lowercase())
        .take(8)
        .collect()
}

/// Returns true if `name` is a valid send-only tool actor (`tool:<slug>`, e.g. `tool:colab-runner`).
pub fn is_tool_identity(name: &str) -> bool {
    let Some(suffix) = name.strip_prefix("tool:") else {
        return false;
    };
    !suffix.is_empty()
        && suffix.len() <= 32
        && suffix.as_bytes()[0].is_ascii_alphanumeric()
        && suffix
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.'))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveIdentity {
    pub agent: String,
    pub base_agent: String,
    pub automatic: bool,
    pub inbox_recipients: Vec<String>,
}

/// Resolve effective agent identity from environment variables and configured base agent.
pub fn resolve_identity_with_env<F>(
    base_agent: &str,
    claude_session_id: &str,
    mut get_env: F,
) -> (String, bool)
where
    F: FnMut(&str) -> Option<String>,
{
    if let Some(explicit) = get_env("PULSAR_AGENT") {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            return (trimmed.to_string(), false);
        }
    }

    let auto_enabled = get_env("PULSAR_AUTO_IDENTITY").as_deref() != Some("0");
    if auto_enabled {
        let explicit_claude_token = short_thread_token(claude_session_id);
        if !explicit_claude_token.is_empty() {
            return (format!("claude-{explicit_claude_token}"), true);
        }
        for &(env_var, prefix) in AUTO_IDENTITY_ENVS {
            let candidate = get_env(env_var).unwrap_or_default();
            let token = short_thread_token(&candidate);
            if !token.is_empty() {
                return (format!("{prefix}-{token}"), true);
            }
        }

        let is_claude = get_env("CLAUDECODE")
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false);

        if let Some(iterm) = get_env("ITERM_SESSION_ID") {
            let trimmed = iterm.trim();
            if !trimmed.is_empty() {
                let tail = trimmed.split_once(':').map(|(_, rhs)| rhs).unwrap_or(trimmed);
                let token = short_thread_token(tail);
                if !token.is_empty() {
                    let prefix = if is_claude { "claude" } else { "iterm" };
                    return (format!("{prefix}-{token}"), true);
                }
            }
        }

        if let Some(pane) = get_env("TMUX_PANE") {
            let token = short_thread_token(&pane);
            if !token.is_empty() {
                let prefix = if is_claude { "claude" } else { "tmux" };
                return (format!("{prefix}-p{token}"), true);
            }
        }
    }

    (base_agent.to_string(), false)
}

pub fn resolve_effective_identity(base_agent: &str, claude_session_id: &str) -> EffectiveIdentity {
    let (agent, automatic) =
        resolve_identity_with_env(base_agent, claude_session_id, |k| env::var(k).ok());
    build_effective_identity(base_agent, agent, automatic)
}

pub fn build_effective_identity(
    base_agent: &str,
    agent: String,
    automatic: bool,
) -> EffectiveIdentity {
    let mut seen = HashSet::new();
    let mut recipients = Vec::new();
    let candidates: Vec<String> = if automatic {
        vec![agent.clone(), base_agent.to_string(), "all".to_string()]
    } else {
        vec![agent.clone(), "all".to_string()]
    };
    for recipient in candidates {
        if !recipient.is_empty() && seen.insert(recipient.clone()) {
            recipients.push(recipient);
        }
    }
    EffectiveIdentity {
        agent,
        base_agent: base_agent.to_string(),
        automatic,
        inbox_recipients: recipients,
    }
}

/// Infer owned Pulsar official topic(s) from path components (e.g. `00-pulsar` -> `pulsar`).
pub fn infer_topics_from_cwd(cwd: &Path) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut topics = Vec::new();
    for component in cwd.components() {
        let dir_name = component.as_os_str().to_string_lossy().to_ascii_lowercase();
        let tail = dir_name.rsplit('-').next().unwrap_or("");
        if is_official_role(tail) && seen.insert(tail.to_string()) {
            topics.push(tail.to_string());
        }
    }
    topics
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn uuid7_uses_sha256_prefix() {
        let id = "01950000-0000-7000-8000-000000000001";
        let token = short_thread_token(id);
        assert_eq!(token.len(), 8);
        assert_ne!(token, "01950000"); // Must NOT use timestamp prefix
    }

    #[test]
    fn non_uuid7_uses_alnum_prefix() {
        let id = "25734b7d-1cc5-4294-a36c-95d0d2374aac";
        assert_eq!(short_thread_token(id), "25734b7d");
    }

    #[test]
    fn precedence_explicit_over_auto() {
        let mut envs = HashMap::new();
        envs.insert("PULSAR_AGENT", "custom-agent");
        envs.insert("ANTIGRAVITY_CONVERSATION_ID", "25734b7d-1cc5-4294-a36c-95d0d2374aac");
        let (agent, auto) = resolve_identity_with_env("base", "", |k| envs.get(k).map(|s| s.to_string()));
        assert_eq!(agent, "custom-agent");
        assert!(!auto);
    }

    #[test]
    fn infers_topics_from_project_path() {
        let role = crate::policy::official_roles()[0].as_str();
        let path = format!("/Users/t/Workspace/00-{role}");
        let topics = infer_topics_from_cwd(Path::new(&path));
        assert_eq!(topics, vec![role]);
    }

    #[test]
    fn explicit_claude_session_id_overrides_inherited_antigravity_env() {
        let mut envs = HashMap::new();
        envs.insert("ANTIGRAVITY_CONVERSATION_ID", "79d6f253-ece3-4b54-9a2a-7faf8fb6a806");
        let (agent, auto) = resolve_identity_with_env(
            "antigravity",
            "cc112233-4455-6677-8899-aabbccddeeff",
            |k| envs.get(k).map(|s| s.to_string()),
        );
        assert_eq!(agent, "claude-cc112233");
        assert!(auto);
    }

    #[test]
    fn validates_send_only_tool_identities() {
        assert!(is_tool_identity("tool:colab-runner"));
        assert!(is_tool_identity("tool:disk_monitor.1"));
        assert!(!is_tool_identity("tool:"));
        assert!(!is_tool_identity("tool:-bad"));
        assert!(!is_tool_identity("tool:BadUpper"));
        assert!(!is_tool_identity("colab-runner"));
    }
}
