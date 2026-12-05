//! Strongly-typed domain models and wire/protocol types for Pulsar.

use serde::{Deserialize, Serialize};
use std::fmt;

/// Hub/Relay authoritative sequence number per team.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServerSeq(pub i64);

impl fmt::Display for ServerSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SeatKind {
    Agy,
    Claude,
    Codex,
}

impl SeatKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            SeatKind::Agy => "agy",
            SeatKind::Claude => "claude",
            SeatKind::Codex => "codex",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "agy" => Some(SeatKind::Agy),
            "claude" => Some(SeatKind::Claude),
            "codex" => Some(SeatKind::Codex),
            _ => None,
        }
    }
}

impl fmt::Display for SeatKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CursorBucket {
    Cursors,
    DirectCursors,
    TakeCursors,
}

impl CursorBucket {
    pub fn as_str(&self) -> &'static str {
        match self {
            CursorBucket::Cursors => "cursors",
            CursorBucket::DirectCursors => "direct_cursors",
            CursorBucket::TakeCursors => "take_cursors",
        }
    }
}

/// Wire/API message envelope shared between CLI, Hub, and SSE stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireMessage {
    pub seq: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub wire_id: String,
    pub team: String,
    pub from: String,
    pub to: String,
    pub at: String,
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub_topic: Option<String>,
}

/// Payload sent to `POST /v2/send` or stored in `local_messages` / `outbox`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SendPayload {
    pub team: String,
    pub from: String,
    pub base_agent: String,
    pub to: String,
    pub body: String,
    pub wire_id: String,
    pub at: String,
    #[serde(default = "default_true")]
    pub create_if_missing: bool,
    #[serde(default)]
    pub force: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sub_topic: Option<String>,
}

fn default_true() -> bool {
    true
}

/// Role status entry returned by `GET /v2/roles`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleRecord {
    pub role: String,
    #[serde(default)]
    pub official: bool,
    #[serde(default)]
    pub holder: String,
    #[serde(default)]
    pub holder_base_agent: String,
    #[serde(default)]
    pub generation: i64,
    #[serde(default)]
    pub claimed_at: String,
    #[serde(default)]
    pub expires_at: String,
    #[serde(default)]
    pub delivered_seq: i64,
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub stocked: i64,
}

/// Sub-topic metadata returned by `GET /v2/subtopics`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubtopicRecord {
    pub team: String,
    pub sub_topic: String,
    pub status: String,
    pub is_latest: bool,
    pub created_at: String,
    pub updated_at: String,
}

/// Team summary returned by `GET /v2/teams`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamRecord {
    pub team_id: String,
    pub team_name: String,
    pub current_seq: i64,
    pub registered_at: String,
}

/// Standard v2 error envelope `{"error": {"code": ..., "message": ...}}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorBody {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApiErrorEnvelope {
    pub error: ApiErrorBody,
}

impl ApiErrorEnvelope {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error: ApiErrorBody {
                code: code.into(),
                message: message.into(),
                latest: None,
                active: None,
            },
        }
    }
}
