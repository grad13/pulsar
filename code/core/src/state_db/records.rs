//! Plain record types read from and written to the state database.

use crate::types::SeatKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    pub agent: String,
    pub endpoint: String,
    pub fallback_endpoints: Vec<String>,
    pub proxy: Option<String>,
    pub local_first: bool,
    pub teams: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatRecord {
    pub name: String,
    pub kind: SeatKind,
    pub target: String,
    pub updated_at: i64,
    pub cwd: Option<String>,
    pub is_auto: bool,
    pub teams: Vec<String>,
    pub session_id: Option<String>,
    pub claude_config_dir: Option<String>,
    pub messaging_token: Option<String>,
    pub pid: Option<i64>,
    pub codex_home: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgySessionCreds {
    pub conv_id: String,
    pub ls_address: String,
    pub csrf_token: Option<String>,
    pub updated_at: i64,
}
