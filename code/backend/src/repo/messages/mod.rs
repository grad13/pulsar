//! Message send, deduplication, poll, history, and mirror checkpoint repository.

mod codec;
mod mirror_checkpoint;
mod query;
mod send;

pub use codec::decode_message_row;
pub use mirror_checkpoint::{mark_mirrored, pending_mirror_messages, MirrorItem};
pub use query::{history_messages, poll_messages};
pub use send::{send_message, SendRequest};

use pulsar_core::types::ApiErrorEnvelope;
use serde_json::Value;

pub const MAX_BLOB_BYTES: usize = 1_048_576;
pub const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;

/// Builds a `(status, error envelope)` reply.
fn error_reply(status: u16, code: &str, message: &str) -> (u16, Value) {
    (
        status,
        serde_json::to_value(ApiErrorEnvelope::new(code, message)).unwrap(),
    )
}
