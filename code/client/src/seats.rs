//! Local seat registry, liveness checks, and native push drivers (Antigravity / Claude / Codex).

mod claude_push;
mod commands;
mod external_push;
mod liveness;
mod nudge;
mod push;
mod registration;

#[cfg(test)]
mod tests;

pub use commands::{cmd_seat_list, cmd_seat_register, cmd_seat_remove, cmd_seat_test};
pub use external_push::{
    diagnose_external_push_driver, external_push_configured, external_push_role, push_to_external,
};
pub use liveness::{local_holder_is_dead, seat_is_alive};
pub use nudge::{display_agent_name, format_nudge_with_roles};
pub use push::{diagnose_agy_push_driver, push_to_seat, resolve_agy_session_from_ls, PushOutcome};
pub use registration::{auto_register_seat, ensure_current_seat, ensure_seat_topic};
