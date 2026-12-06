//! Fast (<5ms) lifecycle hooks (Antigravity, Claude Code, SessionStart) and idempotent installers.

mod doctor;
mod install;
mod poll;
mod runtime;
mod session_start;
mod util;

pub use doctor::cmd_hook_doctor;
pub use install::{cmd_hook_init_project, cmd_hook_install};
pub use runtime::{cmd_hook_agy, cmd_hook_agy_sidecar, cmd_hook_claude};
pub use session_start::cmd_hook_session_start;
