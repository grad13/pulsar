//! Team, presence, and sub-topic persistence for `pulsar-hub`.

mod posting_policy;
mod presence;
mod registry;
mod subtopics;

pub use posting_policy::posting_subtopic_error;
pub use presence::{
    active_recipients, looks_like_seat_id, recipient_known, remove_presence,
    stale_seat_recipient_error, touch_presence,
};
pub use registry::{ensure_team, ensure_team_in_tx, list_teams, resolve_team, TeamRow};
pub use subtopics::{
    create_subtopic_on_demand, get_subtopic, list_subtopics, record_message_activity,
    upsert_subtopic,
};
