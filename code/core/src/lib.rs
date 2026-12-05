//! Core domain types, policy, identity, protocol models, and SQLite WAL stores for Pulsar.

pub mod cli_dist;
pub mod identity;
pub mod policy;
pub mod state_db;
pub mod topics;
pub mod types;
pub mod watch_store;

pub const VERSION: &str = match option_env!("PULSAR_RELEASE_VERSION") {
    Some(v) => v,
    None => env!("CARGO_PKG_VERSION"),
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_non_empty() {
        assert!(!VERSION.is_empty());
    }
}
