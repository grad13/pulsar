//! Resident host push watcher (`cc.pulsar.watch`):
//! - `WatchStore` CAS owner lock (prevents split-brain)
//! - SSE stream consumer (`GET /v2/stream`) with automatic HTTP `/v2/poll` fallback on disconnect/non-SSE relays
//! - Periodic `outbox` auto-flush (5s) and maintenance (30s: roles_cache, dead-seat cleanup, degraded recovery, lease auto-renewal, WAL checkpoint)

mod command;
mod dispatch;
mod maintenance;
mod stream;

#[cfg(test)]
mod tests;

pub use command::cmd_watch;
