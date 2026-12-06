//! `pulsar watch` entry point: owner lock, background tick task, and SSE/poll reconnect loop.

use super::maintenance::{flush_outbox_tick, replay_recovered_agy_seats, run_maintenance_tick};
use super::stream::{run_fallback_poll, run_sse_session};
use crate::client::{require_config, RelayClient};
use anyhow::{bail, Result};
use pulsar_core::state_db::StateDb;
use pulsar_core::watch_store::WatchStore;
use reqwest::Client;
use std::time::Duration;

pub async fn cmd_watch() -> Result<()> {
    let db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    drop(db);

    let my_pid = std::process::id() as i64;
    let mut watch_store = WatchStore::open_default()?;
    let Some(owner_generation) = watch_store.acquire_owner(pulsar_core::VERSION, my_pid, "")? else {
        bail!("another pulsar watcher instance is already running");
    };
    eprintln!(
        "{} pulsar watch v{} acquired owner (pid={my_pid}, gen={owner_generation})",
        chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
        pulsar_core::VERSION
    );

    let cfg_bg = cfg.clone();
    let bg_task = tokio::spawn(async move {
        let Ok(client) = RelayClient::from_config(&cfg_bg) else {
            return;
        };
        let mut tick = 0u64;
        loop {
            let _ = flush_outbox_tick(&client).await;
            let _ = replay_recovered_agy_seats(&client).await;
            if tick % 6 == 0 {
                let _ = run_maintenance_tick(&client).await;
            }
            tick += 1;
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });

    let http = Client::builder().build()?;
    let relay_client = RelayClient::from_config(&cfg)?;
    let mut backoff_sec = 1u64;
    loop {
        match run_sse_session(&http, &cfg, &mut watch_store).await {
            Ok(()) => backoff_sec = 1,
            Err(e) => {
                eprintln!(
                    "{} pulsar watch SSE disconnected (fallback poll, retry in {backoff_sec}s): {e}",
                    chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ")
                );
                // Fallback HTTP poll across primary + fallback endpoints (e.g. remote HTTP relay)
                let _ = run_fallback_poll(&relay_client, &mut watch_store).await;
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(backoff_sec)) => {}
                    _ = tokio::signal::ctrl_c() => break,
                }
                backoff_sec = (backoff_sec * 2).min(30);
                continue;
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            _ = tokio::signal::ctrl_c() => break,
        }
    }

    bg_task.abort();
    let _ = watch_store.release_owner(owner_generation, my_pid);
    Ok(())
}
