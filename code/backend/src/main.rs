//! Binary entrypoint for `pulsar-hub`.

use anyhow::Result;
use clap::Parser;
use pulsar_hub::db::HubDb;
use pulsar_hub::mirror::run_mirror_worker;
use pulsar_hub::routes::{build_router, HubState};
use pulsar_hub::sse::SseBroker;
use std::env;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::sync::Notify;

#[derive(Debug, Parser)]
#[command(name = "pulsar-hub", version = pulsar_core::VERSION)]
struct Args {
    #[arg(long, default_value = "127.0.0.1")]
    host: String,
    #[arg(long, default_value_t = 8765)]
    port: u16,
    #[arg(long)]
    db: Option<PathBuf>,
    #[arg(long)]
    token: Option<String>,
    #[arg(long)]
    mirror_endpoint: Option<String>,
    #[arg(long, default_value_t = 60)]
    mirror_interval: u64,
    #[arg(long)]
    mirror_skipped: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let db_path = args
        .db
        .or_else(|| env::var("PULSAR_HUB_DB").ok().filter(|s| !s.is_empty()).map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("pulsar-hub.sqlite"));
    let token = args
        .token
        .or_else(|| env::var("PULSAR_HUB_TOKEN").ok().filter(|s| !s.is_empty()));
    let mirror_endpoint = args
        .mirror_endpoint
        .or_else(|| env::var("PULSAR_MIRROR_ENDPOINT").ok().filter(|s| !s.is_empty()));
    let mirror_skipped = args
        .mirror_skipped
        .or_else(|| env::var("PULSAR_MIRROR_SKIPPED").ok().filter(|s| !s.is_empty()).map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("mirror-skipped.jsonl"));

    let db = Arc::new(Mutex::new(HubDb::open(&db_path)?));
    let mirror_wake = Arc::new(Notify::new());

    if let Some(endpoint) = mirror_endpoint.filter(|s| !s.trim().is_empty()) {
        let db_clone = db.clone();
        let wake_clone = mirror_wake.clone();
        let interval = args.mirror_interval;
        tokio::spawn(async move {
            run_mirror_worker(db_clone, endpoint, wake_clone, interval, mirror_skipped).await;
        });
    }

    let state = HubState {
        token,
        db,
        broker: SseBroker::new(),
        mirror_wake,
    };
    let app = build_router(state);
    let addr = format!("{}:{}", args.host, args.port);
    let listener = TcpListener::bind(&addr).await?;
    eprintln!("pulsar-hub v{} listening on http://{}", pulsar_core::VERSION, addr);
    axum::serve(listener, app).await?;
    Ok(())
}
