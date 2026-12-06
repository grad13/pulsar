//! `pulsar seat` CLI subcommands: register, list, remove, and push probe.

use anyhow::{bail, Result};
use pulsar_core::identity::{infer_topics_from_cwd, resolve_effective_identity};
use pulsar_core::state_db::{SeatRecord, StateDb};
use pulsar_core::types::SeatKind;
use std::env;

use super::liveness::seat_is_alive;
use super::push::{push_to_seat, PushOutcome};
use super::registration::now_epoch;

pub fn cmd_seat_register(
    name: Option<String>,
    kind_str: &str,
    target: String,
    teams: Vec<String>,
) -> Result<()> {
    let Some(kind) = SeatKind::parse(kind_str) else {
        bail!("invalid seat kind '{kind_str}' (expected: agy, claude, codex)");
    };
    let mut db = StateDb::open_default()?;
    let cfg_agent = db
        .load_config()?
        .map(|c| c.agent)
        .unwrap_or_else(|| "agent".to_string());
    let identity = resolve_effective_identity(&cfg_agent, "");
    let seat_name = name.unwrap_or(identity.agent);
    let cwd = env::current_dir()
        .ok()
        .map(|p| p.to_string_lossy().into_owned());
    let seat_teams = if teams.is_empty() {
        match env::current_dir() {
            Ok(cwd_path) => infer_topics_from_cwd(&cwd_path),
            Err(_) => teams,
        }
    } else {
        teams
    };

    let seat = SeatRecord {
        name: seat_name.clone(),
        kind,
        target: target.clone(),
        updated_at: now_epoch(),
        cwd,
        is_auto: false,
        teams: seat_teams,
        session_id: env::var("CLAUDE_SESSION_ID")
            .or_else(|_| env::var("CLAUDE_CODE_SESSION_ID"))
            .ok(),
        claude_config_dir: env::var("CLAUDE_CONFIG_DIR").ok(),
        messaging_token: env::var("CLAUDE_CODE_MESSAGING_TOKEN").ok(),
        pid: Some(std::process::id() as i64),
        codex_home: env::var("CODEX_HOME").ok(),
    };
    db.upsert_seat(&seat)?;
    println!("Registered seat '{seat_name}' (kind={kind}, target={target})");
    Ok(())
}

pub fn cmd_seat_list() -> Result<()> {
    let db = StateDb::open_default()?;
    let seats = db.list_seats()?;
    if seats.is_empty() {
        println!("(no registered seats)");
        return Ok(());
    }
    for seat in seats {
        let alive = seat_is_alive(&db, &seat);
        let teams = if seat.teams.is_empty() {
            "-".to_string()
        } else {
            seat.teams.join(",")
        };
        println!(
            "{} kind={} alive={} topics={} target={}",
            seat.name, seat.kind, alive, teams, seat.target
        );
    }
    Ok(())
}

pub fn cmd_seat_remove(name: &str) -> Result<()> {
    let mut db = StateDb::open_default()?;
    if db.remove_seat(name)? {
        println!("Removed seat '{name}'");
    } else {
        println!("Seat '{name}' not found");
    }
    Ok(())
}

pub fn cmd_seat_test(name: &str, message: Option<String>) -> Result<()> {
    let db = StateDb::open_default()?;
    let seats = db.list_seats()?;
    let Some(seat) = seats.into_iter().find(|s| s.name == name) else {
        bail!("seat '{name}' not found in local seats");
    };
    let alive = seat_is_alive(&db, &seat);
    let nudge = message.unwrap_or_else(|| {
        format!(
            "[Pulsar] [probe] pulsar-doctor -> {}: native push probe at {}",
            seat.name,
            pulsar_core::policy::now_utc()
        )
    });
    let outcome = push_to_seat(&db, &seat, &nudge);
    println!(
        "seat={} kind={} alive={} outcome={:?}",
        seat.name, seat.kind, alive, outcome
    );
    match outcome {
        PushOutcome::Delivered(_) => Ok(()),
        PushOutcome::Unaddressable(reason) => bail!("unaddressable: {reason}"),
        PushOutcome::Failed(e) => bail!("failed: {e}"),
    }
}
