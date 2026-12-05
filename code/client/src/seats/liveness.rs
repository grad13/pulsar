//! Seat liveness checks: Claude socket verification, AGY language-server probing, and holder death detection.

use anyhow::{bail, Result};
use pulsar_core::state_db::{SeatRecord, StateDb};
use pulsar_core::types::SeatKind;
use std::fs;
use std::net::{SocketAddr, TcpStream};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::Path;
use std::time::Duration;

use super::registration::now_epoch;

fn parse_local_ls_addr(addr: &str) -> Option<SocketAddr> {
    let stripped = addr
        .trim()
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .split('/')
        .next()?;
    let (host, port_s) = stripped.rsplit_once(':')?;
    let port: u16 = port_s.parse().ok()?;
    if matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]") {
        Some(SocketAddr::from(([127, 0, 0, 1], port)))
    } else {
        None
    }
}

pub fn verify_claude_socket(path: &Path) -> Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_symlink() {
        bail!("socket path is a symlink");
    }
    if !meta.file_type().is_socket() {
        bail!("target is not a Unix domain socket");
    }
    let my_uid = unsafe { libc::getuid() };
    if meta.uid() != my_uid {
        bail!("socket uid mismatch");
    }
    Ok(())
}

pub fn agy_ls_is_alive(ls_address: &str) -> bool {
    if let Some(addr) = parse_local_ls_addr(ls_address) {
        if let Err(err) = TcpStream::connect_timeout(&addr, Duration::from_millis(300)) {
            if err.kind() == std::io::ErrorKind::ConnectionRefused {
                return false;
            }
        }
    }
    true
}

/// Returns true only when we have positive local evidence that `holder` was on this host and is now dead.
pub fn local_holder_is_dead(db: &StateDb, holder: &str) -> bool {
    if let Ok(seats) = db.list_seats() {
        if let Some(seat) = seats.into_iter().find(|s| s.name == holder) {
            return !seat_is_alive(db, &seat);
        }
    }
    if let Some(prefix) = holder.strip_prefix("antigravity-") {
        if let Ok(Some(creds)) = db.find_agy_session_by_prefix(prefix) {
            return !agy_ls_is_alive(&creds.ls_address);
        }
    }
    false
}

pub(super) const AGY_MISSING_CREDS_GRACE_SECS: i64 = 300;

pub fn seat_is_alive(db: &StateDb, seat: &SeatRecord) -> bool {
    if seat.target.is_empty() {
        return false;
    }
    if seat.updated_at > 0 && now_epoch() - seat.updated_at >= 86400 {
        return false;
    }
    match seat.kind {
        SeatKind::Claude => verify_claude_socket(Path::new(&seat.target)).is_ok(),
        SeatKind::Agy => {
            if let Ok(Some(creds)) = db.load_agy_session(&seat.target) {
                return agy_ls_is_alive(&creds.ls_address);
            }
            // Without agy_sessions creds the seat is unaddressable (`no-agy-session-creds`);
            // allow only a short startup grace window before treating it as dead/orphan.
            seat.updated_at > 0 && now_epoch() - seat.updated_at < AGY_MISSING_CREDS_GRACE_SECS
        }
        SeatKind::Codex => true,
    }
}
