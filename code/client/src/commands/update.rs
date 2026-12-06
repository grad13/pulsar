//! Self-update command: `pulsar update [--check] [--force]`.

use crate::client::require_config;
use anyhow::{bail, Context, Result};
use pulsar_core::state_db::StateDb;
use reqwest::Client;
use serde_json::Value;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::time::Duration;

fn current_target() -> Result<&'static str> {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => Ok("linux-x86_64"),
        ("linux", "aarch64") => Ok("linux-aarch64"),
        ("macos", "aarch64") => Ok("darwin-arm64"),
        (os, arch) => bail!("unsupported platform for self-update: {os}/{arch}"),
    }
}

fn endpoint_base(endpoint: &str) -> String {
    let trimmed = endpoint.trim().trim_end_matches('/');
    if let Some(idx) = trimmed.find("/t/") {
        trimmed[..idx].to_string()
    } else {
        trimmed.to_string()
    }
}

fn parse_semver_tuple(ver: &str) -> Option<(u64, u64, u64)> {
    let clean = ver.trim().strip_prefix('v').unwrap_or(ver.trim());
    let mut parts = clean.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

fn is_up_to_date_or_newer(current: &str, remote: &str) -> bool {
    match (parse_semver_tuple(current), parse_semver_tuple(remote)) {
        (Some(cur), Some(rem)) => cur >= rem,
        _ => remote == current,
    }
}

fn is_executable_binary(bytes: &[u8]) -> bool {
    bytes.starts_with(b"\x7fELF")
        || bytes.starts_with(&[0xcf, 0xfa, 0xed, 0xfe])
        || bytes.starts_with(&[0xfe, 0xed, 0xfa, 0xcf])
        || bytes.starts_with(&[0xca, 0xfe, 0xba, 0xbe])
}

pub async fn cmd_update(check_only: bool, force: bool) -> Result<()> {
    let db = StateDb::open_default()?;
    let cfg = require_config(&db)?;
    let target = current_target()?;

    let mut bases = vec![endpoint_base(&cfg.endpoint)];
    for fb in &cfg.fallback_endpoints {
        let base = endpoint_base(fb);
        if !base.is_empty() && !bases.contains(&base) {
            bases.push(base);
        }
    }

    let mut builder = Client::builder()
        .http1_only()
        .timeout(Duration::from_secs(120));
    if let Some(proxy) = cfg.proxy.as_deref().filter(|p| !p.is_empty()) {
        builder = builder.proxy(reqwest::Proxy::all(proxy)?);
    }
    let http = builder.build()?;

    let mut chosen_base: Option<String> = None;
    let mut latest_version: Option<String> = None;
    for base in &bases {
        let url = format!("{base}/cli/latest");
        if let Ok(resp) = http.get(&url).send().await {
            if resp.status().is_success() {
                if let Ok(json) = resp.json::<Value>().await {
                    if let Some(ver) = json.get("version").and_then(Value::as_str) {
                        chosen_base = Some(base.clone());
                        latest_version = Some(ver.to_string());
                        break;
                    }
                }
            }
        }
    }

    let Some(base) = chosen_base else {
        bail!("failed to reach /cli/latest on any configured endpoint");
    };
    let latest = latest_version.unwrap_or_default();
    if check_only {
        println!("current: v{}", pulsar_core::VERSION);
        println!("latest:  v{latest}");
        return Ok(());
    }
    if !force && is_up_to_date_or_newer(pulsar_core::VERSION, &latest) {
        if latest == pulsar_core::VERSION {
            println!("Already up to date (v{})", pulsar_core::VERSION);
        } else {
            println!(
                "Already on newer version v{} (server reports v{}; pass --force to downgrade)",
                pulsar_core::VERSION,
                latest
            );
        }
        return Ok(());
    }

    let url = format!("{base}/cli/pulsar?target={target}");
    let mut last_err: Option<anyhow::Error> = None;
    let mut downloaded: Option<Vec<u8>> = None;
    for attempt in 1..=3 {
        match http.get(&url).send().await {
            Ok(resp) => {
                if !resp.status().is_success() {
                    bail!("GET {url} returned HTTP {}", resp.status());
                }
                match resp.bytes().await {
                    Ok(bytes) => {
                        downloaded = Some(bytes.to_vec());
                        break;
                    }
                    Err(e) => {
                        last_err = Some(anyhow::Error::new(e).context(format!(
                            "reading response body from {url} (attempt {attempt}/3)"
                        )));
                    }
                }
            }
            Err(e) => {
                last_err = Some(
                    anyhow::Error::new(e).context(format!("downloading {url} (attempt {attempt}/3)")),
                );
            }
        }
        if attempt < 3 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    let bytes = match downloaded {
        Some(b) => b,
        None => return Err(last_err.unwrap_or_else(|| anyhow::anyhow!("failed to download {url}"))),
    };
    if !is_executable_binary(&bytes) {
        bail!("downloaded payload from {url} is not a valid executable binary");
    }

    let exe_path: PathBuf = std::env::current_exe().context("resolving current executable path")?;
    let parent = exe_path.parent().context("resolving executable directory")?;
    let tmp_path = parent.join(format!(".pulsar.update.{}", std::process::id()));
    fs::write(&tmp_path, &bytes)?;
    fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o755))?;
    if let Err(err) = fs::rename(&tmp_path, &exe_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err).context("replacing current pulsar binary");
    }

    println!("Updated pulsar v{} -> v{latest} ({target})", pulsar_core::VERSION);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_base_strips_token_suffix() {
        assert_eq!(
            endpoint_base("http://192.0.2.10:8765/t/abc123"),
            "http://192.0.2.10:8765"
        );
        assert_eq!(
            endpoint_base("https://example.com/pulsar/t/tok/"),
            "https://example.com/pulsar"
        );
    }

    #[test]
    fn is_executable_binary_accepts_elf_and_macho() {
        assert!(is_executable_binary(b"\x7fELF\x02\x01"));
        assert!(is_executable_binary(&[0xcf, 0xfa, 0xed, 0xfe, 0x0c]));
        assert!(!is_executable_binary(b"#!/bin/sh\necho hi"));
        assert!(!is_executable_binary(b"<html>404</html>"));
    }

    #[test]
    fn downgrade_guard_blocks_older_remote_versions() {
        assert!(is_up_to_date_or_newer("1.0.14", "1.0.14"));
        assert!(is_up_to_date_or_newer("1.0.14", "1.0.13"));
        assert!(!is_up_to_date_or_newer("1.0.13", "1.0.14"));
        assert!(!is_up_to_date_or_newer("1.0.14", "1.1.0"));
    }
}
