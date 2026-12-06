//! Host push watcher daemon management (macOS launchd / Linux systemd --user).

use anyhow::Result;
use pulsar_core::state_db::expand_tilde;
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

pub const WATCH_LAUNCH_LABEL: &str = "cc.pulsar.watch";
pub const SYSTEMD_UNIT_NAME: &str = "pulsar-watch.service";

fn daemon_env() -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for key in [
        "PATH",
        "HOME",
        "PULSAR_DB",
        "PULSAR_CONFIG",
        "PULSAR_STATE",
        "PULSAR_SEATS",
        "PULSAR_TOPICS_FILE",
        "PULSAR_EXTERNAL_PUSH_ROLE",
        "PULSAR_EXTERNAL_PUSH_SCRIPT",
        "CODEX_HOME",
        "CLAUDE_CONFIG_DIR",
    ] {
        if let Ok(v) = env::var(key) {
            if !v.is_empty() {
                map.insert(key.to_string(), v);
            }
        }
    }
    if !map.contains_key("CODEX_HOME") {
        let default_dir = expand_tilde("~/.local/share/codex");
        if default_dir.is_dir() {
            map.insert("CODEX_HOME".into(), default_dir.to_string_lossy().into_owned());
        }
    }
    if !map.contains_key("CLAUDE_CONFIG_DIR") {
        let default_dir = expand_tilde("~/.config/claude");
        if default_dir.is_dir() {
            map.insert("CLAUDE_CONFIG_DIR".into(), default_dir.to_string_lossy().into_owned());
        }
    }
    map
}

fn launch_agents_dir() -> PathBuf {
    env::var("PULSAR_LAUNCH_AGENTS")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|s| expand_tilde(&s))
        .unwrap_or_else(|| expand_tilde("~/Library/LaunchAgents"))
}

fn systemd_unit_dir() -> PathBuf {
    env::var("PULSAR_SYSTEMD_USER_DIR")
        .ok()
        .filter(|s| !s.is_empty())
        .map(|s| expand_tilde(&s))
        .unwrap_or_else(|| expand_tilde("~/.config/systemd/user"))
}

fn current_binary_path() -> PathBuf {
    env::current_exe().unwrap_or_else(|_| PathBuf::from("pulsar"))
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

pub fn render_launchd_plist(bin: &Path, log_path: &Path, env_map: &BTreeMap<String, String>) -> String {
    let mut env_xml = String::new();
    for (k, v) in env_map {
        env_xml.push_str(&format!(
            "        <key>{}</key>\n        <string>{}</string>\n",
            xml_escape(k),
            xml_escape(v)
        ));
    }
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
    <key>Label</key>
    <string>{label}</string>
    <key>ProgramArguments</key>
    <array>
        <string>{bin}</string>
        <string>watch</string>
    </array>
    <key>RunAtLoad</key>
    <true/>
    <key>KeepAlive</key>
    <true/>
    <key>ThrottleInterval</key>
    <integer>10</integer>
    <key>EnvironmentVariables</key>
    <dict>
{env_xml}    </dict>
    <key>StandardOutPath</key>
    <string>{log}</string>
    <key>StandardErrorPath</key>
    <string>{log}</string>
</dict>
</plist>
"#,
        label = WATCH_LAUNCH_LABEL,
        bin = xml_escape(&bin.to_string_lossy()),
        env_xml = env_xml,
        log = xml_escape(&log_path.to_string_lossy()),
    )
}

pub fn render_systemd_unit(bin: &Path, log_path: &Path, env_map: &BTreeMap<String, String>) -> String {
    let mut env_lines = String::new();
    for (k, v) in env_map {
        env_lines.push_str(&format!("Environment=\"{k}={v}\"\n"));
    }
    format!(
        "[Unit]\n\
         Description=Pulsar Push Watcher (SSE + local seat dispatch)\n\
         After=network-online.target\n\n\
         [Service]\n\
         ExecStart={} watch\n\
         Restart=always\n\
         RestartSec=10\n\
         {env_lines}\
         StandardOutput=append:{}\n\
         StandardError=append:{}\n\n\
         [Install]\n\
         WantedBy=default.target\n",
        bin.display(),
        log_path.display(),
        log_path.display(),
    )
}

pub fn cmd_daemon_install() -> Result<()> {
    let bin = current_binary_path();
    let log_path = expand_tilde("~/.local/state/pulsar/watch.log");
    if let Some(parent) = log_path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let env_map = daemon_env();

    let force_systemd = env::var("PULSAR_SYSTEMD_USER_DIR").is_ok();
    if cfg!(target_os = "macos") && !force_systemd {
        let agents_dir = launch_agents_dir();
        fs::create_dir_all(&agents_dir)?;
        let launchctl = env::var("PULSAR_LAUNCHCTL")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "launchctl".to_string());
        let uid = unsafe { libc::getuid() };
        let domain = format!("gui/{uid}");

        let plist = agents_dir.join(format!("{WATCH_LAUNCH_LABEL}.plist"));
        fs::write(&plist, render_launchd_plist(&bin, &log_path, &env_map))?;
        if launchctl != "true" {
            let service = format!("{domain}/{WATCH_LAUNCH_LABEL}");
            let _ = Command::new(&launchctl).args(["bootout", &service]).output();
            for _ in 0..20 {
                let probe = Command::new(&launchctl).args(["print", &service]).output();
                if !probe.map(|o| o.status.success()).unwrap_or(false) {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            let bootstrap = Command::new(&launchctl)
                .args(["bootstrap", &domain, &plist.to_string_lossy()])
                .output()?;
            if !bootstrap.status.success() {
                anyhow::bail!(
                    "launchctl bootstrap failed: {}",
                    String::from_utf8_lossy(&bootstrap.stderr).trim()
                );
            }
        }
        println!("Installed {} (launchd push watcher)", plist.display());
    } else {
        let unit_dir = systemd_unit_dir();
        fs::create_dir_all(&unit_dir)?;
        let unit = unit_dir.join(SYSTEMD_UNIT_NAME);
        fs::write(&unit, render_systemd_unit(&bin, &log_path, &env_map))?;
        let systemctl = env::var("PULSAR_SYSTEMCTL")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "systemctl".to_string());
        if systemctl != "true" {
            let reload = Command::new(&systemctl).args(["--user", "daemon-reload"]).output()?;
            if !reload.status.success() {
                eprintln!(
                    "warning: systemctl --user daemon-reload failed: {}",
                    String::from_utf8_lossy(&reload.stderr).trim()
                );
            }
            let enable = Command::new(&systemctl)
                .args(["--user", "enable", "--now", SYSTEMD_UNIT_NAME])
                .output()?;
            if !enable.status.success() {
                anyhow::bail!(
                    "systemctl --user enable --now {SYSTEMD_UNIT_NAME} failed: {}",
                    String::from_utf8_lossy(&enable.stderr).trim()
                );
            }
        }
        println!("Installed {} (systemd --user push watcher)", unit.display());
    }
    Ok(())
}

pub fn cmd_daemon_uninstall() -> Result<()> {
    let mut removed = Vec::new();
    let plist = launch_agents_dir().join(format!("{WATCH_LAUNCH_LABEL}.plist"));
    if plist.exists() {
        let launchctl = env::var("PULSAR_LAUNCHCTL")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "launchctl".to_string());
        if launchctl != "true" {
            let uid = unsafe { libc::getuid() };
            let _ = Command::new(&launchctl)
                .args(["bootout", &format!("gui/{uid}/{WATCH_LAUNCH_LABEL}")])
                .output();
        }
        let _ = fs::remove_file(&plist);
        removed.push(plist.display().to_string());
    }
    let unit = systemd_unit_dir().join(SYSTEMD_UNIT_NAME);
    if unit.exists() {
        let systemctl = env::var("PULSAR_SYSTEMCTL")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "systemctl".to_string());
        if systemctl != "true" {
            let _ = Command::new(&systemctl)
                .args(["--user", "disable", "--now", SYSTEMD_UNIT_NAME])
                .output();
        }
        let _ = fs::remove_file(&unit);
        removed.push(unit.display().to_string());
    }
    if removed.is_empty() {
        println!("No daemon installation found.");
    } else {
        println!("Removed daemon files: {}", removed.join(", "));
    }
    Ok(())
}

pub fn cmd_daemon_status() -> Result<()> {
    let plist = launch_agents_dir().join(format!("{WATCH_LAUNCH_LABEL}.plist"));
    let unit = systemd_unit_dir().join(SYSTEMD_UNIT_NAME);
    println!("launchd plist: {} (exists={})", plist.display(), plist.is_file());
    println!("systemd unit: {} (exists={})", unit.display(), unit.is_file());
    if let Ok(watch) = pulsar_core::watch_store::WatchStore::open_default() {
        match watch.get_owner()? {
            Some(owner) => println!(
                "watcher owner: pid={} gen={} state={} alive={}",
                owner.pid, owner.gen, owner.state, owner.alive
            ),
            None => println!("watcher owner: none"),
        }
    }
    Ok(())
}
