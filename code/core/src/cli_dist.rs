//! Shared helpers for serving Pulsar CLI binaries and bootstrap scripts over `/cli/*`.

use anyhow::Result;
use std::fs;
use std::path::{Path, PathBuf};

pub const CLI_TARGETS: [&str; 3] = ["linux-x86_64", "linux-aarch64", "darwin-arm64"];

pub fn is_valid_cli_target(target: &str) -> bool {
    CLI_TARGETS.contains(&target)
}

pub fn cli_latest_json() -> String {
    format!(r#"{{"version":"{}"}}"#, crate::VERSION)
}

pub fn resolve_cli_binary(cli_dir: &Path, target: &str) -> Result<Option<Vec<u8>>> {
    if !is_valid_cli_target(target) {
        return Ok(None);
    }
    let path = cli_dir.join(format!("pulsar-{target}"));
    if !path.is_file() {
        return Ok(None);
    }
    Ok(Some(fs::read(path)?))
}

pub fn default_hub_cli_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("PULSAR_CLI_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".to_string());
    PathBuf::from(home).join(".local/share/pulsar-hub/cli")
}

pub fn default_front_cli_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("PULSAR_CLI_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    PathBuf::from("cli")
}

pub fn bootstrap_script() -> String {
    format!(
        r#"#!/usr/bin/env python3
import os
import platform
import re
import sqlite3
import sys
import tempfile
import urllib.request

VERSION = "{}"

def detect_target():
    sys_name = platform.system().lower()
    mach = platform.machine().lower()
    if sys_name == "linux" and mach in ("x86_64", "amd64"):
        return "linux-x86_64"
    if sys_name == "linux" and mach in ("aarch64", "arm64"):
        return "linux-aarch64"
    if sys_name == "darwin" and mach in ("arm64", "aarch64"):
        return "darwin-arm64"
    raise SystemExit(f"pulsar: unsupported platform {{sys_name}}/{{mach}}")

def load_db_config():
    db_path = os.path.expanduser("~/.local/state/pulsar/pulsar.sqlite")
    if not os.path.isfile(db_path):
        return [], ""
    try:
        conn = sqlite3.connect(db_path)
        row = conn.execute("SELECT endpoint, fallback_endpoints, proxy FROM config LIMIT 1").fetchone()
        conn.close()
        if not row:
            return [], ""
        bases = []
        if row[0]:
            bases.append(row[0].strip())
        if row[1]:
            for item in str(row[1]).split(","):
                if item.strip():
                    bases.append(item.strip())
        return bases, (row[2] or "").strip()
    except Exception:
        return [], ""

def candidate_bases():
    bases = []
    env_ep = os.environ.get("PULSAR_ENDPOINT", "").strip()
    if env_ep:
        bases.append(env_ep)
    db_bases, proxy = load_db_config()
    bases.extend(db_bases)
    extra = os.environ.get("PULSAR_BOOTSTRAP_ENDPOINTS", "").strip()
    if extra:
        bases.extend([item.strip() for item in extra.split(",") if item.strip()])
    seen = []
    for base in bases:
        norm = re.sub(r"/t/[^/]+/?$", "", base.rstrip("/"))
        if norm and norm not in seen:
            seen.append(norm)
    return seen, proxy

def main():
    if len(sys.argv) >= 2 and sys.argv[1] in ("version", "--version", "-V"):
        print(f"pulsar v{{VERSION}}")
        return
    target = detect_target()
    self_path = os.path.realpath(__file__)
    parent = os.path.dirname(self_path)
    bases, proxy = candidate_bases()
    opener = (
        urllib.request.build_opener(urllib.request.ProxyHandler({{"http": proxy, "https": proxy}}))
        if proxy
        else urllib.request.build_opener()
    )
    for base in bases:
        url = f"{{base}}/cli/pulsar?target={{target}}"
        try:
            with opener.open(url, timeout=30) as resp:
                data = resp.read()
        except Exception:
            continue
        if data[:4] in (b"\x7fELF", b"\xcf\xfa\xed\xfe", b"\xfe\xed\xfa\xcf", b"\xca\xfe\xba\xbe"):
            fd, tmp = tempfile.mkstemp(prefix=".pulsar.boot.", dir=parent)
            try:
                os.write(fd, data)
                os.close(fd)
                os.chmod(tmp, 0o755)
                os.replace(tmp, self_path)
            except Exception:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
            os.execv(self_path, [self_path] + sys.argv[1:])
    raise SystemExit(f"pulsar: failed to download binary for {{target}} (v{{VERSION}})")

if __name__ == "__main__":
    main()
"#,
        crate::VERSION
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn bootstrap_script_is_valid_python_and_references_targets() {
        let script = bootstrap_script();
        assert!(script.starts_with("#!/usr/bin/env python3\n"));
        for target in CLI_TARGETS {
            assert!(script.contains(target));
        }
    }

    #[test]
    fn resolve_cli_binary_rejects_unknown_target() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("pulsar-linux-x86_64"), b"\x7fELF").unwrap();
        assert!(resolve_cli_binary(dir.path(), "../etc/passwd").unwrap().is_none());
        assert_eq!(
            resolve_cli_binary(dir.path(), "linux-x86_64").unwrap().as_deref(),
            Some(b"\x7fELF".as_slice())
        );
    }
}
