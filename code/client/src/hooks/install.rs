//! Idempotent installers: global agy/Claude hook settings and per-project SessionStart hook files.

use super::util::{atomic_write_json, resolve_claude_config_dir};
use anyhow::Result;
use pulsar_core::policy::validate_role_name;
use pulsar_core::state_db::expand_tilde;
use serde_json::{json, Value};
use std::env;
use std::path::Path;

pub fn cmd_hook_install() -> Result<()> {
    let binary = env::current_exe()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "pulsar".to_string());

    // 1. Antigravity hooks (~/.gemini/config/hooks.json)
    let agy_path = expand_tilde("~/.gemini/config/hooks.json");
    let mut agy_data: Value = std::fs::read_to_string(&agy_path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .filter(|v: &Value| v.is_object())
        .unwrap_or_else(|| json!({}));
    agy_data.as_object_mut().unwrap().insert(
        "pulsar".into(),
        json!({
            "enabled": true,
            "PreInvocation": [{"type": "command", "command": format!("{binary} hook agy --event pre"), "timeout": 5}],
            "PostInvocation": [{"type": "command", "command": format!("{binary} hook agy --event post"), "timeout": 5}],
        }),
    );
    atomic_write_json(&agy_path, &agy_data)?;

    // 1b. Antigravity startup sidecar (~/.gemini/config/sidecars/pulsar-arm/sidecar.json)
    let sidecar_path = expand_tilde("~/.gemini/config/sidecars/pulsar-arm/sidecar.json");
    let sidecar_data = json!({
        "command": binary,
        "args": ["hook", "agy-sidecar"],
        "restart_policy": "never",
        "display_name": "Pulsar Live Push Arm",
        "description": "Registers Antigravity LS credentials on startup so Pulsar live push works immediately without tool calls."
    });
    atomic_write_json(&sidecar_path, &sidecar_data)?;

    // 2. Claude Code hooks (<CLAUDE_CONFIG_DIR>/settings.json)
    let claude_path = resolve_claude_config_dir().join("settings.json");
    let mut claude_data: Value = std::fs::read_to_string(&claude_path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .filter(|v: &Value| v.is_object())
        .unwrap_or_else(|| json!({}));
    let hooks = claude_data
        .as_object_mut()
        .unwrap()
        .entry("hooks")
        .or_insert_with(|| json!({}));
    if !hooks.is_object() {
        *hooks = json!({});
    }
    let hooks_obj = hooks.as_object_mut().unwrap();
    let claude_command = format!("{binary} hook claude");
    for event in ["SessionStart", "PostToolUse", "Stop", "SessionEnd"] {
        let mut entry = json!({
            "hooks": [{"type": "command", "command": claude_command, "timeout": 5}]
        });
        if event == "PostToolUse" {
            entry.as_object_mut().unwrap().insert("matcher".into(), json!(".*"));
        }
        hooks_obj.insert(event.into(), json!([entry]));
    }
    atomic_write_json(&claude_path, &claude_data)?;

    println!(
        "Installed Pulsar hooks:\n  Antigravity: {}\n  AGY sidecar: {}\n  Claude Code: {}",
        agy_path.display(),
        sidecar_path.display(),
        claude_path.display()
    );
    Ok(())
}

fn read_json_object_or_empty(path: &Path) -> Value {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .filter(|v: &Value| v.is_object())
        .unwrap_or_else(|| json!({}))
}

fn ensure_object_field<'a>(obj: &'a mut serde_json::Map<String, Value>, key: &str) -> &'a mut serde_json::Map<String, Value> {
    let entry = obj.entry(key).or_insert_with(|| json!({}));
    if !entry.is_object() {
        *entry = json!({});
    }
    entry.as_object_mut().unwrap()
}

fn entry_has_pulsar_session_start(entry: &Value) -> bool {
    entry
        .get("hooks")
        .and_then(|v| v.as_array())
        .is_some_and(|arr| {
            arr.iter().any(|h| {
                h.get("command")
                    .and_then(|c| c.as_str())
                    .is_some_and(|s| s.contains("pulsar hook session-start"))
            })
        })
}

fn merge_session_start_hook(root: &mut Value, hook_command: &str) {
    let root_obj = root.as_object_mut().unwrap();
    let hooks_obj = ensure_object_field(root_obj, "hooks");
    let list = hooks_obj
        .entry("SessionStart")
        .or_insert_with(|| json!([]));
    if !list.is_array() {
        *list = json!([]);
    }
    let arr = list.as_array_mut().unwrap();
    arr.retain(|entry| !entry_has_pulsar_session_start(entry));
    arr.push(json!({
        "matcher": "startup",
        "hooks": [{"type": "command", "command": hook_command}],
    }));
}

fn merge_claude_allow_rules(root: &mut Value, rules: &[&str]) {
    let root_obj = root.as_object_mut().unwrap();
    let perms_obj = ensure_object_field(root_obj, "permissions");
    let allow = perms_obj.entry("allow").or_insert_with(|| json!([]));
    if !allow.is_array() {
        *allow = json!([]);
    }
    let arr = allow.as_array_mut().unwrap();
    for rule in rules {
        if !arr.iter().any(|v| v.as_str() == Some(*rule)) {
            arr.push(json!(rule));
        }
    }
}

pub fn cmd_hook_init_project(role: Option<&str>, dir: &Path) -> Result<()> {
    let valid_role = match role.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(validate_role_name(raw)?),
        None => None,
    };
    let hook_command = match &valid_role {
        Some(r) => format!("~/.local/bin/pulsar hook session-start --role {r}"),
        None => "~/.local/bin/pulsar hook session-start".to_string(),
    };

    let agy_file = dir.join(".agents").join("hooks.json");
    let mut agy_data = read_json_object_or_empty(&agy_file);
    agy_data.as_object_mut().unwrap().insert(
        "pulsar-session-start".into(),
        json!({
            "SessionStart": [{"type": "command", "command": hook_command, "timeout": 10}]
        }),
    );
    atomic_write_json(&agy_file, &agy_data)?;

    let claude_file = dir.join(".claude").join("settings.json");
    let mut claude_data = read_json_object_or_empty(&claude_file);
    merge_session_start_hook(&mut claude_data, &hook_command);
    merge_claude_allow_rules(
        &mut claude_data,
        &["Bash(pulsar *)", "Bash(~/.local/bin/pulsar *)"],
    );
    atomic_write_json(&claude_file, &claude_data)?;

    let codex_file = dir.join(".codex").join("hooks.json");
    let mut codex_data = read_json_object_or_empty(&codex_file);
    merge_session_start_hook(&mut codex_data, &hook_command);
    atomic_write_json(&codex_file, &codex_data)?;

    println!(
        "Initialized project SessionStart hooks ({}) in {}",
        valid_role
            .as_deref()
            .map(|r| format!("role '{r}'"))
            .unwrap_or_else(|| "seat registration only".to_string()),
        dir.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn init_project_merges_existing_hooks_and_permissions() {
        let dir = std::env::temp_dir().join(format!("pulsar-hook-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();

        atomic_write_json(
            &dir.join(".agents/hooks.json"),
            &json!({"other-hook": {"PreToolUse": []}}),
        )
        .unwrap();
        atomic_write_json(
            &dir.join(".claude/settings.json"),
            &json!({
                "hooks": {
                    "PreToolUse": [{"matcher": "Bash"}],
                    "SessionStart": [{"matcher": "startup", "hooks": [{"type": "command", "command": "echo hi"}]}]
                },
                "permissions": {"allow": ["Read(*)"]}
            }),
        )
        .unwrap();

        cmd_hook_init_project(Some("ops"), &dir).unwrap();
        cmd_hook_init_project(Some("ops"), &dir).unwrap();

        let agy: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join(".agents/hooks.json")).unwrap())
                .unwrap();
        assert!(agy.get("other-hook").is_some());
        assert!(agy.get("pulsar-session-start").is_some());

        let claude: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(".claude/settings.json")).unwrap(),
        )
        .unwrap();
        assert!(claude.pointer("/hooks/PreToolUse").is_some());
        let ss = claude.pointer("/hooks/SessionStart").unwrap().as_array().unwrap();
        assert_eq!(ss.len(), 2);
        let allow = claude.pointer("/permissions/allow").unwrap().as_array().unwrap();
        assert_eq!(
            allow,
            &vec![
                json!("Read(*)"),
                json!("Bash(pulsar *)"),
                json!("Bash(~/.local/bin/pulsar *)")
            ]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn init_project_without_role_omits_role_flag() {
        let dir = std::env::temp_dir().join(format!("pulsar-hook-norole-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();

        cmd_hook_init_project(None, &dir).unwrap();
        let agy: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join(".agents/hooks.json")).unwrap())
                .unwrap();
        let cmd = agy["pulsar-session-start"]["SessionStart"][0]["command"]
            .as_str()
            .unwrap();
        assert_eq!(cmd, "~/.local/bin/pulsar hook session-start");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
