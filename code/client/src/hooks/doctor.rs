//! `pulsar hook doctor`: reports hook config file locations, agy push driver, and watch.sqlite owner.

use super::util::resolve_claude_config_dir;
use anyhow::Result;
use pulsar_core::state_db::expand_tilde;
use pulsar_core::watch_store::WatchStore;

pub fn cmd_hook_doctor() -> Result<()> {
    let agy_hooks = expand_tilde("~/.gemini/config/hooks.json");
    let claude_settings = resolve_claude_config_dir().join("settings.json");
    println!(
        "agy hooks.json: {} (exists={})",
        agy_hooks.display(),
        agy_hooks.is_file()
    );
    println!(
        "claude settings.json: {} (exists={})",
        claude_settings.display(),
        claude_settings.is_file()
    );
    println!("agy push driver: {}", crate::seats::diagnose_agy_push_driver());
    if let Ok(watch) = WatchStore::open_default() {
        match watch.get_owner()? {
            Some(owner) => println!(
                "watch.sqlite owner: pid={} state={} alive={}",
                owner.pid, owner.state, owner.alive
            ),
            None => println!("watch.sqlite owner: none"),
        }
    }
    Ok(())
}
