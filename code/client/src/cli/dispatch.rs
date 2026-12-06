//! Routes parsed CLI commands to their command handlers.

use super::args::{Cli, Commands};
use super::subcommands::{DaemonCommands, HookCommands, RoleCommands, SeatCommands, SubCommands};
use crate::commands::{basic, messaging, roles};
use crate::{daemon, hooks, seats, watcher};
use anyhow::Result;

pub(crate) async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Init {
            endpoint,
            agent,
            fallback_endpoints,
            proxy,
        } => basic::cmd_init(endpoint, agent, fallback_endpoints, proxy),
        Commands::Whoami => basic::cmd_whoami(),
        Commands::Version => {
            println!("pulsar v{}", pulsar_core::VERSION);
            Ok(())
        }
        Commands::Join { topic, sub } => basic::cmd_join(&topic, sub.as_deref()).await,
        Commands::Leave { topic } => basic::cmd_leave(&topic),
        Commands::Topics { as_json } => basic::cmd_teams(as_json).await,
        Commands::Status { topic } => basic::cmd_status(topic.as_deref()).await,
        Commands::Doctor => basic::cmd_doctor().await,
        Commands::Update { check, force } => crate::commands::update::cmd_update(check, force).await,
        Commands::Sync {
            topic,
            retry_failed,
            clear_failed,
        } => basic::cmd_sync(topic.as_deref(), retry_failed, clear_failed).await,
        Commands::Send {
            target,
            second,
            message,
            topic,
            body_file,
            body,
            sub,
            as_actor,
            force,
        } => {
            crate::commands::cmd_send_unified(
                &target,
                second,
                message,
                topic.as_deref(),
                body_file,
                body,
                sub,
                as_actor.as_deref(),
                force,
            )
            .await
        }
        Commands::Inbox {
            topic,
            peek,
            quiet,
            as_json,
            recent,
        } => messaging::cmd_inbox(topic.as_deref(), peek, quiet, as_json, recent.as_deref()).await,
        Commands::History {
            topic,
            sub,
            all_versions,
            grep,
            from,
            all: _,
            limit,
            recent,
        } => {
            messaging::cmd_history(
                &topic,
                sub.as_deref(),
                all_versions,
                grep.as_deref(),
                from.as_deref(),
                limit,
                recent.as_deref(),
            )
            .await
        }
        Commands::Search {
            query,
            topic,
            sub,
            from,
            limit,
            recent,
        } => {
            messaging::cmd_search(
                &query,
                topic.as_deref(),
                sub.as_deref(),
                from.as_deref(),
                limit,
                recent.as_deref(),
            )
            .await
        }
        Commands::Hello {
            message,
            role,
            takeover,
            bye,
            ttl_hours,
        } => roles::cmd_hello(message, role, takeover, bye, ttl_hours).await,
        Commands::Role { action } => match action {
            RoleCommands::Claim {
                role,
                takeover,
                ttl_hours,
            } => roles::cmd_role_claim(&role, takeover, ttl_hours).await,
            RoleCommands::Release { role } => roles::cmd_role_release(role.as_deref()).await,
            RoleCommands::Switch {
                role,
                message,
                takeover,
                ttl_hours,
            } => roles::cmd_role_switch(&role, message, takeover, ttl_hours).await,
        },
        Commands::Sub { action } => match action {
            SubCommands::List { topic, all, as_json } => {
                roles::cmd_sub("list", topic.as_deref(), None, all, as_json).await
            }
            SubCommands::Create { topic, sub_topic } => {
                roles::cmd_sub("create", Some(&topic), Some(&sub_topic), false, false).await
            }
            SubCommands::SetLatest { topic, sub_topic } => {
                roles::cmd_sub("set-latest", Some(&topic), Some(&sub_topic), false, false).await
            }
            SubCommands::Archive { topic, sub_topic } => {
                roles::cmd_sub("archive", Some(&topic), Some(&sub_topic), false, false).await
            }
            SubCommands::Activate { topic, sub_topic } => {
                roles::cmd_sub("activate", Some(&topic), Some(&sub_topic), false, false).await
            }
        },
        Commands::Seat { action } => match action {
            SeatCommands::Register {
                positional_name,
                name,
                kind,
                target,
                topics,
            } => seats::cmd_seat_register(name.or(positional_name), &kind, target, topics),
            SeatCommands::List => seats::cmd_seat_list(),
            SeatCommands::Remove { name } => seats::cmd_seat_remove(&name),
            SeatCommands::Test { name, message } => seats::cmd_seat_test(&name, message),
        },
        Commands::Hook { action } => match action {
            HookCommands::Install => hooks::cmd_hook_install(),
            HookCommands::InitProject { role, dir } => {
                hooks::cmd_hook_init_project(role.as_deref(), &dir)
            }
            HookCommands::Agy { event } => hooks::cmd_hook_agy(&event),
            HookCommands::AgySidecar => hooks::cmd_hook_agy_sidecar(),
            HookCommands::Claude => hooks::cmd_hook_claude().await,
            HookCommands::SessionStart { role } => {
                hooks::cmd_hook_session_start(role.as_deref()).await
            }
            HookCommands::Doctor => hooks::cmd_hook_doctor(),
        },
        Commands::Watch { .. } => watcher::cmd_watch().await,
        Commands::Daemon { action } => match action {
            DaemonCommands::Install => daemon::cmd_daemon_install(),
            DaemonCommands::Uninstall => daemon::cmd_daemon_uninstall(),
            DaemonCommands::Status => daemon::cmd_daemon_status(),
        },
    }
}
