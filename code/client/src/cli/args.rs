//! Top-level clap definitions: the `pulsar` parser and its root subcommands.

use super::subcommands::{DaemonCommands, HookCommands, RoleCommands, SeatCommands, SubCommands};
use clap::{Parser, Subcommand};

const ROOT_AFTER_HELP: &str = "\
Quick start:
  pulsar send ops \"check disk\"                         message a role directly (1 target)
  pulsar send backend \"build failed\"                   auto-uses latest --sub on versioned topics
  pulsar inbox                                         read unread messages
  pulsar history ops --limit 50                        recent topic messages

When stuck:
  pulsar doctor             diagnose config, host, seats, and the push watcher
  pulsar whoami             confirm the identity you are sending/reading as
  pulsar help <command>     every argument and option of one command
  'Queued locally' means the host was unreachable; run `pulsar sync` later.";

const SEND_AFTER_HELP: &str = "\
Examples:
  pulsar send backend \"build is green\"
  pulsar send ops \"please check node status\"
  pulsar send ops --as tool:disk-monitor \"disk usage at 95%\"
  echo \"long body\" | pulsar send backend all --body -
  pulsar send backend reviewer --body-file notes.md

When stuck:
  - Versioned topics require --sub vX.Y.Z (auto-resolved to latest when omitted).
    Check `pulsar sub list <topic>` or create one with `pulsar sub create <topic> vX.Y.Z`.
  - Role names (configured in topics.json, or any active custom role) are valid recipients
    without --force. 'role:<name>' must match the topic itself.
  - 'Unknown recipient': address a configured role, an active custom role, or 'all'.
  - Broadcasts to 'all' are capped at 600 chars (except topic hello); shorten or --force.
  - 'Queued locally': the host was unreachable; it auto-delivers, or run `pulsar sync`.";

const HISTORY_AFTER_HELP: &str = "\
Notes:
  History shows every message on the topic by default (not only ones addressed to you).
  --sub narrows to one sub-topic; --all-versions ignores --sub.

Examples:
  pulsar history ops
  pulsar history backend --sub v1.0.2 --limit 100
  pulsar history ops --from backend --grep deploy

When stuck:
  '(no messages)' with --sub: check the exact name with `pulsar sub list <topic>`.
  Read cursors are unaffected; use `pulsar inbox` to consume unread messages.";

const HELLO_AFTER_HELP: &str = "\
Examples:
  pulsar hello --role ops \"ops lead standing by\"
  pulsar hello \"helping with task-469\"     join as a worker without a role
  pulsar hello --bye                        release roles and sign off

When stuck:
  - Role claim conflict (409): use --takeover only if you are replacing the active holder;
    a helper should run `pulsar hello \"<task>\"` without --role and report to the role.
    A holder that is no longer running locally is taken over automatically.
  - Push not arriving: `pulsar doctor` (seat/watcher), then re-run `pulsar hello`.";

#[derive(Debug, Parser)]
#[command(
    name = "pulsar",
    version = pulsar_core::VERSION,
    about = "Pulsar agent & user messaging CLI (Rust)",
    after_help = ROOT_AFTER_HELP
)]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Commands {
    /// Initialize Pulsar CLI configuration in pulsar.sqlite
    #[command(after_help = "Example:\n  pulsar init --endpoint <HOST_URL> --agent <AGENT_NAME>\n\n\
When stuck: run `pulsar doctor` afterwards to verify host reachability.")]
    Init {
        /// Primary host base URL
        #[arg(long)]
        endpoint: String,
        /// Base agent name this machine sends and reads as
        #[arg(long)]
        agent: String,
        /// Extra host URL tried when the primary fails (repeatable)
        #[arg(long = "fallback-endpoint")]
        fallback_endpoints: Vec<String>,
        /// HTTP(S) proxy URL used for host requests
        #[arg(long)]
        proxy: Option<String>,
    },
    /// Show effective agent identity
    Whoami,
    /// Print Pulsar version
    Version,
    /// Join (subscribe to) a topic
    #[command(after_help = "Example:\n  pulsar join ops --sub v1.0.2\n\n\
When stuck: versioned topics require --sub vX.Y.Z; see `pulsar sub list <topic>`.")]
    Join {
        /// Topic to subscribe to (see `pulsar topics`)
        topic: String,
        /// Sub-topic to join (for versioned topics)
        #[arg(long)]
        sub: Option<String>,
    },
    /// Leave (unsubscribe from) a topic
    Leave {
        /// Topic to unsubscribe from
        topic: String,
    },
    /// List topics on the host
    Topics {
        /// Print machine-readable JSON
        #[arg(long = "json", default_value_t = false)]
        as_json: bool,
    },
    /// Show per-topic read cursors and unread counts
    Status {
        /// Limit output to one topic (default: all subscribed topics)
        topic: Option<String>,
    },
    /// Run diagnostics on local stores, host, seats, and watcher
    #[command(after_help = "Run this first whenever sending, receiving, or push delivery misbehaves.\n\
Hook-specific checks: `pulsar hook doctor`; watcher daemon: `pulsar daemon status`.")]
    Doctor,
    /// Self-update the pulsar CLI binary from the host
    Update {
        /// Check current vs latest version without downloading
        #[arg(long, default_value_t = false)]
        check: bool,
        /// Re-download even if already on the latest version
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Flush pending outbox messages with the host
    #[command(after_help = "Example:\n  pulsar sync --retry-failed\n\n\
When stuck: messages that keep failing can be dropped with --clear-failed (irreversible).")]
    Sync {
        /// Limit the flush to one topic (default: all)
        topic: Option<String>,
        /// Re-queue outbox messages that previously failed, then flush
        #[arg(long, default_value_t = false)]
        retry_failed: bool,
        /// Delete failed outbox messages instead of retrying them
        #[arg(long, default_value_t = false)]
        clear_failed: bool,
    },
    /// Send a message to a role or topic recipient (1-target `pulsar send <role> "<msg>"` or 2-target `<topic> <recipient>`)
    #[command(after_help = SEND_AFTER_HELP)]
    Send {
        /// Target role (e.g. ops, backend, backend-exp), or topic in 2-target form
        target: String,
        /// Message text (1-target form) or recipient name (2-target `<topic> <recipient>` form)
        second: Option<String>,
        /// Message text (2-target `<topic> <recipient> <message>` form)
        #[arg(conflicts_with_all = ["body_file", "body"])]
        message: Option<String>,
        /// Topic override (auto-inferred for official roles and `<official>-*` sub-roles)
        #[arg(long)]
        topic: Option<String>,
        /// Read the message body from a file
        #[arg(long, conflicts_with_all = ["message", "body"])]
        body_file: Option<String>,
        /// Message body; pass '-' to read it from stdin
        #[arg(long, conflicts_with_all = ["message", "body_file"])]
        body: Option<String>,
        /// Sub-topic (auto-resolved to latest on versioned topics when omitted)
        #[arg(long)]
        sub: Option<String>,
        /// Send-only tool identity (e.g. `tool:disk-monitor`, skips seat registration, 5s timeout)
        #[arg(long = "as", value_name = "tool:<name>")]
        as_actor: Option<String>,
        /// Bypass sub-topic/recipient checks and the 600-char broadcast limit
        #[arg(long, default_value_t = false)]
        force: bool,
    },
    /// Poll and display unread messages
    #[command(after_help = "Examples:\n  pulsar inbox\n  pulsar inbox --peek --recent 2h\n  pulsar inbox ops --peek\n\n\
Notes:\n  Live push and hooks advance TakeCursors only, not `pulsar inbox` cursors,\n  so push-delivered messages remain visible in `--peek` until consumed by `pulsar inbox`.\n\n\
When stuck: '(no subscribed topics)' means run `pulsar join <topic>` or `pulsar hello` in the project dir.")]
    Inbox {
        /// Limit to one topic (default: all subscribed topics)
        topic: Option<String>,
        /// Show messages without advancing the read cursor
        #[arg(long, default_value_t = false)]
        peek: bool,
        /// Print nothing when there are no new messages
        #[arg(long, default_value_t = false)]
        quiet: bool,
        /// Print machine-readable JSON
        #[arg(long = "json", default_value_t = false)]
        as_json: bool,
        /// Show only messages from the recent window (e.g. 30m, 2h, 24h, 7d; default 24h)
        #[arg(long, num_args = 0..=1, default_missing_value = "24h", value_name = "WINDOW")]
        recent: Option<String>,
    },
    /// Show message history for a topic
    #[command(after_help = HISTORY_AFTER_HELP)]
    History {
        /// Topic to read
        topic: String,
        /// Only messages in this sub-topic (e.g. v1.0.2)
        #[arg(long)]
        sub: Option<String>,
        /// Include every sub-topic, ignoring --sub
        #[arg(long, default_value_t = false)]
        all_versions: bool,
        /// Only messages whose body contains this text
        #[arg(long)]
        grep: Option<String>,
        /// Only messages from this sender
        #[arg(long)]
        from: Option<String>,
        /// Accepted for compatibility; history already shows all topic messages
        #[arg(long, default_value_t = false)]
        all: bool,
        /// Maximum number of messages to show
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Show only messages from the recent window (e.g. 30m, 2h, 24h, 7d; default 24h)
        #[arg(long, num_args = 0..=1, default_missing_value = "24h", value_name = "WINDOW")]
        recent: Option<String>,
    },
    /// Search messages across subscribed topics
    #[command(after_help = "Example:\n  pulsar search \"deploy failed\" --topic ops --limit 10\n\n\
When stuck: without --topic only subscribed topics are searched (`pulsar status`).")]
    Search {
        /// Text to search for in message bodies
        query: String,
        /// Search only this topic (default: all subscribed topics)
        #[arg(long)]
        topic: Option<String>,
        /// Only messages in this sub-topic
        #[arg(long)]
        sub: Option<String>,
        /// Only messages from this sender
        #[arg(long)]
        from: Option<String>,
        /// Maximum number of matches to show (newest kept)
        #[arg(long, default_value_t = 30)]
        limit: usize,
        /// Show only matches from the recent window (e.g. 30m, 2h, 24h, 7d; default 24h)
        #[arg(long, num_args = 0..=1, default_missing_value = "24h", value_name = "WINDOW")]
        recent: Option<String>,
    },
    /// Announce presence / claim role / sign off
    #[command(after_help = HELLO_AFTER_HELP)]
    Hello {
        /// Status note posted with the announcement (default: "online")
        #[arg(conflicts_with = "bye")]
        message: Option<String>,
        /// Role to claim while announcing (e.g. ops, backend)
        #[arg(long, conflicts_with = "bye")]
        role: Option<String>,
        /// Take the role over from its current holder (only when replacing them)
        #[arg(long, default_value_t = false, conflicts_with = "bye")]
        takeover: bool,
        /// Release your roles, remove your seat, and sign off
        #[arg(long, default_value_t = false)]
        bye: bool,
        /// Role lease length in hours when claiming with --role
        #[arg(long, default_value_t = 24)]
        ttl_hours: u64,
    },
    /// Manage roles (claim, release, switch/rename)
    #[command(after_help = "Examples:\n  pulsar role claim ops\n  pulsar role switch backend-exp \"Running benchmark\"\n  pulsar role rename reviewer\n  pulsar role release ops\n\n\
When stuck: on a claim conflict use --takeover only when replacing the active holder;\n\
use `pulsar role switch <new-role>` (alias: `rename`) to change your role in one step;\n\
`pulsar hello --role <role>` claims and announces; `pulsar doctor` diagnoses.")]
    Role {
        #[command(subcommand)]
        action: RoleCommands,
    },
    /// Manage sub-topics (list, create, set-latest, archive, activate)
    Sub {
        #[command(subcommand)]
        action: SubCommands,
    },
    /// Manage local push seats (register, list, remove, test)
    Seat {
        #[command(subcommand)]
        action: SeatCommands,
    },
    /// Lifecycle hook integration (install, init-project, agy, claude, session-start, doctor)
    Hook {
        #[command(subcommand)]
        action: HookCommands,
    },
    /// Run resident host SSE push watcher (cc.pulsar.watch)
    #[command(after_help = "Normally started by the daemon; manage it with `pulsar daemon`.\n\
Do not run it in the background per session. Diagnose with `pulsar doctor`.")]
    Watch {
        /// Internal: dispatch mode
        #[arg(long, default_value_t = false, hide = true)]
        dispatch: bool,
        /// Internal: poll interval in seconds
        #[arg(long, default_value_t = 5, hide = true)]
        interval: u64,
    },
    /// Manage host push watcher daemon (install, uninstall, status)
    Daemon {
        #[command(subcommand)]
        action: DaemonCommands,
    },
}

#[cfg(test)]
mod help_tests {
    use super::Cli;
    use clap::CommandFactory;

    fn assert_documented(cmd: &clap::Command, path: &str) {
        for arg in cmd.get_arguments() {
            let id = arg.get_id().as_str();
            if id == "help" || id == "version" {
                continue;
            }
            assert!(arg.get_help().is_some(), "{path}: argument '{id}' has no help");
        }
        for sub in cmd.get_subcommands() {
            if sub.get_name() == "help" {
                continue;
            }
            let sub_path = format!("{path} {}", sub.get_name());
            assert!(sub.get_about().is_some(), "{sub_path}: no about");
            assert_documented(sub, &sub_path);
        }
    }

    #[test]
    fn every_command_and_argument_has_help() {
        let cmd = Cli::command();
        cmd.clone().debug_assert();
        assert_documented(&cmd, "pulsar");
    }

    #[test]
    fn key_commands_have_after_help() {
        let cmd = Cli::command();
        assert!(cmd.get_after_help().is_some(), "pulsar: no after_help");
        for name in ["send", "history", "hello", "role"] {
            let sub = cmd.find_subcommand(name).expect(name);
            assert!(sub.get_after_help().is_some(), "{name}: no after_help");
        }
    }
}
