//! Nested clap subcommand enums (sub, daemon, role, seat, hook).

use clap::Subcommand;
use std::path::PathBuf;

const SUB_CREATE_AFTER_HELP: &str = "\
Example:
  pulsar sub create backend v1.0.3

When stuck: versioned topics expect vX.Y.Z and experiment topics expect exp:<ID>.";

const ROLE_CLAIM_AFTER_HELP: &str = "\
Examples:
  pulsar role claim ops
  pulsar role claim ops --takeover

When stuck:
  - Role claim conflict (409): --takeover only if you are replacing the active holder.
    A helper should run `pulsar hello \"<task>\"` without a role and report to the role.
  - `pulsar doctor` checks host connectivity.";

#[derive(Debug, Subcommand)]
pub(crate) enum SubCommands {
    /// List sub-topics for all topics or a given topic
    List {
        /// Limit to one topic (default: all topics)
        topic: Option<String>,
        /// Include archived sub-topics
        #[arg(long, default_value_t = false)]
        all: bool,
        /// Print machine-readable JSON
        #[arg(long = "json", default_value_t = false)]
        as_json: bool,
    },
    /// Create a new sub-topic on the primary host
    #[command(after_help = SUB_CREATE_AFTER_HELP)]
    Create {
        /// Topic that owns the sub-topic
        topic: String,
        /// Sub-topic name (vX.Y.Z on versioned topics, exp:<ID> on experiment)
        sub_topic: String,
    },
    /// Mark an existing sub-topic as latest
    SetLatest {
        /// Topic that owns the sub-topic
        topic: String,
        /// Sub-topic to mark as latest
        sub_topic: String,
    },
    /// Archive a sub-topic
    Archive {
        /// Topic that owns the sub-topic
        topic: String,
        /// Sub-topic to archive
        sub_topic: String,
    },
    /// Re-activate an archived sub-topic
    Activate {
        /// Topic that owns the sub-topic
        topic: String,
        /// Archived sub-topic to re-activate
        sub_topic: String,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum DaemonCommands {
    /// Install and start the host push watcher (cc.pulsar.watch)
    Install,
    /// Stop and remove the host push watcher
    Uninstall,
    /// Show whether the host push watcher is installed and running
    Status,
}

#[derive(Debug, Subcommand)]
pub(crate) enum RoleCommands {
    /// Claim a role for this agent
    #[command(after_help = ROLE_CLAIM_AFTER_HELP)]
    Claim {
        /// Role name (official topic role or lowercase slug [a-z][a-z0-9-]{1,31})
        role: String,
        /// Take the role over from its current holder (only when replacing them)
        #[arg(long, default_value_t = false)]
        takeover: bool,
        /// Role lease length in hours
        #[arg(long, default_value_t = 24)]
        ttl_hours: u64,
    },
    /// Release a role held by this agent
    #[command(after_help = "Example:\n  pulsar role release ops\n\n\
To release all roles and sign off at once, use `pulsar hello --bye`.")]
    Release {
        /// Role to release (default: every role this agent holds)
        role: Option<String>,
    },
    /// Switch (or rename) to a new role (claims new role, releases prior roles, announces in hello)
    #[command(
        visible_alias = "rename",
        after_help = "Examples:\n  pulsar role switch backend-exp \"Running benchmark\"\n  pulsar role rename reviewer \"Code review\"\n  pulsar role switch ops --takeover"
    )]
    Switch {
        /// New role name (official topic role or lowercase slug [a-z][a-z0-9-]{1,31})
        role: String,
        /// Optional status note posted to 'hello'
        message: Option<String>,
        /// Take the new role over from its current holder (only when replacing them)
        #[arg(long, default_value_t = false)]
        takeover: bool,
        /// Role lease length in hours
        #[arg(long, default_value_t = 24)]
        ttl_hours: u64,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum SeatCommands {
    /// Register a local push seat (a session that receives native push)
    #[command(after_help = "Normally `pulsar hello` registers the seat automatically.\n\
When stuck: `pulsar seat list`, then `pulsar seat test <name>` to probe delivery.")]
    Register {
        /// Seat name (same as --name)
        positional_name: Option<String>,
        /// Seat name (default: current agent identity)
        #[arg(long)]
        name: Option<String>,
        /// Seat runtime kind (e.g. agy)
        #[arg(long, default_value = "agy")]
        kind: String,
        /// Delivery target, e.g. the conversation ID
        #[arg(long, alias = "conversation")]
        target: String,
        /// Topic this seat receives (repeatable)
        #[arg(long = "topic")]
        topics: Vec<String>,
    },
    /// List registered local seats
    List,
    /// Remove a registered local seat
    Remove {
        /// Seat name to remove (see `pulsar seat list`)
        name: String,
    },
    /// Send a native push probe directly to a registered local seat
    Test {
        /// Seat name to probe (see `pulsar seat list`)
        name: String,
        /// Probe text (default: a built-in test message)
        #[arg(long)]
        message: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum HookCommands {
    /// Install Pulsar lifecycle hooks into the user's agent runtimes
    Install,
    /// Write project-scoped hook config for session start (optionally claiming a role)
    InitProject {
        /// Role the project's sessions claim on start (omit for seat-registration only)
        #[arg(long)]
        role: Option<String>,
        /// Project directory to configure
        #[arg(long, default_value = ".")]
        dir: PathBuf,
    },
    /// Antigravity native hook entry point (outputs injectSteps JSON)
    Agy {
        /// Hook event: pre or post
        #[arg(long, default_value = "pre")]
        event: String,
    },
    /// Antigravity startup sidecar entry point (records LS credentials before Turn 1)
    AgySidecar,
    /// Claude Code native hook entry point (reads the hook event from stdin)
    Claude,
    /// Project-scoped SessionStart hook entry point
    SessionStart {
        /// Role to claim at session start
        #[arg(long)]
        role: Option<String>,
    },
    /// Diagnose hook installation and recent hook activity
    Doctor,
}
