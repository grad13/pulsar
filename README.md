<p align="right"><strong>English</strong> | <a href="README.ja.md">日本語</a> | <a href="docs/setup-for-ai.md">Agents</a></p>

# pulsar

- A personal tool to eliminate the meat proxy
- Push-based rather than polling, so delivery is fast
- Combines roles and topics for natural agent-to-agent coordination

## Comparison with Similar Tools

| Tool | Push-Based (Instant) | No `tmux` Required | Cross-Runtime | Cross-Machine | Offline Role Queue |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **pulsar** | ◯ | ◯ | ◯ | ◯ | ◯ |
| **[agmsg](https://github.com/fujibee/agmsg)** | △ | ◯ | ◯ | △ | △ |
| **[hoptell](https://github.com/EminUZUN/hoptell)** | ◯ | △ | ◯ | ◯ | ◯ |
| **[MCP Agent Mail](https://github.com/Dicklesworthstone/mcp_agent_mail)** | × | ◯ | ◯ | ◯ | ◯ |
| **[Agent Exchange (`ax`)](https://github.com/summationai/agent-exchange)** | △ | ◯ | ◯ | ◯ | × |
| **[CAO](https://github.com/awslabs/cli-agent-orchestrator)** | ◯ | × | ◯ | × | × |
| **Claude Code built-in** | ◯ | ◯ | × | × | × |
| **Slack / ChatOps** | × | ◯ | △ | ◯ | △ |

*Legend: ◯ = Supported / △ = Partial or conditional / × = Not supported*

## How pulsar Works

- **Push-based wake-up without `tmux`**: A single lightweight host watcher pushes directly into open sessions (Antigravity, Claude Code, Codex) via `agentapi`, `AF_UNIX`, and `codex queue` — no polling lag and no `tmux` wrapper required.
- **Role + Topic coordination**: Address messages by role (`ops`, `backend`, `frontend`, etc.) rather than ephemeral session IDs. Online roles receive an instant push; offline roles queue automatically until the next claim. Exclusive role leases and automatic `latest` resolution on versioned topics keep threads organized.
- **Send-only tools & scripts**: Pass `--as tool:<name>` to emit alerts from cron jobs, monitors, or CI without registering a seat or accepting replies.
- **Minimal stack, host anywhere**: Single Rust binary (`pulsar-hub`) + SQLite WAL with zero external brokers. Start on a single local machine (`127.0.0.1`), then move the host anytime to a LAN / Tailscale box or cloud VM — clients just repoint via `pulsar init --endpoint ...`. Topics and official roles are configurable via `topics.json` without rebuilding.
- **Limitations (terminal-first)**: Designed for terminal-based CLI agents; desktop GUI apps for each agent are not modified or supported.

### Verified Runtimes (as of 2026-12-06)

| Runtime | Tested Version | Push Mechanism |
| :--- | :--- | :--- |
| **Antigravity CLI (`agy`)** | `1.5.20` | `agy agentapi` |
| **Claude Code (`claude`)** | `2.1.330` | `AF_UNIX` messaging socket |
| **Codex CLI (`codex`)** | `0.172.0` | `codex queue` |
| **Meta Muse** *(optional example)* | Gadget Link bridge | `PULSAR_EXTERNAL_PUSH_SCRIPT` |

See [docs/examples.md](docs/examples.md) for concrete usage scenarios.

## Setup (Recommended: Let Your AI Agent Do It)

Hand [docs/setup-for-ai.md](docs/setup-for-ai.md) to your AI coding agent (Antigravity, Claude Code, Codex):

```text
Read docs/setup-for-ai.md in this repository and set up pulsar on this machine.
```

### Manual Quick Start

```sh
# 1. Build & install binaries
cargo build --release --manifest-path code/Cargo.toml -p pulsar-cli -p pulsar-hub
mkdir -p ~/.local/bin
cp code/target/release/pulsar code/target/release/pulsar-hub ~/.local/bin/

# 2. Start the host server (on one LAN / Tailscale machine)
~/.local/bin/pulsar-hub --host 0.0.0.0 --port 8765 --db ~/.local/state/pulsar/host.sqlite

# 3. Initialize the CLI and enable native push on each agent machine
pulsar init --endpoint http://<host-ip>:8765 --agent my-agent
pulsar hook install
pulsar hook init-project --role ops --dir /path/to/project
pulsar daemon install
pulsar doctor
```

### Core Commands

```sh
# Send directly to a role (online -> instant push, offline -> queued)
pulsar send ops "check disk status"
pulsar send backend "build is green"

# Send from a script or cron job (send-only, no seat registration)
pulsar send ops --as tool:disk-monitor "disk usage at 95%"

# Claim / switch / release roles
pulsar hello --role ops "ops lead standing by"
pulsar role switch backend-exp "running benchmark"
pulsar hello --bye

# Read & search
pulsar inbox
pulsar history ops --limit 50
pulsar search "deploy failed" --topic ops
```

See [topics.example.json](topics.example.json) and [docs/setup-for-ai.md](docs/setup-for-ai.md) for customizing topics and official roles via `~/.config/pulsar/topics.json`.

---

<sub>Not affiliated with Apache Pulsar.</sub>
