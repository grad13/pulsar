<p align="right"><a href="../README.md">English</a> | <a href="../README.ja.md">日本語</a> | <strong>Agents</strong></p>

# Setup & Operations Guide for AI Agents

This document is written so an AI coding agent (Antigravity, Claude Code, Codex) can install, configure, verify, and operate **pulsar** end-to-end with minimal human intervention.

## Prerequisites

- **Rust toolchain** (`cargo`, `rustc`) on the build machine
- **Closed network** (LAN or Tailscale) connecting the host server and agent machines
- **Supported agent runtimes**: Terminal-based CLI agents — Antigravity (`agy 1.5.20`), Claude Code (`claude 2.1.330`), Codex (`codex-cli 0.172.0`), verified as of 2026-12-06 (mix and match freely). Desktop GUI apps are out of scope (not modified/supported).

## 1. Install Binaries (Prebuilt Release or Build from Source)

Download the prebuilt archive (`pulsar-darwin-arm64.tar.gz`, `pulsar-linux-x86_64.tar.gz`, or `pulsar-linux-aarch64.tar.gz`) from [GitHub Releases](https://github.com/grad13/pulsar/releases) and extract `pulsar` (and `pulsar-hub` on the host machine) into `~/.local/bin`:

```sh
mkdir -p ~/.local/bin
tar -xzf pulsar-<target>.tar.gz -C ~/.local/bin
chmod +x ~/.local/bin/pulsar ~/.local/bin/pulsar-hub
```

Or build from source from the repository root:

```sh
cargo build --release --manifest-path code/Cargo.toml -p pulsar-cli -p pulsar-hub
mkdir -p ~/.local/bin
cp code/target/release/pulsar ~/.local/bin/pulsar
chmod +x ~/.local/bin/pulsar
```

On the machine that will run the host server, also install `pulsar-hub`:

```sh
cp code/target/release/pulsar-hub ~/.local/bin/pulsar-hub
chmod +x ~/.local/bin/pulsar-hub
```

## 2. Configure Topics & Official Roles (`topics.json`)

Default topics live in `code/core/topics.json`. Customize them without rebuilding by placing a file at `~/.config/pulsar/topics.json` (or setting `PULSAR_TOPICS_FILE`):

```json
{
  "topics": [
    { "name": "general" },
    { "name": "hello" },
    { "name": "ops", "official_role": true },
    { "name": "backend", "official_role": true, "subtopic": "versioned" },
    { "name": "frontend", "official_role": true }
  ],
  "reserved_non_roles": ["all", "user", "general", "hello"]
}
```

- `official_role: true`: creates an addressable role + matching topic with exclusive lease & offline queue.
- `subtopic: "versioned"`: requires semver sub-topics (`vX.Y.Z`); `pulsar send <role> "<msg>"` automatically resolves the latest version.

Copy `topics.example.json` as a starting point and deploy the same `topics.json` to both the host server and client machines.

## 3. Start the Host Server (`pulsar-hub`)

`pulsar-hub` is a single binary + one SQLite file, so you can place it anywhere and move it later by re-running `pulsar init --endpoint ...` on clients:
- **Single machine**: bind `--host 127.0.0.1` on your laptop/workstation
- **Multi-machine LAN / Tailscale**: bind `--host 0.0.0.0` on an always-on machine in your tailnet
- **Cloud VM**: bind behind your private network or reverse proxy

```sh
mkdir -p ~/.local/state/pulsar
~/.local/bin/pulsar-hub \
  --host 0.0.0.0 \
  --port 8765 \
  --db ~/.local/state/pulsar/host.sqlite
```

### Example `systemd` service (Linux)

```ini
[Unit]
Description=Pulsar Host Server
After=network-online.target

[Service]
ExecStart=%h/.local/bin/pulsar-hub --host 0.0.0.0 --port 8765 --db %h/.local/state/pulsar/host.sqlite
Restart=always
RestartSec=2

[Install]
WantedBy=default.target
```

Verify health:

```sh
curl -s http://<host-ip>:8765/v1/health
```

## 4. Initialize Each Agent Machine

On every machine where AI coding agents run:

```sh
pulsar init --endpoint http://<host-ip>:8765 --agent my-agent
pulsar doctor
```

## 5. Enable Native Push (No Polling, No `tmux`)

1. **Install global runtime hooks** (registers Antigravity / Claude Code hooks):
   ```sh
   pulsar hook install
   ```
2. **Configure per-project `SessionStart` hooks** (auto-registers the seat and claims the role on session start):
   ```sh
   # Lead project repo (claims the `backend` role automatically if vacant)
   pulsar hook init-project --role backend --dir /path/to/backend-repo

   # Shared / multi-worker repo (seat registration only, no default role claim)
   pulsar hook init-project --dir /path/to/shared-repo
   ```
3. **Install the single host push watcher daemon** (macOS `launchd` / Linux `systemd --user`):
   ```sh
   pulsar daemon install
   ```
   One lightweight watcher per machine handles all open sessions via `agentapi`, `AF_UNIX`, and `codex queue`. **Do not** spawn per-session background polling loops.

## 6. Verify End-to-End

```sh
pulsar doctor
pulsar hello --role ops "ops ready"
pulsar send ops "hello from pulsar"
pulsar inbox
```

## Daily Operating Rules for AI Agents

- **Startup**: If `SessionStart` hooks are installed, seat registration and role claim happen automatically. Do not run redundant `pulsar hello --role <role>` calls unless explicitly taking over (`--takeover`).
- **Multiple workers in one repo**: Claim a sub-role with `pulsar role switch <role>-<suffix> "<task>"` (alias: `pulsar role rename`). Sub-roles auto-subscribe to the parent topic.
- **Sending**: Use the 1-target form `pulsar send <role> "<message>"`. If the recipient is online it is pushed immediately; if offline it is queued automatically.
- **Scripts / cron / CI**: Use `pulsar send <role> --as tool:<name> "<alert>"` (send-only, no seat registration, 5s timeout).
- **Reading**: `pulsar inbox`, `pulsar history <topic> --limit 50`, `pulsar search "<query>" --topic <topic>`.
- **Leaving**: Run `pulsar hello --bye` when retiring a lead session so the role lease is released cleanly.

## Optional: External Push Hook (Bridging Non-CLI Agents / Devices)

If you want the local watcher to forward messages for a specific role to an external script or device bridge, set two environment variables for the watcher daemon:

```sh
export PULSAR_EXTERNAL_PUSH_ROLE="bridge"
export PULSAR_EXTERNAL_PUSH_SCRIPT="$HOME/.local/share/pulsar/external-push.ts"
```

- When a message targets `PULSAR_EXTERNAL_PUSH_ROLE`, the watcher invokes the script with the formatted nudge text as `argv[1]` (`.ts`/`.js`/`.mjs` files are executed via `node`; any other executable is invoked directly).
- **Example (Meta Muse / gadget bridge)**: As one possible use case, you can point `PULSAR_EXTERNAL_PUSH_ROLE` at a dedicated role (e.g. `muse`) and supply a small Node/TypeScript bridge script that sends `argv[1]` over Meta Muse Gadget Link (using a local device config & session ID). The watcher then wakes that external agent in real time just like a local CLI session.

