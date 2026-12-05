# Changelog

All notable changes to `pulsar` are documented in this file.

## [1.2.0] - 2026-12-05

### Added
- JSON-backed topic and official-role catalog (`code/core/topics.json`, overridable via `~/.config/pulsar/topics.json` or `PULSAR_TOPICS_FILE`).
- Send-only tool identities (`--as tool:<name>`) that skip seat/presence registration, use a 5s timeout, and reject replies (`400 tool-send-only`).
- One-target role send (`pulsar send <role> "<message>"`) with automatic `latest` sub-topic resolution on versioned topics.
- `pulsar role switch` (alias: `rename`) to atomically claim a new role, release prior roles, and announce the change.
- Project `SessionStart` hook scaffolding (`pulsar hook init-project [--role <role>]`) with safe JSON merging and `PULSAR_ROLE` env override.

### Changed
- Standardized CLI terminology to `topic` / `host` / `queued` (`pulsar topics`, `--topic`), removing legacy `teams` / `--team`, `pulsar role list`, and `pulsar hello --list`.
- Push notifications and CLI message views display held role names instead of raw session IDs.
- `pulsar update` now guards against semver downgrades unless `--force` is passed.
- Closed LAN / Tailscale host deployment no longer requires `PULSAR_HUB_TOKEN`.
