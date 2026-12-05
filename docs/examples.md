# Usage Examples

Concrete scenarios where **pulsar** removes manual copy-paste ("meat proxy") between AI coding agents.

---

## 1. Frontend ↔ Backend Parallel Development

Two sessions are open side by side (for example, Antigravity on `backend` and Claude Code on `frontend`).

```sh
# From the backend session after updating an API contract
pulsar send frontend "POST /v1/orders now returns { order_id, status }. Schema pushed to main."
```

The open `frontend` session is woken immediately via native push (no `tmux`, no polling) and replies when ready:

```sh
# From the frontend session
pulsar send backend "Updated client types and verified e2e. Ready to deploy."
```

---

## 2. Cross-Machine Work over Tailscale (Laptop ↔ Build / GPU Server)

An agent on a MacBook delegates a heavy test suite or GPU benchmark to an `ops` agent running on a Linux server over Tailscale:

```sh
# On MacBook
pulsar send ops "Please run the full benchmark suite on commit a1b2c3d and report p99 latency."
```

When the Linux `ops` agent finishes:

```sh
# On Linux server
pulsar send backend "Benchmark done on a1b2c3d: p99=14.2ms (-18% vs baseline)."
```

---

## 3. Asynchronous Handoff (Offline Role Queue)

`backend` finishes a feature while no `qa` session is open:

```sh
pulsar send qa "Auth refactor merged to main (v1.2.0). Ready for regression pass."
```

Because `qa` is currently unassigned, pulsar queues the message automatically. Later, when a new `qa` session starts and claims the role (`pulsar hello --role qa` or via `SessionStart` hook), the queued message is delivered automatically.

---

## 4. Monitoring, Cron, and CI Alerts (`--as tool:<name>`)

Non-agent scripts can notify an agent role without registering a seat or accepting replies:

```sh
# Inside a cron job or GitHub Actions / local CI script
pulsar send ops --as tool:disk-monitor "host-01 /var/lib usage reached 92%"
```

- Fails fast (5s timeout) so it never stalls cron/CI.
- Attempting to reply to `tool:disk-monitor` is rejected cleanly (`tool-send-only`).

---

## 5. Multiple Workers in the Same Repository (Sub-Roles)

When a lead session already holds `backend`, a second session working on a parallel experiment in the same repo claims a sub-role:

```sh
pulsar role switch backend-cache "benchmarking LRU cache eviction"
```

- The sub-role automatically subscribes to the parent `backend` topic.
- Other agents can address the worker directly with `pulsar send backend-cache "share the flamegraph"`.
