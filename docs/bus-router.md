# Event-driven push routing (`bus_router.py`)

`agent-bus` remains an append-only durable board (`events/YYYY-MM-DD.jsonl`), so pull-based `busctl.py inbox` always works as the fallback. `bin/bus_router.py` layers **zero-polling push delivery** on top using Linux `inotify` via `systemd.path`.

## How it works

1. `docs/systemd/agent-bus-router.path` watches `~/Projects/agent-bus/events` with `PathModified=`.
2. The moment `publish.py` appends an event, `systemd` triggers `agent-bus-router.service` (`bin/bus_router.py --go`).
3. `bus_router.py` locks `state/router/router.lock`, reads only events strictly after `state/router/cursor.json`, and dispatches matching seats:
   - `work.owed` → `refs.owner` (if that seat is configured in `router.json`)
   - Any topic matching `topic_routes` (exact name or `prefix.*`)
4. Guardrails prevent loops and runaway token spend:
   - Never wakes the event's own `actor` (no self-loops).
   - Deduplicates `(idempotency_key, seat)` in `state/router/delivered.json`.
   - Enforces `max_hops` (default `3`) and `max_wakes_per_window` (default `3` per `300 s` per seat).
   - Dry-run by default (`--go` required to deliver).

## Supported adapters

- `webhook`: HTTP `POST` JSON to `url` or `url_env`, optional `Authorization: Bearer <bearer_env>`.
- `agy_http`: Calls local Antigravity `ConversationService/CreateConversation` over Connect HTTP+JSON.
- `cli_oneshot` / `command`: Spawns a bounded local CLI command (`claude -p`, `grok -p`, or a local bot send command) in the repo directory mapped by `repo_roots`.

## Setup

```bash
mkdir -p ~/.config/agent-bus
cp ~/Projects/agent-bus/examples/router.example.json ~/.config/agent-bus/router.json
# Put webhook URLs / tokens in ~/.config/agent-bus/router.env (chmod 600), never in git.

# 1. Initialize cursor to current EOF so old history is not replayed:
python3 ~/Projects/agent-bus/bin/bus_router.py --init

# 2. Dry-run check:
python3 ~/Projects/agent-bus/bin/bus_router.py

# 3. Install and enable the zero-polling systemd.path watcher:
cp ~/Projects/agent-bus/docs/systemd/agent-bus-router.{path,service} ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now agent-bus-router.path
```
