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

## Fallback chains, retries, and specialist relays

A seat may set an ordered `adapters` list (strings or objects with an `adapter` field and overrides).
It takes precedence over the legacy single `adapter`, which remains supported.
Claude Code and Grok CLI try `herdr_pane` first, then `cli_oneshot`.
The Herdr adapter uses `herdr agent prompt <pane> <text>` only for an idle or done matching agent
whose foreground process is that agent. When the event names a repository, the pane must be in that repository.
If Herdr rejects a prompt before sending it, the router falls back. If submission is uncertain
(for example a timeout), the delivery is recorded as a dead letter instead of being sent twice.

Failed live deliveries are stored in `state/router/failed.json` (default limit 200 entries).
There are 4 attempts in total by default, with delays of 60, 120, and 240 seconds.
Every live run retries due entries and delivers new events. `--retry-failed` processes only retries; add `--go` to deliver.
`bus_router.py --config <path> --check-config [--strict-config] [--env-file <path>]` validates adapter structure (fatal) and required env vars / secret hygiene (warnings unless `--strict-config` is passed), and is wired into `agent-bus-router.service` via `ExecStartPre=-`.
Incomplete trailing JSONL lines without a newline pause the cursor until flushed; if a crashed writer leaves a partial line that merges with a later newline-terminated event, the malformed line is logged to stderr and skipped.

`agent-bus-router-retry.timer` runs a full pass every 15 minutes (`OnCalendar=*:0/15`, without `--retry-failed`) while `agent-bus-router.path` handles instant delivery on new events. On a quiet bus, due retries wait for the next 15-minute tick (so four attempts take up to ~45 minutes). After merging unit updates, reinstall and reload:

    cp docs/systemd/agent-bus-router-retry.{service,timer} ~/.config/systemd/user/
    systemctl --user daemon-reload
    systemctl --user enable --now agent-bus-router-retry.timer

The first failure publishes one `alert.router_delivery_failed` event per event and seat.
Failures delivering to Grok Bot or to a specialist relayed through Grok Bot are recorded and logged,
but do not publish an alert (to prevent infinite alert loops). To ensure Grok Bot webhook outages cannot
leave relayed seats silently dark, `bin/webhook_health.py` (also invoked by `bin/bus_watchdog.py`)
independently checks `state/router/failed.json` (ignoring rate-limited deferrals and dead letters older than 48h via `--dead-letter-max-age-hours`) and supports `--probe` for HTTP reachability.

Specialist seats with `relay_via: "Grok Bot"` inherit that seat's webhook settings.
Their payload includes `seat`, `target_agent_id`, `relay_via`, and the original `refs`.

## Ephemeral waiter leases (`busctl.py wait`) and Herdr pane affinity

Interactive and ephemeral CLI sessions should not poll `events/*.jsonl` on a timer.
Run `busctl.py wait` in the background instead:

```bash
~/Projects/agent-bus/bin/busctl.py wait \
  --actor antigravity \
  --topic agent.assist \
  --ref request_id=<slug> --ref action=resolved,blocked_on_jim \
  --after-key agent-assist-<slug>-req \
  --timeout 900
```

- Uses Linux `inotify` (zero polling, zero CPU) and exits `0` printing the matching event JSON (or `124` on timeout).
- Registers a waiter lease in `state/router/router.db` (`waiters` table). When a live or freshly claimed waiter matches an outgoing event for that seat, `bus_router.py` records `handled_by_waiter` and skips spawning a duplicate `cli_oneshot` / `herdr_pane` worker.
- If the waiting session exits, dies, or times out, the lease is removed/ignored and `bus_router.py` falls back to normal seat routing.
- When `publish.py` runs inside Herdr (`HERDR_SESSION` + `HERDR_PANE_ID`), it records `pane_affinity` for `work_id`, `request_id`, and `bug_id`. `_deliver_herdr` prefers that originating pane first when idle/done, then falls back to any matching idle/done pane.

## Self-describing routing directory (`busctl.py roster` / `route`)

`catalog/routing.json` describes seat ownership, repo mappings, and canonical intake routes by intent:

```bash
~/Projects/agent-bus/bin/busctl.py roster
~/Projects/agent-bus/bin/busctl.py route --kind code --repo northidaholabs/pointcloudcraft --actor claude-code
```

`publish.py` accepts `owner=auto` / `owner=triage` on `work.owed` and `helper=auto` / `helper=triage` on `agent.assist`, and rejects unknown owners/helpers with exit `2` instead of writing an unroutable event. See [ephemeral-wait-and-routing.md](ephemeral-wait-and-routing.md) for the full spec.
