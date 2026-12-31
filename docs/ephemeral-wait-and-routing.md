# Ephemeral Wait and Self-Describing Routing

**Status:** approved  
**Date:** 2026-12-30  
**Scope:** `agent-bus` (`catalog/routing.json`, `bin/routing.py`, `bin/bus_wait.py`, `bin/router_store.py`, `bin/busctl.py`, `bin/publish.py`, `bin/bus_router.py`, `bin/catalog_check.py`)

## Problem

1. **Polling timers:** Interactive and ephemeral CLI sessions (`Antigravity`, `Claude Code`, `Grok CLI`, and their subagents) have no session-targeted push-back RPC. Because `bus_router.py` routes replies to canonical *seats* instead of waiting *sessions*, waiting chats fall back to recurring timers polling `events/*.jsonl` — and `bus_router.py` can spawn duplicate headless `cli_oneshot` workers for the same reply.
2. **Funnel discovery:** Ephemeral agents have no single compact directory describing which seat owns which domain/repo or how to hand off work. Unknown `refs.owner` / `refs.helper` values are accepted silently at publish time and dropped as `unroutable_owner` in the router.

## Constraints

- Do not edit `catalog/topics.json`; keep routing metadata in `catalog/routing.json`.
- Zero new third-party dependencies (pure Python stdlib + Linux `inotify` via `ctypes`).
- Never break existing `bus_router.resolve_targets_detailed()` semantics for truly unknown owners (`unroutable_owner` must remain intact).
- Never allow `publish.py` pane-affinity recording to fail a publish.
- `router_store._write_state_tx()` must never wipe `waiters` or `pane_affinity` tables.
- Do not touch uncommitted work in the main checkout; develop in a dedicated worktree and deliver via PR.

## Design

### 1. Zero-polling event waiter (`bin/bus_wait.py` + `busctl.py wait`)

CLI:
```text
busctl.py wait --actor <slug-or-seat> [--topic <pattern> ...] [--ref k=v1,v2 ...]
               [--after-key <idempotency_key>] [--since <ISO-8601>]
               [--timeout <seconds>] [--no-lease]
```

- Uses Linux `inotify` (`inotify_init1(IN_NONBLOCK | IN_CLOEXEC)`, `inotify_add_watch` on `events/` for `IN_MODIFY | IN_CLOSE_WRITE | IN_CREATE | IN_MOVED_TO`) paired with `select.select()` for zero-CPU blocking wait. Falls back to a short bounded sleep loop if `inotify_init1` is unavailable.
- Tracks per-file byte offsets and only parses complete `\n`-terminated JSONL lines (incomplete trailing lines wait until flushed).
- `--topic` is repeatable and supports comma-separated values, exact topic match, `prefix.*`, or `*` (default `*`).
- `--ref` is repeatable `k=v1,v2`; every specified key must match one of its values (Python booleans normalized to lowercase `"true"` / `"false"`).
- `--after-key <key>` searches the last 2 days of `YYYY-MM-DD.jsonl` files for `<key>` and considers only events strictly after it. If `<key>` has not appeared yet, it waits for `<key>` and then matches a subsequent event.
- `--since <ISO>` considers only events with timestamp strictly after `<ISO>`.
- Without `--after-key` or `--since`, starts at current EOF of `events/*.jsonl`.
- Exit codes: `0` (prints single matching event JSON to stdout), `124` (timeout), `2` (invalid arguments / unknown actor).

### 2. Waiter leases & router suppression (`bin/router_store.py` + `bin/bus_router.py`)

Two new tables in `state/router/router.db` (untouched by `_write_state_tx()`):

```sql
CREATE TABLE IF NOT EXISTS waiters (
    waiter_id TEXT PRIMARY KEY,
    seat TEXT NOT NULL,
    pid INTEGER NOT NULL,
    topic TEXT NOT NULL,
    match_refs_json TEXT NOT NULL,
    expires_at REAL NOT NULL,
    claimed_event_key TEXT,
    created_at REAL NOT NULL,
    min_event_ts REAL,
    min_file TEXT,
    min_line INTEGER,
    min_lines_json TEXT,
    min_ts_exclusive INTEGER DEFAULT 0,
    pid_start_ticks INTEGER
);
CREATE INDEX IF NOT EXISTS idx_waiters_seat_topic ON waiters(seat, topic);
CREATE INDEX IF NOT EXISTS idx_waiters_expires ON waiters(expires_at);

CREATE TABLE IF NOT EXISTS pane_affinity (
    corr_key TEXT NOT NULL,
    seat TEXT NOT NULL,
    herdr_session TEXT NOT NULL,
    pane_id TEXT NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    PRIMARY KEY (corr_key, seat)
);
CREATE INDEX IF NOT EXISTS idx_pane_affinity_expires ON pane_affinity(expires_at);
```

- Unless `--no-lease` is passed (and at least one `--ref` filter is provided), `busctl.py wait` captures initial scan offsets and per-file line counts (`min_lines_json`, complete `\n`-terminated lines only) and registers its lease **before** the first scan loop iteration runs (or, when `--after-key` has not yet been seen, defers lease registration until the key appears), so the lease has exact lower bounds across recent day files and cannot suppress backlog/retry events or pre-key matches. Waits without `--ref` (including topic-only waits like `--topic work.owed`) observe read-only without registering a lease so they cannot swallow unrelated routed work for the seat. On Linux, `PR_SET_PDEATHSIG` + `getppid()` detection exits cleanly if the parent dies, and a `BrokenPipeError` writing stdout un-claims the row so the router still delivers.
- On match, `busctl.py wait` calls `claim_waiter_match(waiter_id, event_key, grace_seconds=3600.0)` before exiting `0`.
- On timeout, `busctl.py wait` runs one final catch-up scan and claims while the lease is still held, then unregisters only if nothing matched (so the router cannot dispatch the same event in a gap between unregister and final scan).
- On `SIGINT`/`SIGTERM`, `busctl.py wait` raises immediately out of `select()` (PEP 475 safe), unregisters its unclaimed row, and exits `124` without claiming, so the router dispatches normally to the seat.
- `RouterStore.find_matching_waiter(seat, event, now_ts=None)`:
  - If `router.db` does not exist yet, returns `None` without creating the file.
  - Prunes rows with `expires_at <= now`.
  - First returns any row matching `(seat, claimed_event_key == event_key)` (protects against the waiter-exited-before-router-ran race even after the waiter PID is gone).
  - Otherwise checks unclaimed rows for `seat`: validates `_pid_alive(pid)` (exists, not zombie, cmdline matches `busctl`/`bus_wait` when readable), event bounds (`(ev_file, ev_line) > (min_file, min_line)` or `ev_ts >= min_event_ts`), and `_event_matches_waiter(event, topic, match_refs)`. Prunes dead-PID unclaimed rows opportunistically.
- In `bus_router.route_pending()`, right before calling `deliver_to_seat()` (for both new events and due retries):
  - Dry-run: appends `DeliveryResult(..., adapter="waiter", status="dry_run", detail=...)`.
  - Live + **claimed** waiter: marks `delivered_keys[fid]`, resolves retry entry if retrying, appends `DeliveryResult(..., adapter="waiter", status="handled_by_waiter", detail=...)`, and skips `deliver_to_seat()`.
  - Live + **unclaimed** waiter: does **not** mark `delivered_keys[fid]`; queues/updates the entry as `status="retrying"`, `alert_status="waiter_deferred"` with a 10s retry (`next_retry_at`). Once the waiter claims it, the next pass marks `handled_by_waiter`. If the waiter is `SIGKILL`ed or exits without claiming, the next pass sees no live waiter and dispatches immediately without waiting for `next_retry_at`.
- Dead PID or expired lease falls back transparently to normal `herdr_pane` -> `cli_oneshot` delivery.

### 3. Herdr exact pane affinity (`bin/publish.py` + `bin/bus_router.py`)

- After `publish_event()` writes a new event, if both `HERDR_SESSION` and `HERDR_PANE_ID` are set in the environment, best-effort record `pane_affinity` in `state/router/router.db` for each present ref in `("work_id", "request_id", "bug_id")` under key `f"{ref_name}:{ref_value}"` and the event's canonical `actor` seat (TTL 7 days). Any error is swallowed so publishing never fails.
- In `_deliver_herdr(..., state_root=...)`, look up `pane_affinity` for the event's correlation keys and target seat. Sort eligible candidates with `(0 if (session, pane_id) == preferred else 1, 0 if agent_status == "idle" else 1)` so the originating pane is chosen first when idle/done, falling back to any matching idle/done pane if busy or gone.

### 4. Self-describing routing directory (`catalog/routing.json` + `bin/routing.py`)

- `catalog/routing.json` declares:
  - `version`: `1`
  - `triage_seat`: `"Grok Bot"`
  - `seats`: all canonical seats from `catalog/topics.json` with `owns`, `repos`, `intake`
  - `kind_routes`: `account`, `pcc_bug`, `copy_review`, `decision_review`, `code`, `deploy`, `triage` with `topic`, `owner` (`"auto"` or canonical seat), optional `wait_topic`/`wait_refs`, and `template`.
- `bin/catalog_check.py` validates `catalog/routing.json` whenever present (`triage_seat`, every seat key, and every static `kind_routes.*.owner` must exist in `catalog["agents"]`).
- `busctl.py roster [--json] [--config <path>]` outputs a compact table of seats, domains, repos, intake topics, and whether push routing is enabled in router config (never reads or exposes secrets).
- `busctl.py route --kind <kind> [--repo <owner/name>] [--actor <slug>] [--json] [--config <path>]` resolves the exact owner, topic, push status, reason, `publish_template`, and optional `wait_template`. Unknown `--kind` exits `2` listing valid kinds.

### 5. Publish-time target resolution & validation (`bin/publish.py` + `bin/bus_router.py`)

- For `work.owed` with `refs.owner`:
  - `owner=auto` resolves via `routing.resolve_repo_owner(refs.repo)` (falling back to `triage_seat`).
  - `owner=triage` resolves to `triage_seat`.
  - Any owner that does not match a known catalog actor raises `PublishError(..., exit_code=2)` listing valid seats (writes no event).
- For `agent.assist` with `refs.helper`:
  - `helper=auto` / `helper=triage` resolves to `triage_seat`.
  - Any helper that does not match a known catalog actor raises `PublishError(..., exit_code=2)` listing valid seats (writes no event).
- `bus_router.resolve_targets_detailed()` maps explicit `triage` to `triage_seat` (default `"Grok Bot"`), while preserving `unroutable_owner` for truly unknown owners.
- `bus_router.build_prompt()` appends a compact 2-line funnel footer naming `~/Projects/agent-bus/bin/busctl.py route --kind <account|pcc_bug|copy_review|code|triage> [--repo <owner/name>]` and `busctl.py roster`, plus noting that `AGENT_BUS_PARENT_HOP` propagates automatically.

## Acceptance Criteria

1. `busctl.py wait` wakes via `inotify` on a matching event published after startup (exit `0`, prints event JSON, `< 2s`).
2. `busctl.py wait --after-key <req>` matches an already-published reply immediately without race loss.
3. `busctl.py wait` safely waits for an incomplete trailing JSONL line to receive its newline and parses the full event.
4. `busctl.py wait --timeout 0.3` exits `124` and removes its unclaimed waiter row from `router.db`.
5. `bus_router.route_pending()` returns `handled_by_waiter` (permanent `delivered_keys`) for a claimed waiter and `waiter_deferred` (`status="retrying"`, `alert_status="waiter_deferred"`) for an unclaimed live waiter, without invoking `run_cmd`. If the unclaimed waiter is SIGKILLed before claiming, the next `route_pending()` delivers via `run_cmd`.
6. Non-matching ref values on a waiter do NOT suppress routing.
7. A claimed waiter (`claimed_event_key == event_key`, unexpired grace TTL) suppresses routing even after its PID has exited.
8. A dead-PID or expired unclaimed waiter is ignored/pruned and `bus_router` dispatches normally.
9. `publish.py` records `pane_affinity` when `HERDR_SESSION` and `HERDR_PANE_ID` are set; `_deliver_herdr()` prefers that pane when eligible and falls back cleanly otherwise.
10. `catalog_check.py` passes on live `catalog/topics.json` + `catalog/routing.json` and flags invalid seats in a synthetic `routing.json`.
11. `busctl.py roster` and `busctl.py route` support text and `--json`, resolve `code --repo northidaholabs/pointcloudcraft` to `Antigravity` and unmapped repos to `Grok Bot`, and reject unknown `--kind` with exit `2`.
12. `publish.py` resolves `owner=auto`/`triage` and `helper=auto`/`triage`, and rejects unknown `owner`/`helper` with exit `2` without writing an event.
13. `bus_router.resolve_targets_detailed()` resolves `triage` to `Grok Bot` while keeping `unroutable_owner` for truly unknown owners.
14. `bus_router.build_prompt()` includes the funnel footer referencing `busctl.py route` and `busctl.py roster`.
15. `_write_state_tx()` preserves existing `waiters` and `pane_affinity` rows.
