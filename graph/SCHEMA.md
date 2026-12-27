# Agent Graph (in-memory SQLite)

An in-memory SQLite database built on the fly from the agent bus (`events/*.jsonl`, `catalog/topics.json`) plus an optional snapshot of the Jim asks queue. The bus is the sole source of truth: every `graphq.py` invocation reads the current log directly with zero staleness, zero external dependencies (Python stdlib `sqlite3` only), zero credentials, and no background container or timer.

## Running

- Named queries: `$AGENT_BUS_ROOT/bin/graphq.py list`, then `graphq.py <name> [--param k=v] [--json]`.
- Ad hoc read-only SQL: `graphq.py --sql 'SELECT label, count(*) AS n FROM subjects GROUP BY label'` (`PRAGMA query_only = ON`).
- `--cypher` was retired along with Neo4j; passing it exits with a message pointing to `--sql`.
- Optional overrides: `--bus-root PATH` (default `$AGENT_BUS_ROOT`), `--asks PATH` (default `~/.local/share/agent-graph/inputs/jim-asks-queue.jsonl`).
- Health/counts check: `python3 graph/load_bus.py [--bus-root PATH]`.

## Schema

| Table | Purpose |
|---|---|
| `events` | Every bus event (`uid = sha1(topic|key|ts)`), with `subject_label`, `subject_uid`, and `next_uid` forming per-subject `NEXT` chains. |
| `subjects` | Single polymorphic table for all event subjects (`Job`, `Asset`, `Post`, `AssetBatch`, `Prospect`, `Opportunity`, `Expense`, `CertWeek`, `Finding`, `Trip`, `AdobeReview`). |
| `applications` | Derived FTE application lifecycle (`submitted`, `rejected`, `parked`, `not_submitted`) + `application_cv_versions`, `application_reject_reasons`, `application_park_reasons`. |
| `critic_reviews` | Writing Critic PASS records linked to their `events` and `subjects` rows. |
| `agents`, `topics`, `topic_publishers`, `topic_subscribers`, `topic_must_act` | Roster and catalog v8 wiring (`kind`: `agent`, `system`, `flow`). |
| `asks` | Current snapshot of the Jim asks queue (`waiting_on_jim = 1` for `open`/`waiting-essays`/`pending`). |
| `days`, `companies`, `cv_versions`, `reject_reasons`, `park_reasons`, `vendors`, `entities` | Lookup dimensions (used by `graph_counts` and ad hoc SQL). |

## Deduplicated policy queries

Three queries delegate to the canonical policy helpers in `bin/buscov.py` and `bin/chase.py` so liveness and stall rules live in one place:

- `agents_silent` -> `bin/buscov.py` (`agent_rows`, `context_log_liveness`, `weekdays_only`, `opportunity_driven`, `on_request`, `exempt`, `snooze_until`).
- `critic_pass_not_submitted` -> `bin/chase.py` (`is_submit_ready_pass`, `non_agent_submit_pass_reason`, `companies_compatible`, `roles_compatible`, `canonical_source_id`).
- `stalls` -> `bin/chase.py` (catalog `chase` rules, `is_master_cv_pass`, `non_agent_submit_pass_reason`, `_trigger_cleared`).

Query catalog: `graph/queries.sql`.

## Retiring the legacy Neo4j host setup

After merging this change and pulling `main` on Fedora, stop and remove the legacy Neo4j quadlet, timer, venv, data, and credentials:

```bash
systemctl --user disable --now agent-graph-load.timer agent-graph-load.service agent-graph.service
rm -f ~/.config/systemd/user/agent-graph-load.timer ~/.config/systemd/user/agent-graph-load.service ~/.config/containers/systemd/agent-graph.container
systemctl --user daemon-reload
podman rm -f agent-graph 2>/dev/null || true
podman rmi docker.io/library/neo4j:5-community 2>/dev/null || true
rm -rf ~/.local/share/agent-graph/{data,logs,venv,last_load.json,load.lock} ~/.config/agent-graph
```

Keep `~/.local/share/agent-graph/inputs/jim-asks-queue.jsonl` if `asks_waiting_on_jim` is still used.
