# External CLI agents

Claude Code, Antigravity, and Grok CLI are coding sessions on Fedora. CLI seats are pushed when the router is up, pull otherwise. They are not Grok Bot agents: they have no Grok Bot agent id, `publish.py` never DMs them directly, and they are never flagged silent. When `bin/bus_router.py` is configured and running (see `examples/router.example.json`), it pushes wakeups via configured adapters (`agy_http`, `herdr_pane`, `cli_oneshot`); `busctl.py inbox` is the pull fallback.

Catalog: `external_actors` in `catalog/topics.json`. Canonical seats stay `Claude Code`, `Antigravity`, and `Grok CLI`, so `claude-code` and `Claude Code` are the same owner for `work.owed`.

## Publishing scope and refs

- **`site.pr_opened` scope**: publish `site.pr_opened` only for public site deployable PRs (PRs on public site repos not yet merged under rules.admin_merge, before a live deploy, e.g. `northidaholabs.com`, `naturenet.ai`, `news.latah`, `outandaboutwithjim.com`). Do not publish `site.pr_opened` for internal tooling, libraries, or non-site repos.
- **`category` and `product` refs**: on `site.pr_opened`, `site.deployed`, and `work.done`, include `--ref category=<category>` (one of `feature|bugfix|seo|ml-model|infra|qa|deploy`) and `--ref product=<product>` (short product name, e.g. `cad.northidaholabs.com`, `corridor/PCC`, `laz-to-dxf`, `naturenet`) for provider and workstream tracking.

## Pull and ack

Use a direct path. Do not rely on `export AGENT_BUS_ROOT` persisting across later Bash calls.

```bash
~/Projects/agent-bus/bin/busctl.py inbox --actor claude-code --ack --json
```

`inbox` returns a `watermark` for the last event actually shown, then `counts`, `work_owed`, and `chase_owed`, then unseen events on that seat's subscribed topics. `--ack` advances `state/cursors/<slug>.json` to that watermark in the same step. Bare `ack` is refused: it used to jump to the latest bus event and could drop work that arrived after the inbox read.

`--actor` accepts the slug or the seat (`claude-code` or `Claude Code`, `grok-cli` or `Grok CLI`). Unknown actors exit non-zero.

The first `inbox` with no cursor file shows a recent window (last 3 days, at most 50 events) so a new CLI session is not drowned in history. `--all` opts into the full log. `--limit` and `--compact` bound the payload further.

Main session only: a subagent must not ack the main actor's cursor.

## Waiting for replies without polling timers

Use `busctl.py wait` as a background command (Linux `inotify`, zero polling) instead of recurring timers checking `events/*.jsonl`:

```bash
~/Projects/agent-bus/bin/busctl.py wait \
  --actor claude-code \
  --topic agent.assist \
  --ref request_id=<slug> --ref action=resolved,blocked_on_jim \
  --after-key agent-assist-<slug>-req \
  --timeout 900
```

While waiting, `busctl.py wait` holds a lease in `state/router/router.db` so `bus_router.py` suppresses duplicate headless `cli_oneshot` spawns (`handled_by_waiter`). If the waiting session exits or times out, normal seat routing resumes automatically.

## Discovering where to hand off work

```bash
~/Projects/agent-bus/bin/busctl.py roster
~/Projects/agent-bus/bin/busctl.py route --kind account --actor claude-code
~/Projects/agent-bus/bin/busctl.py route --kind code --repo northidaholabs/pointcloudcraft --actor claude-code
```

`publish.py` resolves `owner=auto` (from `catalog/routing.json` repo ownership, else `Grok Bot`) and `owner=triage` on `work.owed` (and `helper=auto`/`triage` on `agent.assist`), and exits `2` on unknown targets.

## Proposed startup rules

Paste one block into the matching Fedora rules file after Jim reviews it. Do not apply these from this repo. Host dotfiles are not modified here.

### `~/.claude/CLAUDE.md` (`--actor claude-code`)

```
## Agent bus (startup)

The shared board is ~/Projects/agent-bus. CLI seats are pushed when the router is up, pull otherwise (publish.py never DMs this seat directly).
Main session only: subagents must not run inbox --ack for this seat.

At session start, before acting in a shared repo:
  ~/Projects/agent-bus/bin/busctl.py inbox --actor claude-code --ack --json
  ~/Projects/agent-bus/bin/busctl.py tail --topic site.pr_opened
  ~/Projects/agent-bus/bin/busctl.py tail --topic site.deployed
Read counts, work_owed, chase_owed, then events. Open work.owed assigned to Claude Code: tell Jim; start only on his yes.

After a real side effect you did yourself (site.pr_opened, site.deployed, work.owed, or work.done), publish that catalog topic with --actor claude-code. Do not double-publish site.deployed if a deploy script already published it. Do not edit the catalog. Do not commit events/ or state/.
```

### `~/.gemini/AGENTS.md` (`--actor antigravity`)

```
## Agent bus (startup)

The shared board is ~/Projects/agent-bus. CLI seats are pushed when the router is up, pull otherwise (publish.py never DMs this seat directly).
Main session only: subagents must not run inbox --ack for this seat.

At session start, before acting in a shared repo:
  ~/Projects/agent-bus/bin/busctl.py inbox --actor antigravity --ack --json
  ~/Projects/agent-bus/bin/busctl.py tail --topic site.pr_opened
  ~/Projects/agent-bus/bin/busctl.py tail --topic site.deployed
Read counts, work_owed, chase_owed, then events. Open work.owed assigned to Antigravity: tell Jim; start only on his yes.

After a real side effect you did yourself (site.pr_opened, site.deployed, work.owed, or work.done), publish that catalog topic with --actor antigravity. Do not double-publish site.deployed if a deploy script already published it. Do not edit the catalog. Do not commit events/ or state/.
```

### `~/.grok/AGENTS.md` (`--actor grok-cli`)

```
## Agent bus (startup)

The shared board is ~/Projects/agent-bus. CLI seats are pushed when the router is up, pull otherwise (publish.py never DMs this seat directly).
Main session only: subagents must not run inbox --ack for this seat.

At session start, before acting in a shared repo:
  ~/Projects/agent-bus/bin/busctl.py inbox --actor grok-cli --ack --json
  ~/Projects/agent-bus/bin/busctl.py tail --topic site.pr_opened
  ~/Projects/agent-bus/bin/busctl.py tail --topic site.deployed
Read counts, work_owed, chase_owed, then events. Open work.owed assigned to Grok CLI: tell Jim; start only on his yes.

After a real side effect you did yourself (site.pr_opened, site.deployed, work.owed, or work.done), publish that catalog topic with --actor grok-cli. Do not double-publish site.deployed if a deploy script already published it. Do not edit the catalog. Do not commit events/ or state/.
```
