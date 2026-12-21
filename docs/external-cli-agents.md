# External CLI agents

Claude Code, Antigravity, and Grok CLI are coding sessions on Fedora. They are not Grok Bot agents: they have no agent id, nobody can DM them, and they are never flagged silent. They pull the bus.

Catalog: `external_actors` in `catalog/topics.json`. Canonical seats stay `Claude Code`, `Antigravity`, and `Grok CLI`, so `claude-code` and `Claude Code` are the same owner for `work.owed`.

## Pull and ack

```bash
export AGENT_BUS_ROOT="${AGENT_BUS_ROOT:-$HOME/Projects/agent-bus}"
"$AGENT_BUS_ROOT/bin/busctl.py" inbox --actor claude-code --json
"$AGENT_BUS_ROOT/bin/busctl.py" ack --actor claude-code --json
```

`inbox` returns unseen events on that seat's subscribed topics since its cursor, plus open `work.owed` and `chase.owed` items assigned to it. `ack` writes `state/cursors/<slug>.json` (runtime, gitignored with `state/`). The first `inbox` with no cursor file treats every matching event as unseen.

`--actor` accepts the slug or the seat (`claude-code` or `Claude Code`, `grok-cli` or `Grok CLI`).

## Proposed startup/finish rules (draft)

Paste one block into the matching Fedora rules file after Jim reviews it. Do not apply these from this repo.

### `~/.claude/CLAUDE.md` (`--actor claude-code`)

```
## Agent bus (startup / finish)

The shared board is AGENT_BUS_ROOT (default $HOME/Projects/agent-bus). This CLI is pull-only: nobody DMs it.

At session start, before acting in a shared repo:
  export AGENT_BUS_ROOT="${AGENT_BUS_ROOT:-$HOME/Projects/agent-bus}"
  "$AGENT_BUS_ROOT/bin/busctl.py" inbox --actor claude-code --json
Read events, work_owed, and chase_owed. Open work.owed assigned to Claude Code is yours to pick up or to tell Jim about.

On finish: after a real side effect you did yourself (site.pr_opened, site.deployed, work.owed, or work.done), publish that catalog topic with --actor claude-code. Then:
  "$AGENT_BUS_ROOT/bin/busctl.py" ack --actor claude-code --json
Ack even when you published nothing, so the next session only sees new events. Do not edit the catalog. Do not commit events/ or state/.
```

### `~/.gemini/AGENTS.md` (`--actor antigravity`)

```
## Agent bus (startup / finish)

The shared board is AGENT_BUS_ROOT (default $HOME/Projects/agent-bus). This CLI is pull-only: nobody DMs it.

At session start, before acting in a shared repo:
  export AGENT_BUS_ROOT="${AGENT_BUS_ROOT:-$HOME/Projects/agent-bus}"
  "$AGENT_BUS_ROOT/bin/busctl.py" inbox --actor antigravity --json
Read events, work_owed, and chase_owed. Open work.owed assigned to Antigravity is yours to pick up or to tell Jim about.

On finish: after a real side effect you did yourself (site.pr_opened, site.deployed, work.owed, or work.done), publish that catalog topic with --actor antigravity. Then:
  "$AGENT_BUS_ROOT/bin/busctl.py" ack --actor antigravity --json
Ack even when you published nothing, so the next session only sees new events. Do not edit the catalog. Do not commit events/ or state/.
```

### `~/.grok/AGENTS.md` (`--actor grok-cli`)

```
## Agent bus (startup / finish)

The shared board is AGENT_BUS_ROOT (default $HOME/Projects/agent-bus). This CLI is pull-only: nobody DMs it.

At session start, before acting in a shared repo:
  export AGENT_BUS_ROOT="${AGENT_BUS_ROOT:-$HOME/Projects/agent-bus}"
  "$AGENT_BUS_ROOT/bin/busctl.py" inbox --actor grok-cli --json
Read events, work_owed, and chase_owed. Open work.owed assigned to Grok CLI is yours to pick up or to tell Jim about.

On finish: after a real side effect you did yourself (site.pr_opened, site.deployed, work.owed, or work.done), publish that catalog topic with --actor grok-cli. Then:
  "$AGENT_BUS_ROOT/bin/busctl.py" ack --actor grok-cli --json
Ack even when you published nothing, so the next session only sees new events. Do not edit the catalog. Do not commit events/ or state/.
```
