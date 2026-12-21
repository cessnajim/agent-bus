# Nightly backup of gitignored bus data

`events/` and `state/` are the live board. Git does not keep them. This backup is **opt-in**. Nothing in this repo installs a timer or writes outside the checkout until Jim enables it on Fedora.

## What to copy

- `events/*.jsonl` — append-only daily log
- `state/*.json` and `state/cursors/*.json` — snapshots and inbox cursors
- `.publish.lock` is runtime only and does not need a copy

Do not commit these paths. They may hold packet paths, emails, or other private refs.

## Destination (pick one)

On Fedora, prefer a private path Jim already mounts:

1. Rembrandt NAS, for example `/mnt/shared1/backups/agent-bus/`
2. A local private directory, for example `$HOME/Backups/agent-bus/`

Create the destination first. The script refuses to run if the destination parent is missing, so a typo cannot silently write into a new tree.

## Manual run

```bash
AGENT_BUS_ROOT="${AGENT_BUS_ROOT:-$HOME/Projects/agent-bus}"
DEST="/mnt/shared1/backups/agent-bus"   # or $HOME/Backups/agent-bus
"$AGENT_BUS_ROOT/bin/backup-bus.sh" "$DEST"
```

The script rsyncs `events/` and `state/` into `$DEST/events` and `$DEST/state`, keeps a dated snapshot under `$DEST/snapshots/YYYY-MM-DD/`, and writes `$DEST/LAST_BACKUP`.

## Optional systemd user timer (Fedora)

Templates live in `docs/systemd/`. They are not enabled by this repo.

```bash
mkdir -p ~/.config/systemd/user
cp ~/Projects/agent-bus/docs/systemd/agent-bus-backup.service ~/.config/systemd/user/
cp ~/Projects/agent-bus/docs/systemd/agent-bus-backup.timer ~/.config/systemd/user/
# Edit DEST= in the service file if the NAS path differs.
systemctl --user daemon-reload
systemctl --user enable --now agent-bus-backup.timer
```

The timer fires nightly and is `Persistent=true`, so a missed run starts after boot. Disable with `systemctl --user disable --now agent-bus-backup.timer`.

## Restore

Stop publishers if you can, then copy a snapshot back:

```bash
rsync -a "$DEST/snapshots/YYYY-MM-DD/events/" "$HOME/Projects/agent-bus/events/"
rsync -a "$DEST/snapshots/YYYY-MM-DD/state/" "$HOME/Projects/agent-bus/state/"
```

Review the restored jsonl before letting agents publish again.
