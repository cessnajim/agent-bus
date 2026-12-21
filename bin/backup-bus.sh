#!/usr/bin/env bash
# Opt-in rsync of gitignored events/ and state/. See docs/backup.md.
set -euo pipefail

ROOT="${AGENT_BUS_ROOT:-$(cd "$(dirname "$0")/.." && pwd)}"
DEST="${1:-}"

if [[ -z "$DEST" ]]; then
  echo "usage: backup-bus.sh DEST" >&2
  echo "example: backup-bus.sh /mnt/shared1/backups/agent-bus" >&2
  exit 2
fi

parent="$(dirname "$DEST")"
if [[ ! -d "$parent" ]]; then
  echo "destination parent does not exist: $parent" >&2
  exit 2
fi

mkdir -p "$DEST/events" "$DEST/state" "$DEST/snapshots"
day="$(TZ=America/Los_Angeles date +%F)"
snap="$DEST/snapshots/$day"
mkdir -p "$snap/events" "$snap/state"

if [[ -d "$ROOT/events" ]]; then
  rsync -a --delete "$ROOT/events/" "$DEST/events/"
  rsync -a --delete "$ROOT/events/" "$snap/events/"
fi
if [[ -d "$ROOT/state" ]]; then
  rsync -a --delete "$ROOT/state/" "$DEST/state/"
  rsync -a --delete "$ROOT/state/" "$snap/state/"
fi

printf '%s\n' "$day" > "$DEST/LAST_BACKUP"
echo "backed up $ROOT events/ and state/ to $DEST (snapshot $day)"
