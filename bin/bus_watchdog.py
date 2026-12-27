#!/usr/bin/env python3
"""Cron-less bus watchdog (2026-10-23). Silent when healthy.

  bin/bus_watchdog.py [--days 3] [--json] [--now ISO] [--heartbeat-dir DIR] [--no-systemd] [--no-webhook]

Exit 0 and prints nothing when every publisher is within its threshold, every
Critic PASS lane has a downstream event, no Grok Bot webhook failures are
active, and no systemd user units are failed.
Exit 2 and prints a short summary on any violation.
Exit 1 on a tooling error. Read-only: never writes events or state.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402
import buscov  # noqa: E402

try:
    import webhook_health  # noqa: E402
except ImportError:
    webhook_health = None


def check_failed_user_units(runner=None) -> list[dict[str, str]]:
    """Return failed systemd --user units (empty list if systemctl unavailable)."""
    run_fn = runner or subprocess.run
    try:
        res = run_fn(
            ["systemctl", "--user", "--failed", "--no-legend", "--plain"],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (FileNotFoundError, OSError, subprocess.SubprocessError):
        return []
    if res.returncode != 0:
        return []
    units: list[dict[str, str]] = []
    for line in (res.stdout or "").splitlines():
        s = line.strip()
        if not s:
            continue
        parts = s.split(None, 4)
        if len(parts) < 4:
            continue
        units.append({
            "unit": parts[0],
            "load": parts[1],
            "active": parts[2],
            "sub": parts[3],
            "description": parts[4] if len(parts) > 4 else "",
        })
    return units


def _check_webhook_failures() -> list[dict[str, Any]]:
    if webhook_health is None:
        return []
    failed_path = chase.bus_root() / "state" / "router" / "failed.json"
    if not failed_path.exists():
        return []
    rep = webhook_health.check_health(
        failed_path=failed_path,
        config_path=webhook_health.DEFAULT_CONFIG,
        do_probe=False,
    )
    hits = list(rep.get("webhook_failures") or [])
    for err in rep.get("errors") or []:
        hits.append({"seat": "Grok Bot", "adapter": "webhook", "attempts": 0, "status": "corrupt", "last_error": err})
    return hits


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--lookback", type=int, default=7, help="days of Critic PASS history checked for missing downstream events")
    ap.add_argument("--heartbeat-dir", action="append", default=[], help="extra directory of watch heartbeat *.json files")
    ap.add_argument("--no-systemd", action="store_true", help="skip systemctl --user --failed check")
    ap.add_argument("--no-webhook", action="store_true", help="skip Grok Bot webhook failed.json check")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--now", help="override clock (ISO, tests)")
    args = ap.parse_args(argv)
    try:
        now = chase.parse_ts(args.now) if args.now else None
        hb_dirs = [Path(d) for d in args.heartbeat_dir] if args.heartbeat_dir else None
        rep = buscov.build_report(now=now, days=args.days, lookback=args.lookback, heartbeat_dirs=hb_dirs)
        failed_units: list[dict[str, Any]] = [] if args.no_systemd else check_failed_user_units()
        wh_failures: list[dict[str, Any]] = [] if args.no_webhook else _check_webhook_failures()
    except Exception as exc:  # noqa: BLE001
        print(f"bus_watchdog error: {exc}", file=sys.stderr)
        return 1
    if not rep["silent"] and not rep["missing_downstream"] and not failed_units and not wh_failures:
        return 0
    if args.json:
        payload = {k: rep[k] for k in ("now", "silent", "missing_downstream")}
        payload["failed_user_units"] = failed_units
        payload["webhook_failures"] = wh_failures
        print(json.dumps(payload, indent=2))
        return 2
    t = chase.parse_ts(rep["now"]).strftime("%a %m/%d %H:%M PT")
    print(
        f"BUS WATCHDOG {t}: {len(rep['silent'])} silent, "
        f"{len(rep['missing_downstream'])} unpublished, "
        f"{len(failed_units)} failed user units, "
        f"{len(wh_failures)} webhook failures"
    )
    for r in rep["silent"]:
        last = "never" if not r["last_event"] else buscov._fmt_last(r)
        why = f" (usually: {r['quiet_ok']})" if r.get("quiet_ok") else ""
        print(f"- {r['agent']}: {'never published' if r['age_days'] is None else 'silent %sd' % r['age_days']} (limit {r['threshold_days']}d), last {last}{why}")
    for m in rep["missing_downstream"]:
        print(f"- {m['owner']}: {m['pass_count']} Critic PASS ({m['rule']}, oldest {m['oldest_pass_key']}) with no {'/'.join(m['expected_topics'])} after {m['sla_hours']}h")
    for u in failed_units:
        desc = f" — {u['description']}" if u.get("description") else ""
        print(f"- systemd user unit failed: {u['unit']} ({u['active']}/{u['sub']}){desc}")
    for f in wh_failures:
        print(f"- Grok Bot webhook failure: seat={f['seat']} status={f['status']} attempts={f['attempts']}: {f['last_error']}")
    if rep["silent"] or rep["missing_downstream"]:
        print("Fix: publish the real event (publish.py, note it as a backfill) or set coverage.agents.<name>.snooze_until / exempt in the catalog.")
    return 2


if __name__ == "__main__":
    sys.exit(main())
