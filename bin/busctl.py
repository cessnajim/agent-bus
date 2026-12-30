#!/usr/bin/env python3
"""Inspect agent-bus: topics | state | today | tail | stall | owed | coverage | asks-autoclose | inbox | ack | wait | roster | route"""
from __future__ import annotations
import json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402

ROOT = chase.bus_root()
CATALOG = ROOT / "catalog" / "topics.json"
EVENTS = ROOT / "events"
STATE = ROOT / "state"

def main():
    ap = argparse_parser()
    args = ap.parse_args()
    catalog = json.loads(CATALOG.read_text())

    if args.cmd == "topics":
        print(json.dumps({"rules": catalog.get("rules", {}),
            "follow_through": catalog.get("follow_through", {}),
            "topics": {
            k: dict(
                publishers=v.get("publishers"),
                subscribers=v.get("subscribers"),
                must_act=v.get("must_act", v.get("subscribers")),
                **({"must_act_rules": v.get("must_act_rules")} if v.get("must_act_rules") else {}),
                required_refs=v.get("required_refs"),
                done_means=v.get("done_means"),
                state_file=v.get("state_file"),
                **({"chase": v.get("chase")} if v.get("chase") is not None else {}),
            )
            for k, v in catalog["topics"].items()
        }}, indent=2))
        return 0

    if args.cmd == "state":
        path = STATE / f"{args.name}.json"
        if not path.exists():
            print(json.dumps({"status": "empty", "path": str(path)}))
            return 0
        print(path.read_text())
        return 0

    if args.cmd == "asks-autoclose":
        import asks_autoclose
        argv = ["--queue", args.queue, "--events-dir", args.events_dir] + (["--apply"] if args.apply else []) + (["--json"] if args.json else [])
        return asks_autoclose.main(argv)

    if args.cmd == "coverage":
        import buscov
        rep = buscov.build_report(ROOT, days=args.days, lookback=args.lookback)
        print(json.dumps(rep, indent=2, ensure_ascii=False) if args.json else buscov.render_table(rep))
        return 0

    if args.cmd in ("stall", "owed"):
        print(json.dumps(chase.build_stall_report(ROOT), indent=2, ensure_ascii=False))
        return 0

    if args.cmd == "inbox":
        import inbox
        argv = ["--actor", args.actor] + (["--json"] if args.json else [])
        if getattr(args, "ack", False):
            argv.append("--ack")
        if getattr(args, "limit", None) is not None:
            argv += ["--limit", str(args.limit)]
        if getattr(args, "all", False):
            argv.append("--all")
        if getattr(args, "compact", False):
            argv.append("--compact")
        if getattr(args, "since_days", None) is not None:
            argv += ["--since-days", str(args.since_days)]
        return inbox.inbox_main(argv)

    if args.cmd == "ack":
        import inbox
        argv = ["--actor", args.actor] + (["--json"] if args.json else [])
        if getattr(args, "watermark", None):
            argv += ["--watermark", args.watermark]
        if getattr(args, "ts", None):
            argv += ["--ts", args.ts]
        if getattr(args, "topic", None):
            argv += ["--topic", args.topic]
        if getattr(args, "key", None):
            argv += ["--key", args.key]
        if getattr(args, "force", False):
            argv.append("--force")
        return inbox.ack_main(argv)

    if args.cmd == "wait":
        import bus_wait
        argv = ["--actor", args.actor]
        for t in getattr(args, "topic", None) or []:
            argv += ["--topic", t]
        for r in getattr(args, "ref", None) or []:
            argv += ["--ref", r]
        if getattr(args, "after_key", None):
            argv += ["--after-key", args.after_key]
        if getattr(args, "since", None):
            argv += ["--since", args.since]
        if getattr(args, "timeout", None) is not None:
            argv += ["--timeout", str(args.timeout)]
        if getattr(args, "no_lease", False):
            argv.append("--no-lease")
        if getattr(args, "json", False):
            argv.append("--json")
        return bus_wait.wait_main(argv, root=ROOT)

    if args.cmd == "roster":
        import routing
        cfg_path = Path(args.config).expanduser() if getattr(args, "config", None) else None
        rows = routing.build_roster(ROOT, router_config_path=cfg_path)
        if args.json:
            print(json.dumps(rows, indent=2, ensure_ascii=False))
        else:
            print(routing.render_roster_table(rows))
        return 0

    if args.cmd == "route":
        import routing
        cfg_path = Path(args.config).expanduser() if getattr(args, "config", None) else None
        try:
            doc = routing.resolve_route(
                ROOT,
                kind=args.kind,
                repo=args.repo or "",
                actor=args.actor or "",
                router_config_path=cfg_path,
            )
        except ValueError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        if args.json:
            print(json.dumps(doc, indent=2, ensure_ascii=False))
        else:
            print(f"kind: {doc['kind']}")
            print(f"topic: {doc['topic']}")
            print(f"owner: {doc['owner']} ({doc['reason']})")
            print(f"push_enabled: {doc['push_enabled']}")
            if doc.get("publish_template"):
                print(f"publish: {doc['publish_template']}")
            if doc.get("wait_template"):
                print(f"wait: {doc['wait_template']}")
        return 0

    # "today" = the America/Los_Angeles calendar day. Legacy events were filed
    # by Eastern date with -04:00 offsets; events_for_bus_day normalizes them.
    day = getattr(args, "day", None) or chase.bus_now().date().isoformat()
    rows = [
        ev for ev in chase.events_for_bus_day(EVENTS, day)
        if not (getattr(args, "topic", None) and ev.get("topic") != args.topic)
    ]
    if args.cmd == "today":
        print(json.dumps(rows, indent=2, ensure_ascii=False)); return 0
    print(json.dumps(rows[-args.n:], indent=2, ensure_ascii=False)); return 0


def argparse_parser():
    import argparse
    ap = argparse.ArgumentParser(description="Read the agent-bus board")
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("topics")
    p_state = sp.add_parser("state"); p_state.add_argument("name")
    p_today = sp.add_parser("today"); p_today.add_argument("--topic")
    p_today.add_argument("--day", help="PT date YYYY-MM-DD (default: today in America/Los_Angeles)")
    p_tail = sp.add_parser("tail"); p_tail.add_argument("--topic"); p_tail.add_argument("--n", type=int, default=20)
    p_cov = sp.add_parser("coverage", help="Per-publisher liveness: last event, counts, silent flag; Critic PASS with no downstream event")
    p_cov.add_argument("--days", type=int, default=3); p_cov.add_argument("--lookback", type=int, default=7); p_cov.add_argument("--json", action="store_true")
    p_asks = sp.add_parser("asks-autoclose", help="Close jim-asks rows whose PR merge/deploy is on the bus (dry run unless --apply; append-only)")
    p_asks.add_argument("--queue", default="/workspace/jim-asks/queue.jsonl")
    p_asks.add_argument("--events-dir", default=str(EVENTS))
    p_asks.add_argument("--apply", action="store_true")
    p_asks.add_argument("--json", action="store_true")
    sp.add_parser("stall", help="Owed next steps: WS short, Critic PASS without submit/park, open parks")
    sp.add_parser("owed", help="Alias of stall")
    p_inbox = sp.add_parser("inbox", help="Unseen subscribed events plus open work.owed / chase.owed for one actor")
    p_inbox.add_argument("--actor", required=True)
    p_inbox.add_argument("--json", action="store_true")
    p_inbox.add_argument("--ack", action="store_true", help="Ack at the shown watermark after reading")
    p_inbox.add_argument("--limit", type=int, help="Cap the number of events returned")
    p_inbox.add_argument("--all", action="store_true", help="On first run, include the full history")
    p_inbox.add_argument("--compact", action="store_true", help="Return compact event rows")
    p_inbox.add_argument("--since-days", type=int, help="First-run window in days (default 3)")
    p_ack = sp.add_parser("ack", help="Advance one actor's inbox cursor to an inbox watermark")
    p_ack.add_argument("--actor", required=True)
    p_ack.add_argument("--json", action="store_true")
    p_ack.add_argument("--watermark", help="Ack through the watermark token returned by inbox")
    p_ack.add_argument("--ts", help="Ack through the event with this ts")
    p_ack.add_argument("--topic", help="With --key or --ts, pin the cursor to this topic")
    p_ack.add_argument("--key", help="Ack through the event with this idempotency key")
    p_ack.add_argument("--force", action="store_true", help="Allow backwards cursor movement, or recover by acking the bus tail")
    p_wait = sp.add_parser("wait", help="Block via inotify until a matching event arrives (zero polling)")
    p_wait.add_argument("--actor", required=True)
    p_wait.add_argument("--topic", action="append", default=[])
    p_wait.add_argument("--ref", action="append", default=[])
    p_wait.add_argument("--after-key")
    p_wait.add_argument("--since")
    p_wait.add_argument("--timeout", type=float, default=900.0)
    p_wait.add_argument("--no-lease", action="store_true")
    p_wait.add_argument("--json", action="store_true")
    p_roster = sp.add_parser("roster", help="Show compact seat routing directory")
    p_roster.add_argument("--json", action="store_true")
    p_roster.add_argument("--config", help="Optional router.json path for push_enabled status")
    p_route = sp.add_parser("route", help="Resolve target seat, topic, and publish/wait templates for a kind of work")
    p_route.add_argument("--kind", required=True)
    p_route.add_argument("--repo", default="")
    p_route.add_argument("--actor", default="")
    p_route.add_argument("--json", action="store_true")
    p_route.add_argument("--config", help="Optional router.json path for push_enabled status")
    return ap

if __name__ == "__main__":
    sys.exit(main())
