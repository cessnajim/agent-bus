#!/usr/bin/env python3
"""Per-actor inbox and ack for agent-bus.

CLI sessions (and any other seat) pull with `busctl.py inbox --actor <name>`
and advance a cursor with `busctl.py ack --actor <name>`. Cursors live in
state/cursors/<slug>.json (runtime, gitignored with the rest of state/).

inbox returns:
  - unseen events on topics the actor subscribes to, after its cursor
  - open work.owed items assigned to the actor (latest work.owed per work_id,
    unless a later work.done names that work_id)
  - open chase.owed rows assigned to the actor (state/owed.json, status=open)

Actor names resolve through the same catalog aliases as publish.py, so
`claude-code` and `Claude Code` share one inbox and one cursor.
"""
from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402

def _root() -> Path:
    return chase.bus_root()


def actor_slug(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", str(name).casefold()).strip("-")
    return slug or "unknown"


def load_catalog(root: Path | None = None) -> dict:
    path = (root or _root()) / "catalog" / "topics.json"
    return json.loads(path.read_text())


def canonical_actor(name, catalog: dict) -> str:
    return chase.canonical_name(name, catalog) or str(name or "").strip()


def cursor_path(actor: str, root: Path | None = None) -> Path:
    root = root or _root()
    return root / "state" / "cursors" / f"{actor_slug(actor)}.json"


def atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".json.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    os.replace(tmp, path)


def load_cursor(actor: str, root: Path | None = None) -> dict | None:
    path = cursor_path(actor, root)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text())
    except json.JSONDecodeError as exc:
        raise SystemExit(f"corrupt cursor file: {path}: {exc}") from exc
    return data if isinstance(data, dict) else None


def load_all_events(events_dir: Path) -> list[dict]:
    rows: list[dict] = []
    if not events_dir.exists():
        return rows
    for path in sorted(events_dir.glob("*.jsonl")):
        rows.extend(chase.read_jsonl(path))
    return chase.order_events(rows)


def _topic_matches(event_topic: str, subscribed: set[str]) -> bool:
    if event_topic in subscribed:
        return True
    head, _, tail = event_topic.partition(".")
    return bool(tail) and tail != "*" and f"{head}.*" in subscribed


def subscribed_topics(catalog: dict, actor: str) -> list[str]:
    actor_c = canonical_actor(actor, catalog)
    out = []
    for topic, meta in (catalog.get("topics") or {}).items():
        if not isinstance(meta, dict):
            continue
        subs = [canonical_actor(s, catalog) for s in (meta.get("subscribers") or [])]
        if actor_c in subs:
            out.append(topic)
    return out


def events_after_cursor(ordered: list[dict], cursor: dict | None) -> list[dict]:
    if not cursor:
        return list(ordered)
    last_ts = cursor.get("last_ts")
    last_topic = cursor.get("last_topic")
    last_key = cursor.get("last_key")
    idx = None
    if last_ts and last_topic and last_key:
        for i, ev in enumerate(ordered):
            if (
                ev.get("ts") == last_ts
                and ev.get("topic") == last_topic
                and ev.get("idempotency_key") == last_key
            ):
                idx = i
                break
    if idx is not None:
        return ordered[idx + 1 :]
    # Cursor identity missing from the log (rewritten history): fall back to ts.
    if not last_ts:
        return list(ordered)
    out = []
    for ev in ordered:
        if chase.event_is_after(ev, {"ts": last_ts, "_seq": cursor.get("last_seq", -1)}):
            out.append(ev)
        elif ev.get("ts") == last_ts and cursor.get("last_seq") is not None:
            if ev.get("_seq", -1) > cursor.get("last_seq"):
                out.append(ev)
    return out


def _strip_seq(ev: dict) -> dict:
    return {k: v for k, v in ev.items() if k != "_seq"}


def open_work_owed(ordered: list[dict], actor: str, catalog: dict) -> list[dict]:
    """Open work.owed items whose current owner is `actor`.

    Latest work.owed for a work_id is the assignment (republish can move owner).
    A later work.done for that work_id closes it, matching chase match=["work_id"].
    """
    actor_c = canonical_actor(actor, catalog)
    latest: dict[str, dict] = {}
    closed: set[str] = set()
    for ev in ordered:
        refs = ev.get("refs") or {}
        work_id = refs.get("work_id")
        if work_id in (None, ""):
            continue
        wid = str(work_id)
        topic = ev.get("topic")
        if topic == "work.owed":
            latest[wid] = ev
            closed.discard(wid)
        elif topic == "work.done" and wid in latest and chase.event_is_after(ev, latest[wid]):
            closed.add(wid)
    items = []
    for wid, ev in latest.items():
        if wid in closed:
            continue
        refs = ev.get("refs") or {}
        owner = canonical_actor(refs.get("owner"), catalog)
        if owner != actor_c:
            continue
        items.append({
            "work_id": wid,
            "owner": owner,
            "repo": refs.get("repo"),
            "done": refs.get("done"),
            "pr": refs.get("pr"),
            "path": refs.get("path"),
            "branch": refs.get("branch"),
            "due": refs.get("due"),
            "brief": refs.get("brief"),
            "from": refs.get("from"),
            "note": ev.get("note"),
            "ts": ev.get("ts"),
            "idempotency_key": ev.get("idempotency_key"),
            "actor": ev.get("actor"),
        })
    items.sort(key=lambda row: (str(row.get("ts") or ""), str(row.get("work_id") or "")))
    return items


def _owed_state(root: Path) -> dict:
    path = root / "state" / "owed.json"
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text())
    except json.JSONDecodeError:
        return {}
    return data if isinstance(data, dict) else {}


def open_chase_owed(ordered: list[dict], actor: str, catalog: dict, root: Path) -> list[dict]:
    """Open chase.owed rows assigned to `actor`.

    Prefer state/owed.json (publish.py apply_owed_row). If that snapshot is
    empty, fold chase.owed events: latest row per stall_id, status=open.
    Owner matching uses catalog aliases.
    """
    actor_c = canonical_actor(actor, catalog)
    owed = _owed_state(root)
    rows_map = owed.get("owed") if isinstance(owed.get("owed"), dict) else {}
    items = []
    if rows_map:
        for stall_id, row in rows_map.items():
            if not isinstance(row, dict) or row.get("status") != "open":
                continue
            owner = canonical_actor(row.get("owner"), catalog)
            if owner != actor_c:
                continue
            items.append({
                "stall_id": str(row.get("stall_id") or stall_id),
                "owed_topic": row.get("owed_topic"),
                "owner": owner,
                "status": row.get("status"),
                "since": row.get("since"),
                "match": row.get("match") or {},
                "expect": row.get("expect") or [],
            })
    else:
        latest: dict[str, dict] = {}
        for ev in ordered:
            if ev.get("topic") != "chase.owed":
                continue
            refs = ev.get("refs") or {}
            stall_id = refs.get("stall_id")
            if stall_id in (None, ""):
                continue
            latest[str(stall_id)] = ev
        for stall_id, ev in latest.items():
            refs = ev.get("refs") or {}
            if refs.get("status") == "cleared":
                continue
            owner = canonical_actor(refs.get("owner"), catalog)
            if owner != actor_c:
                continue
            items.append({
                "stall_id": stall_id,
                "owed_topic": refs.get("owed_topic"),
                "owner": owner,
                "status": refs.get("status") or "open",
                "since": refs.get("since") or ev.get("ts"),
                "match": chase.chase_match_from_refs(refs),
                "expect": chase.split_expect(refs.get("expect"), refs.get("owed_topic")),
            })
    items.sort(key=lambda row: (str(row.get("since") or ""), str(row.get("stall_id") or "")))
    return items


def build_inbox(actor: str, root: Path | None = None, catalog: dict | None = None) -> dict:
    root = root or _root()
    catalog = catalog if catalog is not None else load_catalog(root)
    actor_c = canonical_actor(actor, catalog)
    ordered = load_all_events(root / "events")
    cursor = load_cursor(actor_c, root)
    topics = subscribed_topics(catalog, actor_c)
    topic_set = set(topics)
    unseen = [
        _strip_seq(ev)
        for ev in events_after_cursor(ordered, cursor)
        if _topic_matches(str(ev.get("topic") or ""), topic_set)
    ]
    work = open_work_owed(ordered, actor_c, catalog)
    chase_rows = open_chase_owed(ordered, actor_c, catalog, root)
    return {
        "actor": actor_c,
        "requested": str(actor).strip(),
        "cursor": cursor,
        "cursor_path": str(cursor_path(actor_c, root)),
        "subscribed_topics": topics,
        "events": unseen,
        "work_owed": work,
        "chase_owed": chase_rows,
        "counts": {
            "events": len(unseen),
            "work_owed": len(work),
            "chase_owed": len(chase_rows),
        },
    }


def _find_event(ordered: list[dict], *, ts=None, topic=None, key=None) -> dict | None:
    hits = ordered
    if topic:
        hits = [ev for ev in hits if ev.get("topic") == topic]
    if key:
        hits = [ev for ev in hits if ev.get("idempotency_key") == key]
    if ts:
        hits = [ev for ev in hits if ev.get("ts") == ts]
    return hits[-1] if hits else None


def ack_actor(
    actor: str,
    root: Path | None = None,
    catalog: dict | None = None,
    *,
    ts: str | None = None,
    topic: str | None = None,
    key: str | None = None,
) -> dict:
    """Advance `actor`'s cursor. Missing cursor file is created.

    Default: ack through the latest event on the bus. --ts / --topic / --key
    pin the cursor to a specific event (last match wins).
    """
    root = root or _root()
    catalog = catalog if catalog is not None else load_catalog(root)
    actor_c = canonical_actor(actor, catalog)
    ordered = load_all_events(root / "events")
    target = None
    if ts or topic or key:
        target = _find_event(ordered, ts=ts, topic=topic, key=key)
        if target is None:
            raise SystemExit("ack target not found on the bus")
    elif ordered:
        target = ordered[-1]
    now = chase.bus_now().isoformat(timespec="seconds")
    cursor = {
        "actor": actor_c,
        "slug": actor_slug(actor_c),
        "updated_at": now,
        "last_ts": target.get("ts") if target else None,
        "last_topic": target.get("topic") if target else None,
        "last_key": target.get("idempotency_key") if target else None,
        "last_seq": target.get("_seq") if target else None,
    }
    path = cursor_path(actor_c, root)
    created = not path.exists()
    atomic_write_json(path, cursor)
    return {
        "status": "acked",
        "actor": actor_c,
        "requested": str(actor).strip(),
        "path": str(path),
        "cursor": cursor,
        "created": created,
    }


def inbox_main(argv: list[str] | None = None) -> int:
    import argparse
    ap = argparse.ArgumentParser(description="Unseen subscribed events and open owed work for one actor")
    ap.add_argument("--actor", required=True)
    ap.add_argument("--json", action="store_true", help="JSON output (default; accepted for busctl consistency)")
    args = ap.parse_args(argv)
    print(json.dumps(build_inbox(args.actor), indent=2, ensure_ascii=False))
    return 0


def ack_main(argv: list[str] | None = None) -> int:
    import argparse
    ap = argparse.ArgumentParser(description="Advance one actor's inbox cursor")
    ap.add_argument("--actor", required=True)
    ap.add_argument("--json", action="store_true", help="JSON output (default; accepted for busctl consistency)")
    ap.add_argument("--ts", help="Ack through the event with this ts")
    ap.add_argument("--topic", help="With --key or --ts, pin the cursor to this topic")
    ap.add_argument("--key", help="Ack through the event with this idempotency key")
    args = ap.parse_args(argv)
    print(json.dumps(ack_actor(args.actor, ts=args.ts, topic=args.topic, key=args.key), indent=2, ensure_ascii=False))
    return 0
