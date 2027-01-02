#!/usr/bin/env python3
"""Per-actor inbox and ack for agent-bus.

CLI sessions (and any other seat) pull with `busctl.py inbox --actor <name>`
and advance a cursor with `busctl.py ack --actor <name> --watermark <token>`.
Cursors live in state/cursors/<slug>.json (runtime, gitignored with the rest
of state/).

inbox returns:
  - a watermark token for the last event actually shown
  - unseen events on topics the actor subscribes to, after its cursor
  - open work.owed items assigned to the actor (latest work.owed per work_id,
    unless a later work.done names that work_id)
  - open chase.owed rows assigned to the actor (state/owed.json, any
    non-cleared status including nudged)

Bare `ack` is refused: it used to jump to ordered[-1] and could drop events
that arrived after inbox was read. Pass the inbox watermark, or use
`inbox --ack` to read and ack the shown watermark in one step.

Actor names resolve through the same catalog aliases as publish.py, so
`claude-code` and `Claude Code` share one inbox and one cursor. Unknown
actors are rejected.
"""
from __future__ import annotations

import json
import os
import re
import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402

CURSOR_DIR_MODE = 0o755
CURSOR_FILE_MODE = 0o644
FIRST_RUN_DAYS = 3
FIRST_RUN_LIMIT = 50
WATERMARK_EMPTY = "empty"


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


def known_actor_names(catalog: dict) -> set[str]:
    names: set[str] = set()
    names.update(str(n) for n in (catalog.get("agents") or {}))
    cov = catalog.get("coverage") or {}
    names.update(str(n) for n in (cov.get("agents") or {}))
    names.update(str(n) for n in (cov.get("system_actors") or []))
    for slug, meta in ((catalog.get("external_actors") or {}).get("actors") or {}).items():
        names.add(str(slug))
        if isinstance(meta, dict):
            if meta.get("seat"):
                names.add(str(meta["seat"]))
            for alias in meta.get("aliases") or []:
                names.add(str(alias))
    for alias, canon in (cov.get("actor_aliases") or {}).items():
        names.add(str(alias))
        names.add(str(canon))
    return names


def require_known_actor(name, catalog: dict) -> str:
    raw = str(name or "").strip()
    if not raw:
        raise SystemExit("unknown actor: empty --actor")
    canon = canonical_actor(raw, catalog)
    known = known_actor_names(catalog)
    known_canon = {canonical_actor(n, catalog) for n in known}
    if canon in known_canon or raw in known or canon in known:
        return canon
    raise SystemExit(
        f"unknown actor {raw!r}. Use a catalog seat, alias, or external CLI slug "
        f"(for example claude-code, Claude Code, grok-cli)."
    )


def cursor_path(actor: str, root: Path | None = None) -> Path:
    root = root or _root()
    return root / "state" / "cursors" / f"{actor_slug(actor)}.json"


def _ensure_cursor_dir(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(path.parent, CURSOR_DIR_MODE)
    except OSError:
        pass
    state_dir = path.parent.parent
    if state_dir.name == "state" and state_dir.exists():
        try:
            os.chmod(state_dir, CURSOR_DIR_MODE)
        except OSError:
            pass


def atomic_write_json(path: Path, data: dict) -> None:
    _ensure_cursor_dir(path)
    tmp = path.with_suffix(f".json.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    os.chmod(tmp, CURSOR_FILE_MODE)
    os.replace(tmp, path)
    os.chmod(path, CURSOR_FILE_MODE)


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


def encode_watermark(ev: dict | None) -> str:
    if not ev:
        return WATERMARK_EMPTY
    payload = {
        "ts": ev.get("ts"),
        "topic": ev.get("topic"),
        "key": ev.get("idempotency_key"),
        "seq": ev.get("_seq"),
    }
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


def decode_watermark(token: str | None) -> dict | None:
    if token in (None, "", WATERMARK_EMPTY):
        return None
    raw = str(token).strip()
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"invalid watermark: {exc}") from exc
    if not isinstance(data, dict):
        raise SystemExit("invalid watermark: expected a JSON object or 'empty'")
    if not data.get("ts") or not data.get("topic") or not data.get("key"):
        raise SystemExit("invalid watermark: ts, topic, and key are required")
    return data


def event_identity(ev: dict | None) -> tuple:
    if not ev:
        return ("", "", "", -1)
    return (
        str(ev.get("ts") or ""),
        str(ev.get("topic") or ""),
        str(ev.get("idempotency_key") or ev.get("key") or ""),
        int(ev.get("_seq") if ev.get("_seq") is not None else ev.get("seq") if ev.get("seq") is not None else -1),
    )


def find_watermark_event(ordered: list[dict], mark: dict | None) -> dict | None:
    if not mark:
        return None
    ts, topic, key = mark.get("ts"), mark.get("topic"), mark.get("key")
    seq = mark.get("seq")
    hits = [
        ev for ev in ordered
        if ev.get("ts") == ts and ev.get("topic") == topic and ev.get("idempotency_key") == key
    ]
    if seq is not None:
        for ev in hits:
            if ev.get("_seq") == seq:
                return ev
    return hits[-1] if hits else None


def cursor_event(ordered: list[dict], cursor: dict | None) -> dict | None:
    if not cursor or not cursor.get("last_ts"):
        return None
    return find_watermark_event(ordered, {
        "ts": cursor.get("last_ts"),
        "topic": cursor.get("last_topic"),
        "key": cursor.get("last_key"),
        "seq": cursor.get("last_seq"),
    })


def compare_events(left: dict | None, right: dict | None) -> int:
    """-1 if left is before right, 0 if same position, 1 if left is after right."""
    if left is None and right is None:
        return 0
    if left is None:
        return -1
    if right is None:
        return 1
    if left.get("_seq") is not None and right.get("_seq") is not None:
        if left["_seq"] < right["_seq"]:
            return -1
        if left["_seq"] > right["_seq"]:
            return 1
        return 0
    if chase.event_is_after(left, right):
        return 1
    if chase.event_is_after(right, left):
        return -1
    return 0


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
    # Derived close (Jim 2027-01-01): a later Writing Critic verdict on the same
    # review closes a Writing Critic work.owed item even without work.done.
    closed |= chase.wc_verdict_closed_ids(ordered)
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


def _owed_snapshot(root: Path) -> dict | None:
    """Return owed.json contents, or None when the snapshot file is absent.

    An empty map `{}` is a real snapshot: proof-cleared rows must not be
    resurrected by folding chase.owed events.
    """
    path = root / "state" / "owed.json"
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text())
    except json.JSONDecodeError:
        return {}
    return data if isinstance(data, dict) else {}


def _row_is_open(status) -> bool:
    return str(status or "open").strip().casefold() != "cleared"


def open_chase_owed(ordered: list[dict], actor: str, catalog: dict, root: Path) -> list[dict]:
    """Open chase.owed rows assigned to `actor`.

    Prefer state/owed.json (publish.py apply_owed_row). Fall back to folding
    chase.owed events only when that snapshot file is absent. Any non-cleared
    status (open, nudged, ...) is still owed.
    """
    actor_c = canonical_actor(actor, catalog)
    snapshot = _owed_snapshot(root)
    items = []
    if snapshot is not None:
        rows_map = snapshot.get("owed") if isinstance(snapshot.get("owed"), dict) else {}
        if not rows_map and snapshot and "owed" not in snapshot:
            # File exists as a bare map of stall_id -> row, or as {}.
            if all(isinstance(v, dict) for v in snapshot.values()) and snapshot:
                rows_map = snapshot
        for stall_id, row in rows_map.items():
            if not isinstance(row, dict) or not _row_is_open(row.get("status")):
                continue
            owner = canonical_actor(row.get("owner"), catalog)
            if owner != actor_c:
                continue
            items.append({
                "stall_id": str(row.get("stall_id") or stall_id),
                "owed_topic": row.get("owed_topic"),
                "owner": owner,
                "status": row.get("status") or "open",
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
            if not _row_is_open(refs.get("status")):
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


def _first_run_cutoff(now=None):
    now = now or chase.bus_now()
    return now - timedelta(days=FIRST_RUN_DAYS)


def _in_first_run_window(ev: dict, cutoff) -> bool:
    parsed = chase.parse_ts(ev.get("ts"))
    if parsed is None:
        return True
    return parsed >= cutoff


def _compact_event(ev: dict) -> dict:
    return {
        "topic": ev.get("topic"),
        "ts": ev.get("ts"),
        "idempotency_key": ev.get("idempotency_key"),
        "actor": ev.get("actor"),
        "note": ev.get("note"),
    }


def build_inbox(
    actor: str,
    root: Path | None = None,
    catalog: dict | None = None,
    *,
    limit: int | None = None,
    all_history: bool = False,
    compact: bool = False,
    since_days: int | None = None,
) -> dict:
    root = root or _root()
    catalog = catalog if catalog is not None else load_catalog(root)
    actor_c = require_known_actor(actor, catalog)
    ordered = load_all_events(root / "events")
    cursor = load_cursor(actor_c, root)
    topics = subscribed_topics(catalog, actor_c)
    topic_set = set(topics)
    after = events_after_cursor(ordered, cursor)
    first_run = cursor is None
    skipped_before_window = 0
    window_days = None
    if first_run and not all_history:
        window_days = FIRST_RUN_DAYS if since_days is None else max(int(since_days), 0)
        cutoff = chase.bus_now() - timedelta(days=window_days)
        kept = []
        for ev in after:
            if _in_first_run_window(ev, cutoff):
                kept.append(ev)
            else:
                skipped_before_window += 1
        after = kept
    unseen_full = [ev for ev in after if _topic_matches(str(ev.get("topic") or ""), topic_set)]
    cap = limit
    if cap is None and first_run and not all_history:
        cap = FIRST_RUN_LIMIT
    truncated = 0
    shown = unseen_full
    if cap is not None and cap >= 0 and len(unseen_full) > cap:
        truncated = len(unseen_full) - cap
        shown = unseen_full[:cap]
    unseen = [_compact_event(_strip_seq(ev)) if compact else _strip_seq(ev) for ev in shown]
    if shown:
        watermark_ev = shown[-1]
    elif first_run and ordered and not all_history:
        # Nothing subscribed in the first-run window: still pin the bound so
        # skipped history does not flood the next inbox.
        watermark_ev = ordered[-1]
    elif cursor:
        watermark_ev = cursor_event(ordered, cursor)
    else:
        watermark_ev = None
    work = open_work_owed(ordered, actor_c, catalog)
    chase_rows = open_chase_owed(ordered, actor_c, catalog, root)
    # counts / owed lists come before events so a truncated consumer still
    # sees work that is owed even when the event list is cut off.
    return {
        "actor": actor_c,
        "requested": str(actor).strip(),
        "cursor": cursor,
        "cursor_path": str(cursor_path(actor_c, root)),
        "subscribed_topics": topics,
        "watermark": encode_watermark(watermark_ev),
        "first_run": first_run,
        "window": {
            "since_days": window_days,
            "limit": cap,
            "skipped_before_window": skipped_before_window,
            "truncated": truncated,
            "compact": compact,
        },
        "counts": {
            "events": len(unseen),
            "work_owed": len(work),
            "chase_owed": len(chase_rows),
        },
        "work_owed": work,
        "chase_owed": chase_rows,
        "events": unseen,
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
    watermark: str | None = None,
    force: bool = False,
) -> dict:
    """Advance `actor`'s cursor to a watermark or explicit event.

    Bare ack (no watermark / ts / key) is refused so a later event cannot be
    skipped. --force without a pin still acks through the latest bus event,
    for recovery only. Cursor movement is monotonic unless --force.
    """
    root = root or _root()
    catalog = catalog if catalog is not None else load_catalog(root)
    actor_c = require_known_actor(actor, catalog)
    ordered = load_all_events(root / "events")
    target = None
    if watermark is not None:
        mark = decode_watermark(watermark)
        if mark is None:
            target = None
        else:
            target = find_watermark_event(ordered, mark)
            if target is None:
                raise SystemExit("ack watermark not found on the bus")
    elif ts or topic or key:
        target = _find_event(ordered, ts=ts, topic=topic, key=key)
        if target is None:
            raise SystemExit("ack target not found on the bus")
    elif force and ordered:
        target = ordered[-1]
    elif force:
        target = None
    else:
        raise SystemExit(
            "ack requires --watermark from inbox (or --ts/--key). "
            "Bare ack would advance to the latest bus event and can drop "
            "unseen work. Use `inbox --ack` or pass the watermark inbox returned."
        )

    current = load_cursor(actor_c, root)
    current_ev = cursor_event(ordered, current)
    if current and current.get("last_ts") and current_ev is None and current.get("last_seq") is not None:
        current_ev = {
            "ts": current.get("last_ts"),
            "topic": current.get("last_topic"),
            "idempotency_key": current.get("last_key"),
            "_seq": current.get("last_seq"),
        }
    cmp = compare_events(target, current_ev)
    if current and cmp < 0 and not force:
        raise SystemExit(
            "refusing to move inbox cursor backwards "
            f"(current last_key={current.get('last_key')!r}, "
            f"requested last_key={(target or {}).get('idempotency_key')!r}). "
            "Pass --force to override."
        )
    if current and cmp == 0:
        path = cursor_path(actor_c, root)
        return {
            "status": "acked",
            "actor": actor_c,
            "requested": str(actor).strip(),
            "path": str(path),
            "cursor": current,
            "created": False,
            "unchanged": True,
            "watermark": encode_watermark(target),
        }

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
        "unchanged": False,
        "watermark": encode_watermark(target),
    }


def inbox_ack(
    actor: str,
    root: Path | None = None,
    catalog: dict | None = None,
    **inbox_kw,
) -> dict:
    """Read inbox and ack at the shown watermark in one step."""
    payload = build_inbox(actor, root=root, catalog=catalog, **inbox_kw)
    acked = ack_actor(
        actor,
        root=root,
        catalog=catalog,
        watermark=payload.get("watermark"),
    )
    payload["acked"] = acked
    payload["cursor"] = acked.get("cursor")
    return payload


def inbox_main(argv: list[str] | None = None) -> int:
    import argparse
    ap = argparse.ArgumentParser(description="Unseen subscribed events and open owed work for one actor")
    ap.add_argument("--actor", required=True)
    ap.add_argument("--json", action="store_true", help="JSON output (default; accepted for busctl consistency)")
    ap.add_argument("--ack", action="store_true", help="Ack at the shown watermark after reading")
    ap.add_argument("--limit", type=int, help="Cap the number of events returned")
    ap.add_argument("--all", action="store_true", help="On first run, include the full history")
    ap.add_argument("--compact", action="store_true", help="Return compact event rows")
    ap.add_argument("--since-days", type=int, help="First-run window in days (default 3)")
    args = ap.parse_args(argv)
    try:
        if args.ack:
            payload = inbox_ack(
                args.actor,
                limit=args.limit,
                all_history=args.all,
                compact=args.compact,
                since_days=args.since_days,
            )
        else:
            payload = build_inbox(
                args.actor,
                limit=args.limit,
                all_history=args.all,
                compact=args.compact,
                since_days=args.since_days,
            )
    except SystemExit as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0


def ack_main(argv: list[str] | None = None) -> int:
    import argparse
    ap = argparse.ArgumentParser(description="Advance one actor's inbox cursor to a watermark")
    ap.add_argument("--actor", required=True)
    ap.add_argument("--json", action="store_true", help="JSON output (default; accepted for busctl consistency)")
    ap.add_argument("--watermark", help="Ack through the watermark token returned by inbox")
    ap.add_argument("--ts", help="Ack through the event with this ts")
    ap.add_argument("--topic", help="With --key or --ts, pin the cursor to this topic")
    ap.add_argument("--key", help="Ack through the event with this idempotency key")
    ap.add_argument("--force", action="store_true", help="Allow backwards cursor movement, or recover by acking the bus tail")
    args = ap.parse_args(argv)
    try:
        payload = ack_actor(
            args.actor,
            ts=args.ts,
            topic=args.topic,
            key=args.key,
            watermark=args.watermark,
            force=args.force,
        )
    except SystemExit as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0
