#!/usr/bin/env python3
"""Publish one event to the agent topic bus (Fedora). Idempotent on (topic, key) per day.

Times are America/Los_Angeles (chase.BUS_TZ) regardless of the caller's TZ.
fte.submit refuses a second submit for the same company+source_id or ATS job
URL found in any event file (exit 3, status duplicate_submit) unless --force
is passed with a --note saying why it is a genuine reapply.
"""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import subprocess
import sys
from pathlib import Path

# bin/ is not a package; chase.py sits beside this script.
sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402
import buscov  # noqa: E402

ROOT = chase.bus_root()
CATALOG = ROOT / "catalog" / "topics.json"
EVENTS = ROOT / "events"
STATE = ROOT / "state"
LOCK = ROOT / ".publish.lock"
NOTE_MAX = 400


def parse_kv(items):
    out = {}
    for item in items or []:
        if "=" not in item:
            raise SystemExit(f"expected key=value, got {item!r}")
        k, v = item.split("=", 1)
        if v.isdigit():
            out[k] = int(v)
        elif v.lower() in ("true", "false"):
            out[k] = v.lower() == "true"
        else:
            out[k] = v
    return out


def load_day_events(path: Path) -> list[dict]:
    if not path.exists():
        return []
    rows = []
    for i, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError as e:
            raise SystemExit(f"corrupt jsonl {path}:{i}: {e}") from e
    return rows


def load_state(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text())
    except json.JSONDecodeError as e:
        raise SystemExit(f"corrupt state file: {path}: {e}") from e


def atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".json.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    os.replace(tmp, path)


def resolve_topic(topics: dict, topic: str):
    """Exact catalog match, else a wildcard family entry like 'travel.*'."""
    if topic in topics and not topic.endswith(".*"):
        return topics[topic]
    head, _, tail = topic.partition(".")
    if tail and tail != "*" and f"{head}.*" in topics:
        return topics[f"{head}.*"]
    return None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--actor", required=True)
    ap.add_argument("--key", required=True)
    ap.add_argument("--ref", action="append", default=[])
    ap.add_argument("--delta", action="append", default=[])
    ap.add_argument("--note", default="")
    ap.add_argument(
        "--force",
        action="store_true",
        help=(
            "fte.submit only: publish even though an earlier fte.submit has the same "
            "company+source_id or ATS job URL. Use only for a genuine reapply "
            "(new req reposted under the same id, recruiter asked Jim to reapply) "
            "and say why in --note; the event is stamped reapply=true."
        ),
    )
    args = ap.parse_args()
    if args.force and args.topic != "fte.submit":
        raise SystemExit("--force only applies to --topic fte.submit")
    if args.force and not args.note.strip():
        raise SystemExit("--force needs --note explaining the genuine reapply")

    if args.note and len(args.note) > NOTE_MAX:
        raise SystemExit(f"note is {len(args.note)} chars; max {NOTE_MAX}")

    catalog = json.loads(CATALOG.read_text())
    topics = catalog["topics"]
    # 2026-10-23: one spelling per agent so coverage/chase can count by actor
    # (fte-apply vs FTE Apply, investment vs Investment split the log before).
    args.actor = buscov.canonical_actor(args.actor, catalog)
    meta = resolve_topic(topics, args.topic)
    if meta is None:
        raise SystemExit(f"unknown topic {args.topic!r}. known: {', '.join(sorted(topics))}")
    refs = parse_kv(args.ref)
    parent_hop_raw = os.environ.get("AGENT_BUS_PARENT_HOP", "").strip()
    if parent_hop_raw:
        try:
            parent_hop = int(parent_hop_raw)
        except ValueError:
            parent_hop = -1
        if parent_hop >= 0:
            min_hop = parent_hop + 1
            try:
                explicit_hop = int(refs["hop"]) if "hop" in refs else -1
            except (TypeError, ValueError):
                explicit_hop = -1
            refs["hop"] = max(explicit_hop, min_hop)
    must_act = chase.resolve_must_act(meta, refs, args.actor)
    pull_list = chase.pull_only(meta, must_act)
    missing = [r for r in meta.get("required_refs", []) if r not in refs]
    if missing:
        raise SystemExit(f"missing required refs: {', '.join(missing)}")
    enums = meta.get("ref_enums") or {}
    for key, allowed in enums.items():
        if key not in refs:
            continue
        value = str(refs.get(key))
        allowed_s = [str(v) for v in allowed]
        if value not in allowed_s:
            raise SystemExit(
                f"invalid {key}={value!r} for {args.topic}; allowed: {', '.join(allowed_s)}"
            )

    event = {
        "topic": args.topic,
        "ts": None,
        "idempotency_key": args.key,
        "actor": args.actor,
        "refs": refs,
        "state_delta": parse_kv(args.delta),
    }
    if args.note:
        event["note"] = args.note

    EVENTS.mkdir(parents=True, exist_ok=True)
    state_name = meta.get("state_file")
    state_path = (STATE / f"{state_name}.json") if state_name else None
    submitted_floor = None
    submitted_stored = None
    debounce_warn = None
    parks_autoclosed = []
    parks_autoclose_error = None
    chase_cleared: list[str] = []
    result_chase_error = None

    LOCK.parent.mkdir(parents=True, exist_ok=True)
    with LOCK.open("a") as lockf:
        fcntl.flock(lockf, fcntl.LOCK_EX)
        try:
            # Stamp ts only after the lock is held so event order matches
            # lock acquisition order, including across a PT midnight boundary.
            now = chase.bus_now()
            event["ts"] = now.isoformat(timespec="seconds")
            day = now.date().isoformat()
            path = EVENTS / f"{day}.jsonl"
            prior = load_day_events(path)
            for prev in prior:
                if prev.get("idempotency_key") == args.key and prev.get("topic") == args.topic:
                    print(json.dumps({"status": "duplicate", "path": str(path), "event": prev}, indent=2))
                    return 0

            # Duplicate-submit guard: same company+source_id or job URL in ANY
            # day file. Runs under the publish lock so two racing agents cannot
            # both land the same application.
            if args.topic == "fte.submit":
                dupes = chase.find_duplicate_submits(EVENTS, refs)
                if dupes and not args.force:
                    print(json.dumps({
                        "status": "duplicate_submit",
                        "duplicate": True,
                        "published": False,
                        "message": (
                            "fte.submit already on the bus for this company+source_id or job URL; "
                            "not published, no GE sync. If this is a genuine reapply, rerun with "
                            "--force --note '<why>'."
                        ),
                        "prior": dupes,
                        "event": event,
                    }, indent=2, ensure_ascii=False))
                    return 3
                if dupes:
                    event["reapply"] = True
                    event["duplicate_of"] = [d.get("idempotency_key") for d in dupes]

            # Fail closed on corrupt state BEFORE appending the event.
            cur = load_state(state_path) if state_path else None

            # --delta/--ref submitted is the absolute count for the day, not +1.
            # Floor the snapshot at today's fte.submit ledger so a second
            # submitted=1 cannot leave state stuck at 1. Jsonl keeps the claim.
            # Ledger counts by PT day of ts (legacy Eastern-filed events normalized on read).
            ledger = sum(1 for prev in chase.events_for_bus_day(EVENTS, day) if prev.get("topic") == "fte.submit")
            if args.topic == "fte.submit":
                ledger += 1
            writes_submitted = "submitted" in refs or "submitted" in event["state_delta"]
            if state_name == "ws" and (args.topic == "fte.submit" or writes_submitted):
                claimed = event["state_delta"].get("submitted", refs.get("submitted"))
                stored, adjusted = chase.submitted_floor(claimed, ledger)
                submitted_stored = stored
                if adjusted:
                    submitted_floor = {"claimed": claimed, "ledger": ledger, "stored": stored}

            if args.topic == "ws.short_of_target":
                debounce = chase.debounce_minutes(
                    meta.get("chase") or {},
                    catalog.get("follow_through") or {},
                )
                debounce_warn = chase.short_republish_warning(
                    prior, refs, event["state_delta"], debounce, now
                )
                if debounce_warn:
                    print(json.dumps({
                        "status": "debounced",
                        "path": str(path),
                        "chase_block": debounce_warn,
                        "subscribers": meta.get("subscribers", []),
                        "must_act": must_act,
                        "pull_only": pull_list,
                        "done_means": meta.get("done_means"),
                        "event": event,
                    }, indent=2, ensure_ascii=False))
                    return 0

            with path.open("a") as f:
                f.write(json.dumps(event, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())

            if state_path is not None and cur is not None:
                # ws day rollover (2026-10-21 optimize): a new PT bus day starts
                # with short=0 so yesterday's EOD short cannot stick (hit 10/17, 10/20).
                if state_name == "ws":
                    st = cur.setdefault("state", {})
                    if st.get("date") and st.get("date") != day:
                        cur["state"] = {"date": day, "submitted": 0,
                                        "target": 3, "short": 0}  # Jim 2026-10-30: 2-3 strong-fit/weekday (was 6)
                        cur["date"] = day
                        cur["submitted"] = 0
                # topic / last_key / updated_at / last_actor = last event on this file.
                # refs = last event only (jsonl is the audit; no bag merge across topics).
                # Hand fields outside this merge stay until updated in the same turn as publish.
                cur.update({
                    "topic": args.topic,
                    "updated_at": event["ts"],
                    "last_key": args.key,
                    "last_actor": args.actor,
                    "refs": refs,
                })
                cur.setdefault("state", {}).update(event["state_delta"])
                # Catalant pitch clock (2026-10-23 optimize): state.submitted_at went
                # stale on 10/20 and 10/22 when pitch publishes carried no state_delta.
                if args.topic == "catalant.pitch_submitted" and "submitted_at" not in event["state_delta"]:
                    st = cur.setdefault("state", {})
                    st["submitted_at"] = event["ts"]
                    if refs.get("opportunity_id"):
                        st["last_opportunity_id"] = refs["opportunity_id"]
                # Top-level mirrors: refs first, then state_delta so delta wins on conflict.
                for k in ("submitted", "target", "date", "holds", "submitted_on_count", "email", "band"):
                    if k in refs:
                        cur[k] = refs[k]
                    if k in event["state_delta"]:
                        cur[k] = event["state_delta"][k]
                if submitted_stored is not None:
                    cur["submitted"] = submitted_stored
                    cur.setdefault("state", {})["submitted"] = submitted_stored
                # Parks: open/cleared rows keyed by source_id or item_id.
                if state_name == "parks":
                    chase.apply_parks_row(cur, refs, event, args.key, args.actor)
                if state_name == "pcc_bugs":
                    chase.apply_pcc_bug_row(cur, refs, event, args.key, args.actor)
                if args.topic == "chase.owed" and refs.get("stall_id") is not None:
                    chase.apply_owed_row(cur, refs, event, args.key, args.actor)
                atomic_write_json(state_path, cur)

            # fte.submit resolves any matching open park (2026-10-20 optimize:
            # Care Access + 4MP stayed "open" after submit on 10/19).
            if args.topic == "fte.submit":
                parks_path = STATE / "parks.json"
                try:
                    parks_cur = load_state(parks_path) if parks_path.exists() else None
                except SystemExit as exc:
                    parks_cur = None
                    parks_autoclose_error = str(exc)
                if isinstance(parks_cur, dict):
                    parks_autoclosed = chase.autoclose_parks_for_submit(parks_cur, refs, event, args.key, args.actor)
                    if parks_autoclosed:
                        parks_cur["updated_at"] = event["ts"]
                        atomic_write_json(parks_path, parks_cur)

            if args.topic != "chase.owed":
                owed_path = STATE / "owed.json"
                try:
                    owed = load_state(owed_path) if owed_path.exists() else {}
                except SystemExit as exc:
                    result_chase_error = str(exc)
                    owed = None
                else:
                    result_chase_error = None
                if isinstance(owed, dict):
                    chase_cleared = chase.owed_ids_cleared_by(owed.get("owed") or {}, event)
                    if chase_cleared:
                        owed_map = owed.setdefault("owed", {})
                        for stall_id in chase_cleared:
                            owed_map.pop(stall_id, None)
                        owed["open_count"] = sum(
                            1
                            for row in owed_map.values()
                            if isinstance(row, dict) and row.get("status") == "open"
                        )
                        owed["updated_at"] = event["ts"]
                        owed["last_proof_topic"] = args.topic
                        atomic_write_json(owed_path, owed)
        finally:
            fcntl.flock(lockf, fcntl.LOCK_UN)

    result = {
        "status": "published",
        "path": str(path),
        "subscribers": meta.get("subscribers", []),
        "must_act": must_act,
        "pull_only": pull_list,
        "done_means": meta.get("done_means"),
        "state_path": str(state_path) if state_path else None,
        "event": event,
    }
    if submitted_floor:
        result["submitted_floor"] = submitted_floor
    if debounce_warn:
        result["chase_warn"] = debounce_warn
    if chase_cleared:
        result["chase_cleared"] = chase_cleared
    if parks_autoclosed:
        result["parks_autoclosed"] = parks_autoclosed
    if parks_autoclose_error:
        result["parks_autoclose_error"] = parks_autoclose_error
    if result_chase_error:
        result["chase_clear_error"] = result_chase_error

    # Post-publish hooks (non-duplicate only). Failures are reported but do not
    # roll back the bus event — publish still exits 0.
    if args.topic == "fte.submit" and os.environ.get("AGENT_BUS_SKIP_HOOKS") != "1":
        result["hooks"] = {"ge_sync": run_ge_sync_hook(event)}

    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


def run_ge_sync_hook(event: dict) -> dict:
    """Invoke GE tracker+canvas sync for a fresh fte.submit. Never raises."""
    hook = ROOT / "bin" / "ge_sync_from_fte_submit.py"
    if not hook.exists():
        return {"status": "error", "error": f"hook missing: {hook}"}
    try:
        proc = subprocess.run(
            [sys.executable, str(hook), "--event-json", "-"],
            input=json.dumps(event),
            capture_output=True,
            text=True,
            timeout=180,
            cwd=str(ROOT),
        )
        stdout = (proc.stdout or "").strip()
        stderr = (proc.stderr or "").strip()
        parsed = None
        if stdout:
            try:
                parsed = json.loads(stdout)
            except json.JSONDecodeError:
                # Hook may print noise then JSON — take last JSON object
                for line in reversed(stdout.splitlines()):
                    line = line.strip()
                    if line.startswith("{"):
                        try:
                            parsed = json.loads(line)
                            break
                        except json.JSONDecodeError:
                            continue
        status = "ok"
        if proc.returncode != 0:
            status = "error"
        elif isinstance(parsed, dict) and parsed.get("status") == "error":
            status = "error"
        return {
            "status": status,
            "returncode": proc.returncode,
            "stdout": parsed if parsed is not None else stdout[:2000],
            "stderr": stderr[:2000],
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}


if __name__ == "__main__":
    sys.exit(main())
