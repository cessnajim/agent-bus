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
import secrets
import subprocess
import sys
from pathlib import Path
from typing import Any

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


class PublishError(RuntimeError):
    """Structured error raised by publish_event() for in-process callers."""

    def __init__(self, message: str, *, exit_code: int = 1, payload: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.exit_code = int(exit_code)
        self.payload = payload


def atomic_write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f".json.{secrets.token_hex(4)}.tmp")
    try:
        tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            tmp.unlink()


def resolve_topic(topics: dict, topic: str):
    """Exact catalog match, else a wildcard family entry like 'travel.*'."""
    if topic in topics and not topic.endswith(".*"):
        return topics[topic]
    head, _, tail = topic.partition(".")
    if tail and tail != "*" and f"{head}.*" in topics:
        return topics[f"{head}.*"]
    return None


def _normalize_ref_value(value: Any) -> Any:
    """Match CLI parse_kv() coercion so in-process and CLI callers emit identical types."""
    if isinstance(value, str):
        if value.isdigit():
            return int(value)
        low = value.lower()
        if low in ("true", "false"):
            return low == "true"
    return value


def publish_event(
    *,
    topic: str,
    actor: str,
    key: str,
    refs: dict[str, Any] | None = None,
    delta: dict[str, Any] | None = None,
    note: str = "",
    force: bool = False,
    root: Path | None = None,
    skip_hooks: bool | None = None,
) -> dict[str, Any]:
    """Publish one event directly in-process (same locking & validation as the CLI)."""
    bus_dir = Path(root).expanduser().resolve() if root is not None else chase.bus_root()
    catalog_path = bus_dir / "catalog" / "topics.json"
    events_dir = bus_dir / "events"
    state_dir = bus_dir / "state"
    lock_path = bus_dir / ".publish.lock"

    if force and topic != "fte.submit":
        raise PublishError("--force only applies to --topic fte.submit", exit_code=2)
    if force and not note.strip():
        raise PublishError("--force needs --note explaining the genuine reapply", exit_code=2)
    if note and len(note) > NOTE_MAX:
        raise PublishError(f"note is {len(note)} chars; max {NOTE_MAX}", exit_code=2)

    catalog = json.loads(catalog_path.read_text())
    topics = catalog["topics"]
    # 2026-10-23: one spelling per agent so coverage/chase can count by actor
    # (fte-apply vs FTE Apply, investment vs Investment split the log before).
    canon_actor = buscov.canonical_actor(actor, catalog)
    meta = resolve_topic(topics, topic)
    if meta is None:
        raise PublishError(f"unknown topic {topic!r}. known: {', '.join(sorted(topics))}", exit_code=2)

    refs_clean: dict[str, Any] = {
        k: _normalize_ref_value(v) for k, v in (refs or {}).items() if v is not None
    }
    if topic in ("work.owed", "agent.assist"):
        target_ref = "owner" if topic == "work.owed" else "helper"
        if target_ref in refs_clean:
            import inbox
            raw_target = str(refs_clean[target_ref]).strip()
            low_target = raw_target.lower()
            if low_target in ("auto", "triage"):
                import routing
                try:
                    routing_doc = routing.load_routing(bus_dir)
                except (OSError, json.JSONDecodeError, ValueError) as exc:
                    raise PublishError(
                        f"cannot resolve {target_ref}={raw_target!r}: invalid catalog/routing.json ({exc})",
                        exit_code=2,
                    ) from exc
                if low_target == "auto" and topic == "work.owed":
                    resolved_target, _ = routing.resolve_repo_owner(str(refs_clean.get("repo") or ""), routing_doc)
                else:
                    resolved_target = routing.triage_seat(routing_doc)
                refs_clean[target_ref] = resolved_target
            else:
                known_raw = inbox.known_actor_names(catalog)
                known_canon = {inbox.canonical_actor(n, catalog) for n in known_raw}
                cand_canon = inbox.canonical_actor(raw_target, catalog)
                if raw_target not in known_raw and cand_canon not in known_canon:
                    valid_seats = ", ".join(sorted(catalog.get("agents") or {}))
                    raise PublishError(
                        f"unknown {target_ref} {raw_target!r} for {topic}; valid seats (or aliases/external slugs): {valid_seats} (or 'auto' / 'triage')",
                        exit_code=2,
                    )
                refs_clean[target_ref] = cand_canon
    parent_hop_raw = os.environ.get("AGENT_BUS_PARENT_HOP", "").strip()
    if parent_hop_raw:
        try:
            parent_hop = int(parent_hop_raw)
        except ValueError:
            parent_hop = -1
        if parent_hop >= 0:
            min_hop = parent_hop + 1
            try:
                explicit_hop = int(refs_clean["hop"]) if "hop" in refs_clean else -1
            except (TypeError, ValueError):
                explicit_hop = -1
            refs_clean["hop"] = max(explicit_hop, min_hop)

    must_act = chase.resolve_must_act(meta, refs_clean, canon_actor)
    pull_list = chase.pull_only(meta, must_act)
    missing = [r for r in meta.get("required_refs", []) if r not in refs_clean]
    if missing:
        raise PublishError(f"missing required refs: {', '.join(missing)}", exit_code=2)
    if topic == "jim.answer":
        allowed_publishers = [buscov.canonical_actor(a, catalog) for a in meta.get("publishers", [])]
        if canon_actor not in allowed_publishers:
            raise PublishError(
                f"actor {canon_actor!r} may not publish jim.answer; allowed: {', '.join(meta.get('publishers', []))}",
                exit_code=2,
            )
        for r in meta.get("required_refs", []):
            value = (refs or {}).get(r)
            if isinstance(value, str):
                refs_clean[r] = value  # keep Jim's words and scope exactly as given
            elif not isinstance(value, int) or isinstance(value, bool):
                raise PublishError(f"jim.answer ref {r} must be text", exit_code=2)
            if not str(value).strip():
                raise PublishError(f"jim.answer ref {r} must not be empty", exit_code=2)
        from datetime import datetime
        try:
            said = datetime.fromisoformat(str(refs_clean["ts_said"]).replace("Z", "+00:00"))
            if said.tzinfo is None:
                raise ValueError("missing timezone")
        except ValueError as exc:
            raise PublishError(
                "jim.answer ts_said must be an ISO 8601 timestamp with a UTC offset", exit_code=2
            ) from exc
    enums = meta.get("ref_enums") or {}
    for ref_key, allowed in enums.items():
        if ref_key not in refs_clean:
            continue
        value = str(refs_clean.get(ref_key))
        allowed_s = [str(v) for v in allowed]
        if value not in allowed_s:
            raise PublishError(
                f"invalid {ref_key}={value!r} for {topic}; allowed: {', '.join(allowed_s)}",
                exit_code=2,
            )

    delta_clean: dict[str, Any] = dict(delta or {})
    event: dict[str, Any] = {
        "topic": topic,
        "ts": None,
        "idempotency_key": key,
        "actor": canon_actor,
        "refs": refs_clean,
        "state_delta": delta_clean,
    }
    if note:
        event["note"] = note

    events_dir.mkdir(parents=True, exist_ok=True)
    state_name = meta.get("state_file")
    state_path = (state_dir / f"{state_name}.json") if state_name else None
    submitted_floor = None
    submitted_stored = None
    debounce_warn = None
    parks_autoclosed: list[str] = []
    parks_autoclose_error = None
    chase_cleared: list[str] = []
    result_chase_error = None

    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a") as lockf:
        fcntl.flock(lockf, fcntl.LOCK_EX)
        try:
            # Stamp ts only after the lock is held so event order matches
            # lock acquisition order, including across a PT midnight boundary.
            now = chase.bus_now()
            event["ts"] = now.isoformat(timespec="seconds")
            day = now.date().isoformat()
            path = events_dir / f"{day}.jsonl"
            try:
                prior = load_day_events(path)
            except SystemExit as exc:
                raise PublishError(str(exc), exit_code=1) from exc
            for prev in prior:
                if prev.get("idempotency_key") == key and prev.get("topic") == topic:
                    return {"status": "duplicate", "path": str(path), "event": prev}

            # Duplicate-submit guard: same company+source_id or job URL in ANY
            # day file. Runs under the publish lock so two racing agents cannot
            # both land the same application.
            if topic == "fte.submit":
                dupes = chase.find_duplicate_submits(events_dir, refs_clean)
                if dupes and not force:
                    payload = {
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
                    }
                    raise PublishError(payload["message"], exit_code=3, payload=payload)
                if dupes:
                    event["reapply"] = True
                    event["duplicate_of"] = [d.get("idempotency_key") for d in dupes]

            # Fail closed on corrupt state BEFORE appending the event.
            try:
                cur = load_state(state_path) if state_path else None
            except SystemExit as exc:
                raise PublishError(str(exc), exit_code=1) from exc

            # --delta/--ref submitted is the absolute count for the day, not +1.
            # Floor the snapshot at today's fte.submit ledger so a second
            # submitted=1 cannot leave state stuck at 1. Jsonl keeps the claim.
            # Ledger counts by PT day of ts (legacy Eastern-filed events normalized on read).
            ledger = sum(1 for prev in chase.events_for_bus_day(events_dir, day) if prev.get("topic") == "fte.submit")
            if topic == "fte.submit":
                ledger += 1
            writes_submitted = "submitted" in refs_clean or "submitted" in delta_clean
            if state_name == "ws" and (topic == "fte.submit" or writes_submitted):
                claimed = delta_clean.get("submitted", refs_clean.get("submitted"))
                stored, adjusted = chase.submitted_floor(claimed, ledger)
                submitted_stored = stored
                if adjusted:
                    submitted_floor = {"claimed": claimed, "ledger": ledger, "stored": stored}

            if topic == "ws.short_of_target":
                debounce = chase.debounce_minutes(
                    meta.get("chase") or {},
                    catalog.get("follow_through") or {},
                )
                debounce_warn = chase.short_republish_warning(
                    prior, refs_clean, delta_clean, debounce, now
                )
                if debounce_warn:
                    return {
                        "status": "debounced",
                        "path": str(path),
                        "chase_block": debounce_warn,
                        "subscribers": meta.get("subscribers", []),
                        "must_act": must_act,
                        "pull_only": pull_list,
                        "done_means": meta.get("done_means"),
                        "event": event,
                    }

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
                        cur["state"] = {"date": day, "submitted": 0, "target": 3, "short": 0}  # Jim 2026-10-30: 2-3 strong-fit/weekday (was 6)
                        cur["date"] = day
                        cur["submitted"] = 0
                # topic / last_key / updated_at / last_actor = last event on this file.
                # refs = last event only (jsonl is the audit; no bag merge across topics).
                # Hand fields outside this merge stay until updated in the same turn as publish.
                cur.update({
                    "topic": topic,
                    "updated_at": event["ts"],
                    "last_key": key,
                    "last_actor": canon_actor,
                    "refs": refs_clean,
                })
                cur.setdefault("state", {}).update(delta_clean)
                # Catalant pitch clock (2026-10-23 optimize): state.submitted_at went
                # stale on 10/20 and 10/22 when pitch publishes carried no state_delta.
                if topic == "catalant.pitch_submitted" and "submitted_at" not in delta_clean:
                    st = cur.setdefault("state", {})
                    st["submitted_at"] = event["ts"]
                    if refs_clean.get("opportunity_id"):
                        st["last_opportunity_id"] = refs_clean["opportunity_id"]
                # Top-level mirrors: refs first, then state_delta so delta wins on conflict.
                for k in ("submitted", "target", "date", "holds", "submitted_on_count", "email", "band"):
                    if k in refs_clean:
                        cur[k] = refs_clean[k]
                    if k in delta_clean:
                        cur[k] = delta_clean[k]
                if submitted_stored is not None:
                    cur["submitted"] = submitted_stored
                    cur.setdefault("state", {})["submitted"] = submitted_stored
                # Parks: open/cleared rows keyed by source_id or item_id.
                if state_name == "parks":
                    chase.apply_parks_row(cur, refs_clean, event, key, canon_actor)
                if state_name == "pcc_bugs":
                    chase.apply_pcc_bug_row(cur, refs_clean, event, key, canon_actor)
                if topic == "chase.owed" and refs_clean.get("stall_id") is not None:
                    chase.apply_owed_row(cur, refs_clean, event, key, canon_actor)
                atomic_write_json(state_path, cur)

            # fte.submit resolves any matching open park (2026-10-20 optimize:
            # Care Access + 4MP stayed "open" after submit on 10/19).
            if topic == "fte.submit":
                parks_path = state_dir / "parks.json"
                try:
                    parks_cur = load_state(parks_path) if parks_path.exists() else None
                except SystemExit as exc:
                    parks_cur = None
                    parks_autoclose_error = str(exc)
                if isinstance(parks_cur, dict):
                    parks_autoclosed = chase.autoclose_parks_for_submit(
                        parks_cur, refs_clean, event, key, canon_actor
                    )
                    if parks_autoclosed:
                        parks_cur["updated_at"] = event["ts"]
                        atomic_write_json(parks_path, parks_cur)

            if topic != "chase.owed":
                owed_path = state_dir / "owed.json"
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
                        owed["last_proof_topic"] = topic
                        atomic_write_json(owed_path, owed)
        finally:
            fcntl.flock(lockf, fcntl.LOCK_UN)

    result: dict[str, Any] = {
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

    # Best-effort Herdr pane affinity recording so replies prefer the originating pane.
    herdr_session = os.environ.get("HERDR_SESSION", "").strip()
    herdr_pane_id = os.environ.get("HERDR_PANE_ID", "").strip()
    if herdr_session and herdr_pane_id:
        corr_keys = [
            f"{rk}:{refs_clean[rk]}"
            for rk in ("work_id", "request_id", "bug_id")
            if refs_clean.get(rk)
        ]
        if corr_keys:
            try:
                import router_store
                aff_store = router_store.RouterStore(state_dir / "router")
                for ck in corr_keys:
                    aff_store.record_pane_affinity(ck, canon_actor, herdr_session, herdr_pane_id)
            except Exception:
                pass

    # Post-publish hooks (non-duplicate only). Failures are reported but do not
    # roll back the bus event — publish still exits 0.
    should_skip_hooks = (os.environ.get("AGENT_BUS_SKIP_HOOKS") == "1") if skip_hooks is None else bool(skip_hooks)
    if topic == "fte.submit" and not should_skip_hooks:
        result["hooks"] = {"ge_sync": run_ge_sync_hook(event, root=bus_dir)}

    return result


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
    try:
        cli_refs = parse_kv(args.ref)
        if args.topic == "jim.answer":
            # Preserve literal quotes such as "true", "false" or "123".
            for item in args.ref:
                k, v = item.split("=", 1)
                if k in ("quote", "where", "ts_said", "scope", "owner"):
                    cli_refs[k] = v
        result = publish_event(
            topic=args.topic,
            actor=args.actor,
            key=args.key,
            refs=cli_refs,
            delta=parse_kv(args.delta),
            note=args.note,
            force=args.force,
            root=ROOT,
        )
    except PublishError as exc:
        if exc.payload is not None:
            print(json.dumps(exc.payload, indent=2, ensure_ascii=False))
            return exc.exit_code
        print(str(exc), file=sys.stderr)
        return exc.exit_code

    print(json.dumps(result, indent=2, ensure_ascii=False))
    return 0


def run_ge_sync_hook(event: dict, *, root: Path | None = None) -> dict:
    """Invoke GE tracker+canvas sync for a fresh fte.submit. Never raises."""
    base = root if root is not None else ROOT
    hook = base / "bin" / "ge_sync_from_fte_submit.py"
    if not hook.exists():
        return {"status": "error", "error": f"hook missing: {hook}"}
    try:
        proc = subprocess.run(
            [sys.executable, str(hook), "--event-json", "-"],
            input=json.dumps(event),
            capture_output=True,
            text=True,
            timeout=180,
            cwd=str(base),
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
