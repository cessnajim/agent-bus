#!/usr/bin/env python3
"""Event-driven push router for agent-bus (zero-polling via systemd.path / inotify).

Watches $AGENT_BUS_ROOT/events/YYYY-MM-DD.jsonl and pushes matching events
(work.owed to refs.owner, plus explicit topic_routes) to configured per-seat
adapters (webhook, agy_http, cli_oneshot, command).

Dry-run by default. Pass --go to deliver and advance router state.

  bin/bus_router.py --config ~/.config/agent-bus/router.json           # dry-run
  bin/bus_router.py --config ~/.config/agent-bus/router.json --go      # deliver once
  bin/bus_router.py --config ~/.config/agent-bus/router.json --init    # set cursor to EOF
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

DAY_FILE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\.jsonl$")
DEFAULT_CONFIG = Path.home() / ".config" / "agent-bus" / "router.json"


def bus_root(override: str | None = None) -> Path:
    if override:
        return Path(override).expanduser().resolve()
    for var in ("AGENT_BUS_ROOT", "AGENT_BUS_DIR"):
        val = os.environ.get(var, "").strip()
        if val:
            return Path(val).expanduser().resolve()
    return Path(__file__).resolve().parents[1]


def _atomic_write_json(path: Path, doc: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{secrets.token_hex(4)}.tmp"
    try:
        tmp.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
        tmp.replace(path)
    finally:
        if tmp.exists():
            tmp.unlink()


def _load_json(path: Path, default: dict[str, Any]) -> dict[str, Any]:
    if not path.is_file():
        return dict(default)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else dict(default)
    except (OSError, json.JSONDecodeError):
        return dict(default)


def list_event_files(events_dir: Path) -> list[Path]:
    if not events_dir.is_dir():
        return []
    return sorted(p for p in events_dir.iterdir() if p.is_file() and DAY_FILE_RE.match(p.name))


def latest_position(events_dir: Path) -> dict[str, Any]:
    files = list_event_files(events_dir)
    if not files:
        return {"file": "", "line": 0}
    last = files[-1]
    line_count = sum(1 for _ in last.open("r", encoding="utf-8", errors="replace"))
    return {"file": last.name, "line": line_count}


def read_new_events(events_dir: Path, cursor: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Return all events strictly after cursor={file, line} and the new cursor."""
    cur_file = str(cursor.get("file", ""))
    cur_line = int(cursor.get("line", 0))
    events: list[dict[str, Any]] = []
    new_file = cur_file
    new_line = cur_line

    for path in list_event_files(events_dir):
        if cur_file and path.name < cur_file:
            continue
        start_line = cur_line if path.name == cur_file else 0
        idx = 0
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            for idx, raw in enumerate(fh, start=1):
                if idx <= start_line:
                    continue
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    ev = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if isinstance(ev, dict):
                    ev["_source_file"] = path.name
                    ev["_source_line"] = idx
                    events.append(ev)
        if path.name > new_file or (path.name == new_file and idx >= new_line):
            new_file = path.name
            new_line = idx

    return events, {"file": new_file, "line": new_line}


def _norm_seat(name: str) -> str:
    return " ".join(name.strip().lower().split())


def resolve_targets(event: dict[str, Any], config: dict[str, Any]) -> list[str]:
    """Determine which configured seats should be woken for this event."""
    topic = str(event.get("topic", "")).strip()
    actor = _norm_seat(str(event.get("actor", "")))
    refs = event.get("refs") or {}
    seats_cfg = config.get("seats") or {}
    seat_by_norm = {_norm_seat(k): k for k in seats_cfg}

    raw_targets: list[str] = []
    if topic == "work.owed":
        owner = str(refs.get("owner", "")).strip()
        if owner:
            raw_targets.append(owner)

    topic_routes = config.get("topic_routes") or {}
    for pattern, targets in topic_routes.items():
        if pattern == topic or (pattern.endswith(".*") and topic.startswith(pattern[:-1])):
            if isinstance(targets, list):
                raw_targets.extend(str(t) for t in targets)

    resolved: list[str] = []
    for t in raw_targets:
        canon = seat_by_norm.get(_norm_seat(t))
        if not canon:
            continue
        # Never wake the seat that published the event (prevent self-loops).
        if _norm_seat(canon) == actor:
            continue
        if canon not in resolved:
            resolved.append(canon)
    return resolved


def build_prompt(event: dict[str, Any], seat: str) -> str:
    topic = event.get("topic", "")
    actor = event.get("actor", "")
    key = event.get("idempotency_key", "")
    refs = event.get("refs") or {}
    note = event.get("note", "")
    lines = [
        f"[agent-bus push -> {seat}]",
        f"Topic: {topic}",
        f"From: {actor}",
        f"Key: {key}",
    ]
    if refs:
        lines.append("Refs: " + json.dumps(refs, sort_keys=True))
    if note:
        lines.append(f"Note: {note}")
    lines.append("Respond by completing the requested action and publishing the resulting event (e.g. work.done) to ~/Projects/agent-bus.")
    return "\n".join(lines)


def _format_arg(template: str, ctx: dict[str, str]) -> str:
    out = template
    for k, v in ctx.items():
        out = out.replace("{" + k + "}", v)
    return out


@dataclass
class DeliveryResult:
    seat: str
    event_key: str
    adapter: str
    status: str  # dry_run | delivered | skipped_dupe | skipped_rate | skipped_hop | error
    detail: str = ""


def _default_http_post(url: str, headers: dict[str, str], payload: dict[str, Any], timeout: int = 20) -> tuple[int, str]:
    data = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return int(r.status), r.read().decode("utf-8", "replace")[:400]
    except urllib.error.HTTPError as exc:
        return int(exc.code), exc.read().decode("utf-8", "replace")[:400]
    except OSError as exc:
        return 0, str(exc)


def sign_stripe_style(secret: str, raw_body: bytes, timestamp: int | None = None) -> str:
    """Compute Stripe-style HMAC-SHA256 signature header: 't=<unix>,v1=<hex>'."""
    ts = int(time.time()) if timestamp is None else int(timestamp)
    msg = f"{ts}.".encode("utf-8") + raw_body
    sig = hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


def sign_github_style(secret: str, raw_body: bytes) -> str:
    """Compute GitHub-style HMAC-SHA256 signature header: 'sha256=<hex>'."""
    sig = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={sig}"


def _default_run_cmd(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int = 120) -> tuple[int, str]:
    try:
        proc = subprocess.run(
            cmd,
            cwd=cwd,
            input=stdin_text,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        out = (proc.stdout or proc.stderr or "").strip()[:400]
        return proc.returncode, out
    except (OSError, subprocess.SubprocessError) as exc:
        return 1, str(exc)


def deliver_to_seat(
    event: dict[str, Any],
    seat: str,
    seat_cfg: dict[str, Any],
    *,
    config: dict[str, Any],
    dry_run: bool,
    http_post: Callable[[str, dict[str, str], dict[str, Any], int], tuple[int, str]] = _default_http_post,
    run_cmd: Callable[[list[str], str | None, str | None, int], tuple[int, str]] = _default_run_cmd,
) -> DeliveryResult:
    key = str(event.get("idempotency_key", ""))
    adapter = str(seat_cfg.get("adapter", "")).strip()
    refs = event.get("refs") or {}
    prompt = build_prompt(event, seat)
    ctx = {
        "seat": seat,
        "topic": str(event.get("topic", "")),
        "key": key,
        "work_id": str(refs.get("work_id", "")),
        "repo": str(refs.get("repo", "")),
        "agent_id": str(seat_cfg.get("agent_id", "")),
        "prompt": prompt,
    }

    if dry_run:
        return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="dry_run", detail=f"would deliver via {adapter}")

    if adapter == "webhook":
        url = str(seat_cfg.get("url", "")).strip()
        if not url:
            url_env = str(seat_cfg.get("url_env", "")).strip()
            url = os.environ.get(url_env, "").strip() if url_env else ""
        if not url:
            return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="error", detail="missing webhook url/url_env")
        headers = {"Content-Type": "application/json", "User-Agent": "agent-bus-router/1.0"}
        bearer_env = str(seat_cfg.get("bearer_env", "")).strip()
        if bearer_env:
            tok = os.environ.get(bearer_env, "").strip()
            if tok:
                headers["Authorization"] = f"Bearer {tok}"
        payload = {
            "seat": seat,
            "agent_id": seat_cfg.get("agent_id"),
            "prompt": prompt,
            "event": {k: v for k, v in event.items() if not k.startswith("_")},
        }
        sig_env = str(seat_cfg.get("signature_env", "")).strip()
        if sig_env:
            sig_secret = os.environ.get(sig_env, "").strip()
            if sig_secret:
                raw_body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
                sig_mode = str(seat_cfg.get("signature_mode", "stripe")).strip().lower()
                if sig_mode == "github":
                    sig_header = str(seat_cfg.get("signature_header", "X-Hub-Signature-256")).strip()
                    headers[sig_header] = sign_github_style(sig_secret, raw_body)
                else:
                    sig_header = str(seat_cfg.get("signature_header", "X-Webhook-Signature")).strip()
                    headers[sig_header] = sign_stripe_style(sig_secret, raw_body)
        st, body = http_post(url, headers, payload, int(seat_cfg.get("timeout", 20)))
        if 200 <= st < 300:
            return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="delivered", detail=f"HTTP {st}")
        return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="error", detail=f"HTTP {st}: {body}")

    if adapter == "agy_http":
        addr = os.environ.get(str(seat_cfg.get("address_env", "ANTIGRAVITY_LS_ADDRESS")), "").strip()
        csrf = os.environ.get(str(seat_cfg.get("csrf_env", "ANTIGRAVITY_CSRF_TOKEN")), "").strip()
        if not addr or not csrf:
            return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="error", detail="missing ANTIGRAVITY_LS_ADDRESS or ANTIGRAVITY_CSRF_TOKEN")
        url = f"http://{addr}/product.v1.ConversationService/CreateConversation"
        headers = {
            "Content-Type": "application/json",
            "Connect-Protocol-Version": "1",
            "x-antigravity-csrf-token": csrf,
        }
        payload: dict[str, Any] = {
            "title": f"[bus] {event.get('topic', 'event')}: {refs.get('work_id') or key}"[:120],
            "model": str(seat_cfg.get("model", "flash")),
            "tags": ["agent-bus"],
            "prompt": [{"text": prompt}],
        }
        if seat_cfg.get("project_id"):
            payload["projectId"] = str(seat_cfg["project_id"])
        st, body = http_post(url, headers, payload, int(seat_cfg.get("timeout", 20)))
        if 200 <= st < 300:
            return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="delivered", detail=f"HTTP {st}")
        return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="error", detail=f"HTTP {st}: {body}")

    if adapter in ("cli_oneshot", "command"):
        argv = seat_cfg.get("command")
        if not isinstance(argv, list) or not argv:
            return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="error", detail="missing command list")
        cmd = [_format_arg(str(a), ctx) for a in argv]
        repo_roots = config.get("repo_roots") or {}
        cwd = repo_roots.get(str(refs.get("repo", ""))) or seat_cfg.get("cwd")
        if cwd:
            cwd = str(Path(str(cwd)).expanduser())
        stdin_text = json.dumps({k: v for k, v in event.items() if not k.startswith("_")}) if seat_cfg.get("stdin_json") else None
        rc, out = run_cmd(cmd, cwd, stdin_text, int(seat_cfg.get("timeout", 120)))
        if rc == 0:
            return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="delivered", detail=out or "exit 0")
        return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="error", detail=f"exit {rc}: {out}")

    return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="error", detail=f"unknown adapter: {adapter!r}")


def route_pending(
    root: Path,
    config: dict[str, Any],
    *,
    dry_run: bool = True,
    now_epoch: float | None = None,
    http_post: Callable[[str, dict[str, str], dict[str, Any], int], tuple[int, str]] = _default_http_post,
    run_cmd: Callable[[list[str], str | None, str | None, int], tuple[int, str]] = _default_run_cmd,
) -> list[DeliveryResult]:
    """Process all new events since state/router/cursor.json with idempotency, hop-cap, and rate limits."""
    state_dir = root / "state" / "router"
    state_dir.mkdir(parents=True, exist_ok=True)
    lock_path = state_dir / "router.lock"
    cursor_path = state_dir / "cursor.json"
    delivered_path = state_dir / "delivered.json"

    now = time.time() if now_epoch is None else now_epoch
    max_hops = int(config.get("max_hops", 3))
    rate_window = int(config.get("rate_window_seconds", 300))
    max_wakes = int(config.get("max_wakes_per_window", 3))

    results: list[DeliveryResult] = []
    with lock_path.open("w", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        cursor = _load_json(cursor_path, {"file": "", "line": 0})
        delivered = _load_json(delivered_path, {"keys": {}, "recent_wakes": {}})
        delivered_keys: dict[str, str] = delivered.setdefault("keys", {})
        recent_wakes: dict[str, list[float]] = delivered.setdefault("recent_wakes", {})

        events, next_cursor = read_new_events(root / "events", cursor)
        seats_cfg = config.get("seats") or {}

        for ev in events:
            key = str(ev.get("idempotency_key") or f"{ev.get('_source_file')}:{ev.get('_source_line')}")
            refs = ev.get("refs") or {}
            try:
                hop = int(refs.get("hop", 0))
            except (TypeError, ValueError):
                hop = 0

            targets = resolve_targets(ev, config)
            for seat in targets:
                dedupe_id = f"{key}::{seat}"
                if dedupe_id in delivered_keys:
                    results.append(DeliveryResult(seat=seat, event_key=key, adapter=str(seats_cfg[seat].get("adapter", "")), status="skipped_dupe"))
                    continue
                if hop >= max_hops:
                    results.append(DeliveryResult(seat=seat, event_key=key, adapter=str(seats_cfg[seat].get("adapter", "")), status="skipped_hop", detail=f"hop={hop} >= {max_hops}"))
                    continue

                wakes = [t for t in recent_wakes.get(seat, []) if now - t < rate_window]
                if len(wakes) >= max_wakes:
                    results.append(DeliveryResult(seat=seat, event_key=key, adapter=str(seats_cfg[seat].get("adapter", "")), status="skipped_rate", detail=f"{len(wakes)}/{max_wakes} in {rate_window}s"))
                    continue

                res = deliver_to_seat(
                    ev,
                    seat,
                    seats_cfg[seat],
                    config=config,
                    dry_run=dry_run,
                    http_post=http_post,
                    run_cmd=run_cmd,
                )
                results.append(res)
                if not dry_run and res.status == "delivered":
                    delivered_keys[dedupe_id] = datetime.fromtimestamp(now, tz=timezone.utc).isoformat(timespec="seconds")
                    wakes.append(now)
                    recent_wakes[seat] = wakes

        if not dry_run:
            # Trim old delivered keys if huge (keep last 2000)
            if len(delivered_keys) > 2000:
                keep = list(delivered_keys.items())[-2000:]
                delivered["keys"] = dict(keep)
            _atomic_write_json(delivered_path, delivered)
            _atomic_write_json(cursor_path, next_cursor)

    return results


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Event-driven push router for agent-bus.")
    ap.add_argument("--bus-root", help="Override AGENT_BUS_ROOT")
    ap.add_argument("--config", default=str(DEFAULT_CONFIG), help="Path to router.json config")
    ap.add_argument("--init", action="store_true", help="Initialize cursor to current EOF without dispatching old events")
    ap.add_argument("--go", action="store_true", help="Actually deliver events (default is dry-run)")
    args = ap.parse_args(argv)

    root = bus_root(args.bus_root)
    if args.init:
        pos = latest_position(root / "events")
        _atomic_write_json(root / "state" / "router" / "cursor.json", pos)
        print(f"router cursor initialized at {pos['file']}:{pos['line']}")
        return 0

    cfg_path = Path(args.config).expanduser()
    if not cfg_path.is_file():
        print(f"bus_router: config not found at {cfg_path} (see examples/router.example.json)", file=sys.stderr)
        return 2
    config = json.loads(cfg_path.read_text(encoding="utf-8"))

    results = route_pending(root, config, dry_run=not args.go)
    for r in results:
        print(f"{r.status:14s} seat={r.seat} adapter={r.adapter} key={r.event_key} {r.detail}".rstrip())
    if not results:
        print("bus_router: no new matching events")
    return 1 if any(r.status == "error" for r in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
