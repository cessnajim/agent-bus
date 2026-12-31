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
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402
import publish  # noqa: E402
import router_handlers  # noqa: E402
import router_store  # noqa: E402
import routing  # noqa: E402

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


def _atomic_write_json(path: Path, doc: dict[str, Any], *, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{secrets.token_hex(4)}.tmp"
    payload = json.dumps(doc, indent=2) + "\n"
    try:
        if mode is not None:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
        else:
            tmp.write_text(payload, encoding="utf-8")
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
        last_complete_line = start_line if path.name == cur_file else 0
        with path.open("r", encoding="utf-8", errors="replace") as fh:
            for idx, raw_line in enumerate(fh, start=1):
                if idx <= start_line:
                    continue
                has_newline = raw_line.endswith("\n")
                raw = raw_line.strip()
                if not raw:
                    if has_newline:
                        last_complete_line = idx
                    continue
                try:
                    ev = json.loads(raw)
                except json.JSONDecodeError:
                    if not has_newline:
                        # Incomplete trailing line still being written; stop before it.
                        break
                    print(
                        f"bus_router: skipping malformed JSONL line {path.name}:{idx}",
                        file=sys.stderr,
                    )
                    last_complete_line = idx
                    continue
                last_complete_line = idx
                if isinstance(ev, dict):
                    ev["_source_file"] = path.name
                    ev["_source_line"] = idx
                    events.append(ev)
        if path.name > new_file or (path.name == new_file and last_complete_line >= new_line):
            new_file = path.name
            new_line = last_complete_line

    return events, {"file": new_file, "line": new_line}


def _norm_seat(name: str) -> str:
    return " ".join(name.strip().lower().split())


EXCLUDED_SEATS = {
    "ops", "bc44de8b-c063-4a99-96b3-a3dbc64ef963",
    "moms health", "mom's health", "dads health", "dad's health",
}
ALERT_TOPIC = "alert.router_delivery_failed"
LARRY_ID = "bedb13fb-aecb-4e5a-840d-523a921d977a"


def _identities(seat: str, cfg: dict[str, Any]) -> set[str]:
    ids = {_norm_seat(seat)}
    if cfg.get("agent_id"):
        ids.add(_norm_seat(str(cfg["agent_id"])))
    for alias in cfg.get("aliases") or []:
        ids.add(_norm_seat(str(alias)))
    if seat == "Grok Bot":
        ids.add("larry")
    return ids


def _load_catalog_for_router(root: Path | None = None) -> dict[str, Any]:
    candidates = []
    if root is not None:
        candidates.append(root / "catalog" / "topics.json")
    candidates.append(Path(__file__).resolve().parent.parent / "catalog" / "topics.json")
    for p in candidates:
        if p.is_file():
            try:
                return json.loads(p.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                pass
    return {}


def _load_routing_for_router(root: Path | None = None) -> dict[str, Any]:
    candidates = []
    if root is not None:
        candidates.append(root / "catalog" / "routing.json")
    candidates.append(Path(__file__).resolve().parent.parent / "catalog" / "routing.json")
    for p in candidates:
        if p.is_file():
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return data
            except (OSError, json.JSONDecodeError):
                pass
    return {}


def resolve_targets_detailed(
    event: dict[str, Any],
    config: dict[str, Any],
    *,
    catalog: dict[str, Any] | None = None,
    routing_doc: dict[str, Any] | None = None,
) -> tuple[list[str], list["DeliveryResult"]]:
    """Determine which configured seats should be woken and any diagnostic skips."""
    topic = str(event.get("topic", "")).strip()
    key = str(event.get("idempotency_key") or f"{event.get('_source_file')}:{event.get('_source_line')}")
    actor_raw = str(event.get("actor", "")).strip()
    cat = catalog if catalog is not None else _load_catalog_for_router()
    actor_norms = {_norm_seat(actor_raw)} if actor_raw else set()
    if actor_raw and cat:
        actor_canon = chase.canonical_name(actor_raw, cat)
        if actor_canon:
            actor_norms.add(_norm_seat(actor_canon))

    refs = event.get("refs") or {}
    seats_cfg = config.get("seats") or {}
    seat_by_norm: dict[str, str] = {}
    for k, cfg in seats_cfg.items():
        for alias in cfg.get("aliases") or []:
            seat_by_norm.setdefault(_norm_seat(str(alias)), k)
        if cfg.get("relay_via") and cfg.get("agent_id"):
            seat_by_norm.setdefault(_norm_seat(str(cfg["agent_id"])), k)
    seat_by_norm.update({_norm_seat(k): k for k in seats_cfg})

    known_catalog_agents: set[str] = set()
    if cat:
        for n in set(cat.get("agents") or {}) | set((cat.get("coverage") or {}).get("agents") or {}):
            known_catalog_agents.add(_norm_seat(str(n)))
        for meta in ((cat.get("external_actors") or {}).get("actors") or {}).values():
            if isinstance(meta, dict) and meta.get("seat"):
                known_catalog_agents.add(_norm_seat(str(meta["seat"])))

    raw_targets: list[tuple[str, bool]] = []  # (target_name, from_owner)
    if topic == "work.owed":
        owner = str(refs.get("owner", "")).strip()
        if owner:
            raw_targets.append((owner, True))

    topic_routes = config.get("topic_routes") or {}
    ev_key = str(event.get("idempotency_key", ""))

    def _rule_matches(rule: dict[str, Any]) -> bool:
        key_prefix = rule.get("key_prefix")
        if key_prefix and not ev_key.startswith(str(key_prefix)):
            return False
        key_suffix = rule.get("key_suffix")
        if key_suffix and not ev_key.endswith(str(key_suffix)):
            return False
        key_contains = rule.get("key_contains")
        if key_contains and str(key_contains) not in ev_key:
            return False
        when_refs = rule.get("when_refs")
        if isinstance(when_refs, dict):
            for rk, expected in when_refs.items():
                actual = refs.get(rk)
                if isinstance(expected, list):
                    if actual not in expected:
                        return False
                elif actual != expected:
                    return False
        return True

    def _expand_targets(targets: Any) -> None:
        if not isinstance(targets, list):
            return
        for raw_t in targets:
            t_str = str(raw_t).strip()
            if t_str.startswith("refs."):
                val = str(refs.get(t_str[5:], "")).strip()
                if val:
                    raw_targets.append((val, False))
            elif t_str:
                raw_targets.append((t_str, False))

    for pattern, rule_spec in topic_routes.items():
        if pattern == topic or (pattern.endswith(".*") and topic.startswith(pattern[:-1])):
            if isinstance(rule_spec, dict):
                if _rule_matches(rule_spec):
                    _expand_targets(rule_spec.get("targets"))
            elif isinstance(rule_spec, list):
                for item in rule_spec:
                    if isinstance(item, dict):
                        if _rule_matches(item):
                            _expand_targets(item.get("targets"))
                    else:
                        _expand_targets([item])

    # Track triaged_by norms so a seat triaging/fixing its own reported bug does not self-wake.
    triaged_by_raw = str(refs.get("triaged_by") or "").strip()
    triaged_by_norms: set[str] = set()
    if triaged_by_raw:
        triaged_by_norms.add(_norm_seat(triaged_by_raw))
        tb_canon = chase.canonical_name(triaged_by_raw, cat) if cat else ""
        if tb_canon:
            triaged_by_norms.add(_norm_seat(tb_canon))

    resolved: list[str] = []
    diagnostics: list[DeliveryResult] = []
    seen_self: set[str] = set()
    for t, from_owner in raw_targets:
        tn = _norm_seat(t)
        if tn in EXCLUDED_SEATS:
            continue
        if tn == "triage":
            r_doc = routing_doc if routing_doc is not None else _load_routing_for_router()
            t = routing.triage_seat(r_doc)
            tn = _norm_seat(t)
        canon = seat_by_norm.get(tn)
        cat_canon = chase.canonical_name(t, cat) if cat else ""
        if not canon and cat_canon:
            canon = seat_by_norm.get(_norm_seat(cat_canon))
        if not canon:
            if from_owner:
                if cat_canon and _norm_seat(cat_canon) in known_catalog_agents:
                    diagnostics.append(DeliveryResult(
                        seat=cat_canon,
                        event_key=key,
                        adapter="",
                        status="no_push_seat",
                        detail=f"known catalog agent {cat_canon!r} has no configured push seat",
                    ))
                else:
                    diagnostics.append(DeliveryResult(
                        seat=t,
                        event_key=key,
                        adapter="",
                        status="unroutable_owner",
                        detail=f"owner {t!r} matches no catalog agent or configured seat",
                    ))
            continue
        if _norm_seat(canon) in EXCLUDED_SEATS:
            continue
        cfg = seats_cfg[canon]
        if _norm_seat(str(cfg.get("agent_id") or "")) in EXCLUDED_SEATS:
            continue
        if cfg.get("topics") and topic not in cfg["topics"]:
            continue
        # Never wake the seat that published or triaged the event (prevent self-loops).
        skip_norms = actor_norms | triaged_by_norms
        if skip_norms & _identities(canon, cfg):
            if canon not in seen_self:
                seen_self.add(canon)
                first_ad = adapter_chain(cfg)[0][0] if cfg else ""
                who = actor_raw if (actor_norms & _identities(canon, cfg)) else triaged_by_raw
                diagnostics.append(DeliveryResult(
                    seat=canon,
                    event_key=key,
                    adapter=first_ad,
                    status="skipped_self",
                    detail=f"actor/triaged_by {who!r} matches target seat {canon!r}",
                ))
            continue
        if topic == ALERT_TOPIC and cfg.get("relay_via"):
            continue
        if canon not in resolved:
            resolved.append(canon)
    return resolved, diagnostics


def resolve_targets(
    event: dict[str, Any],
    config: dict[str, Any],
    *,
    catalog: dict[str, Any] | None = None,
    routing_doc: dict[str, Any] | None = None,
) -> list[str]:
    """Determine which configured seats should be woken for this event."""
    targets, _ = resolve_targets_detailed(event, config, catalog=catalog, routing_doc=routing_doc)
    return targets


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
    try:
        hop = int(refs.get("hop", 0))
    except (TypeError, ValueError):
        hop = 0
    handler = router_handlers.handler_for_topic(topic)
    if handler is not None:
        lines.extend(handler.build_prompt_lines(event, seat, hop))
    elif topic == "agent.assist":
        if refs:
            lines.append("Refs: " + json.dumps(refs, sort_keys=True))
        if note:
            lines.append(f"Note: {note}")
        req_id = str(refs.get("request_id") or "<request_id>")
        requester = str(refs.get("requester") or "<requester>")
        helper = str(refs.get("helper") or seat)
        service = str(refs.get("service") or "<service>")
        target_store = str(refs.get("target_store") or "").strip()
        ask_id = str(refs.get("ask_id") or "").strip()
        action = str(refs.get("action") or "requested")
        seat_slug = seat.lower().replace(" ", "-")
        if action == "requested":
            store_clause = (
                f" or write any needed secret directly into {target_store} and confirm without echoing it"
                if target_store
                else " or write any needed secret directly into the target secret store and confirm without echoing it"
            )
            lines.extend([
                f"Assist request {req_id} from {requester} for {service}.",
                "1. Check your own account context and access first. Resolve this directly WITHOUT bothering Jim if you can.",
                f"2. Never put raw passwords, tokens, or API keys on the bus (refs or note). Perform the account-side step, return non-secret metadata{store_clause}.",
                f"3. Once resolved, publish: ~/Projects/agent-bus/bin/publish.py --topic agent.assist --actor {seat_slug} --key agent-assist-{req_id}-resolved --ref request_id={req_id} --ref requester='{requester}' --ref helper='{helper}' --ref action=resolved --ref service='{service}' --ref hop={hop + 1} --note '<non-secret confirmation/info>'",
                f"4. ONLY if you lack the info or access yourself, prompt Jim and publish action=blocked_on_jim (passing --ref ask_id=<ask_id> and --ref hop={hop + 1}) so {requester} knows why it is waiting.",
            ])
        elif action == "resolved":
            lines.append(
                f"{helper} resolved assist request {req_id} for {service}. Do not re-request; resume your blocked work using the non-secret confirmation/info above."
            )
        elif action == "blocked_on_jim":
            ask_clause = f" (ask_id={ask_id})" if ask_id else ""
            lines.append(
                f"{helper} lacked access for assist request {req_id} ({service}) and escalated to Jim{ask_clause}. Stay paused on the blocked step until a follow-up agent.assist action=resolved event arrives."
            )
    else:
        if refs:
            lines.append("Refs: " + json.dumps(refs, sort_keys=True))
        if note:
            lines.append(f"Note: {note}")
        lines.append(
            f"Respond by completing the requested action and publishing the resulting event (e.g. work.done) to ~/Projects/agent-bus "
            f"(pass --ref hop={hop + 1} on any follow-up event)."
        )
    lines.append(
        "Routing: to hand off blockers or side-findings, run `~/Projects/agent-bus/bin/busctl.py route --kind <account|pcc_bug|copy_review|code|triage> [--repo <owner/name>]` "
        "or `~/Projects/agent-bus/bin/busctl.py roster`."
    )
    lines.append(
        "Wait: use background `~/Projects/agent-bus/bin/busctl.py wait` for replies (never polling timers); AGENT_BUS_PARENT_HOP propagates automatically."
    )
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
    status: str  # dry_run | delivered | in_flight | skipped_dupe | skipped_rate | skipped_hop | error
    detail: str = ""
    adapter_trace: list[dict[str, Any]] = field(default_factory=list)
    uncertain: bool = False
    detached_meta: dict[str, Any] | None = None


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


def _cli_result_is_uncertain(rc: int, out: str, seat_cfg: dict[str, Any]) -> bool:
    if rc == 124:
        return True
    if rc == 0:
        return False
    raw_codes = seat_cfg.get("uncertain_exit_codes")
    codes = (
        {c for c in raw_codes if isinstance(c, int) and not isinstance(c, bool)}
        if isinstance(raw_codes, list)
        else set()
    )
    raw_markers = seat_cfg.get("uncertain_markers")
    markers = (
        [str(m).lower() for m in raw_markers if isinstance(m, str) and m.strip()]
        if isinstance(raw_markers, list)
        else []
    )
    low = str(out or "").lower()
    if codes and markers:
        return rc in codes and any(m in low for m in markers)
    if codes:
        return rc in codes
    if markers:
        return any(m in low for m in markers)
    return False


def _read_tail_text(fh: Any, max_bytes: int = 2000) -> str:
    fh.seek(0, os.SEEK_END)
    size = fh.tell()
    fh.seek(max(0, size - max_bytes), os.SEEK_SET)
    return fh.read().decode("utf-8", errors="replace")


def _default_run_cmd(
    cmd: list[str],
    cwd: str | None,
    stdin_text: str | None,
    timeout: int = 120,
    *,
    extra_env: dict[str, str] | None = None,
) -> tuple[int, str]:
    env = None
    if extra_env:
        env = dict(os.environ)
        env.update(extra_env)
    with (
        tempfile.TemporaryFile(mode="w+b") as out_fh,
        tempfile.TemporaryFile(mode="w+b") as err_fh,
        tempfile.TemporaryFile(mode="w+b") as in_fh,
    ):
        stdin_src: Any = subprocess.DEVNULL
        if stdin_text is not None:
            in_fh.write(stdin_text.encode("utf-8"))
            in_fh.seek(0)
            stdin_src = in_fh
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=cwd,
                stdin=stdin_src,
                stdout=out_fh,
                stderr=err_fh,
                env=env,
                start_new_session=True,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            return 1, str(exc)
        try:
            rc = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except OSError:
                pass
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass
            # Always SIGKILL the whole process group so grandchildren (e.g. cargo/rustc)
            # cannot survive even when the group leader exited promptly on SIGTERM.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except OSError:
                pass
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass
            s_out = _read_tail_text(out_fh, 2000).strip()
            s_err = _read_tail_text(err_fh, 2000).strip()
            if s_out and s_err:
                tail = f": {s_out[-250:]}\n{s_err[-350:]}"
            elif s_out or s_err:
                tail = f": {(s_out or s_err)[-600:]}"
            else:
                tail = ""
            return 124, f"command timed out after {timeout}s{tail}"
        stdout_tail = _read_tail_text(out_fh, 2000).strip()
        stderr_tail = _read_tail_text(err_fh, 2000).strip()
        if rc == 0:
            out = (stdout_tail or stderr_tail)[-400:]
        elif stdout_tail and stderr_tail:
            out = f"{stdout_tail[-350:]}\n{stderr_tail[-450:]}"
        else:
            out = (stdout_tail or stderr_tail)[-800:]
        return rc, out


def _detached_worker_alive(meta: dict[str, Any] | None) -> bool:
    if not isinstance(meta, dict):
        return False
    unit = str(meta.get("systemd_unit") or "").strip()
    if unit:
        try:
            proc = subprocess.run(
                ["systemctl", "--user", "is-active", "--quiet", unit],
                capture_output=True,
                timeout=5,
            )
            return proc.returncode == 0
        except (OSError, subprocess.SubprocessError):
            return False
    pid = meta.get("pid")
    if isinstance(pid, int) and not isinstance(pid, bool) and pid > 0:
        try:
            os.kill(pid, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
    return False


def _stop_detached_worker(meta: dict[str, Any] | None) -> None:
    if not isinstance(meta, dict):
        return
    unit = str(meta.get("systemd_unit") or "").strip()
    if unit:
        try:
            subprocess.run(
                ["systemctl", "--user", "stop", unit],
                capture_output=True,
                timeout=10,
            )
        except (OSError, subprocess.SubprocessError):
            pass
        return
    pid = meta.get("pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return
    if pid == os.getpid() or pid == os.getpgid(0):
        return
    # Verify cmdline before killing so PID reuse can never terminate an unrelated process.
    try:
        cmdline = Path(f"/proc/{pid}/cmdline").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return
    if "--run-detached" not in cmdline:
        return
    job_id = str(meta.get("job_id") or "")
    if job_id and job_id not in cmdline:
        return
    try:
        os.killpg(pid, signal.SIGKILL)
    except OSError:
        pass


def _prune_old_runs(
    root: Path,
    entries: dict[str, Any],
    now: float,
    max_age_seconds: int = 7 * 86400,
) -> None:
    runs_dir = root / "state" / "router" / "runs"
    if not runs_dir.is_dir():
        return
    active_paths: set[str] = set()
    for entry in entries.values():
        if isinstance(entry, dict) and entry.get("status") == "in_flight":
            det = entry.get("detached")
            if isinstance(det, dict):
                for k in ("job_path", "result_path", "log_path"):
                    val = det.get(k)
                    if val:
                        active_paths.add(str(val))
    for path in runs_dir.iterdir():
        if not path.is_file() or str(path) in active_paths:
            continue
        try:
            age = now - path.stat().st_mtime
            if age > max_age_seconds:
                path.unlink(missing_ok=True)
        except OSError:
            pass


def _launch_detached_cli(
    root: Path,
    fid: str,
    cmd: list[str],
    cwd: str | None,
    stdin_text: str | None,
    timeout: int,
    extra_env: dict[str, str],
    seat_cfg: dict[str, Any],
    *,
    config_path: str | None = None,
) -> dict[str, Any]:
    job_id = hashlib.sha256(f"{fid}:{time.time_ns()}:{secrets.token_hex(4)}".encode("utf-8")).hexdigest()[:16]
    runs_dir = root / "state" / "router" / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    try:
        runs_dir.chmod(0o700)
    except OSError:
        pass
    job_path = runs_dir / f"{job_id}.job.json"
    result_path = runs_dir / f"{job_id}.result.json"
    log_path = runs_dir / f"{job_id}.log"
    mode = str(seat_cfg.get("detach_mode") or "auto").strip().lower()
    use_systemd = (
        mode == "systemd_run"
        or (mode == "auto" and bool(os.environ.get("INVOCATION_ID")) and bool(shutil.which("systemd-run")))
    )
    unit_name = f"agent-bus-job-{job_id}" if use_systemd else None
    job_env = dict(extra_env or {})
    job_env.setdefault("AGENT_BUS_JOB_UNIT", unit_name or f"popen:{job_id}")
    job_doc: dict[str, Any] = {
        "job_id": job_id,
        "cmd": cmd,
        "cwd": cwd,
        "stdin_text": stdin_text,
        "timeout": int(timeout),
        "extra_env": job_env,
        "uncertain_exit_codes": seat_cfg.get("uncertain_exit_codes"),
        "uncertain_markers": seat_cfg.get("uncertain_markers"),
        "log_path": str(log_path),
        "result_path": str(result_path),
    }
    if config_path:
        job_doc["config_path"] = str(config_path)
    _atomic_write_json(job_path, job_doc, mode=0o600)

    worker_cmd = [sys.executable, str(Path(__file__).resolve()), "--run-detached", "--job-file", str(job_path)]
    try:
        if use_systemd:
            assert unit_name is not None
            subprocess.run(
                [
                    "systemd-run",
                    "--user",
                    f"--unit={unit_name}",
                    "--collect",
                    "--no-block",
                    "--property=KillMode=control-group",
                    f"--property=RuntimeMaxSec={int(timeout) + 90}",
                    "--property=Nice=10",
                    "--",
                    *worker_cmd,
                ],
                check=True,
                capture_output=True,
                text=True,
                timeout=15,
            )
            return {
                "job_id": job_id,
                "job_path": str(job_path),
                "result_path": str(result_path),
                "log_path": str(log_path),
                "systemd_unit": unit_name,
                "pid": None,
                "timeout": int(timeout),
            }

        proc = subprocess.Popen(
            worker_cmd,
            start_new_session=True,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
        )
        return {
            "job_id": job_id,
            "job_path": str(job_path),
            "result_path": str(result_path),
            "log_path": str(log_path),
            "systemd_unit": None,
            "pid": proc.pid,
            "timeout": int(timeout),
        }
    except Exception as exc:
        try:
            job_path.unlink(missing_ok=True)
        except OSError:
            pass
        if isinstance(exc, subprocess.CalledProcessError):
            detail = (exc.stderr or exc.stdout or str(exc)).strip()[:300]
            raise RuntimeError(f"systemd-run failed (exit {exc.returncode}): {detail}") from exc
        raise


def _trigger_detached_reconcile(config_path: str | None, extra_env: dict[str, str] | None) -> None:
    if not config_path:
        return
    try:
        env = dict(os.environ)
        if isinstance(extra_env, dict) and extra_env.get("AGENT_BUS_ROOT"):
            env["AGENT_BUS_ROOT"] = str(extra_env["AGENT_BUS_ROOT"])
        subprocess.run(
            [
                sys.executable,
                str(Path(__file__).resolve()),
                "--config",
                str(config_path),
                "--retry-failed",
                "--go",
            ],
            capture_output=True,
            timeout=15,
            env=env,
        )
    except Exception:
        pass


def run_detached_job(job_path: Path) -> int:
    result_path: Path | None = None
    config_path: str | None = None
    extra_env: dict[str, str] | None = None
    wrote_result = False
    try:
        job = json.loads(job_path.read_text(encoding="utf-8"))
        if job.get("result_path"):
            result_path = Path(job["result_path"])
        if job.get("config_path"):
            config_path = str(job["config_path"])
        cmd = [str(a) for a in job["cmd"]]
        cwd = job.get("cwd")
        stdin_text = job.get("stdin_text")
        timeout = int(job.get("timeout", 120))
        extra_env = job.get("extra_env") if isinstance(job.get("extra_env"), dict) else None
        seat_cfg = {
            "uncertain_exit_codes": job.get("uncertain_exit_codes"),
            "uncertain_markers": job.get("uncertain_markers"),
        }
        rc, out = _default_run_cmd(cmd, cwd, stdin_text, timeout, extra_env=extra_env)
        log_path = Path(job["log_path"])
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text(out + ("\n" if out and not out.endswith("\n") else ""), encoding="utf-8")
        try:
            log_path.chmod(0o600)
        except OSError:
            pass
        result_path = Path(job["result_path"])
        _atomic_write_json(
            result_path,
            {
                "rc": rc,
                "out": out,
                "uncertain": _cli_result_is_uncertain(rc, out, seat_cfg),
                "finished_at": _iso(time.time()),
            },
            mode=0o600,
        )
        wrote_result = True
        return 0
    except Exception as exc:
        if result_path is not None and not wrote_result:
            try:
                _atomic_write_json(
                    result_path,
                    {
                        "rc": 70,
                        "out": f"detached worker exception: {exc}",
                        "uncertain": True,
                        "finished_at": _iso(time.time()),
                    },
                    mode=0o600,
                )
                wrote_result = True
            except Exception:
                pass
        return 70
    finally:
        try:
            job_path.unlink(missing_ok=True)
        except OSError:
            pass
        if wrote_result:
            _trigger_detached_reconcile(config_path, extra_env)


def _deliver_one(
    event: dict[str, Any],
    seat: str,
    seat_cfg: dict[str, Any],
    *,
    config: dict[str, Any],
    dry_run: bool,
    http_post: Callable[[str, dict[str, str], dict[str, Any], int], tuple[int, str]] = _default_http_post,
    run_cmd: Callable[[list[str], str | None, str | None, int], tuple[int, str]] = _default_run_cmd,
    state_root: Path | None = None,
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
        if seat_cfg.get("relay_via"):
            payload.update({
                "target_agent_id": seat_cfg.get("agent_id"),
                "relay_via": seat_cfg["relay_via"],
                "refs": dict(refs),
            })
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
        inferred_repo = _infer_event_repo(event, config=config)
        cwd = repo_roots.get(inferred_repo) or seat_cfg.get("cwd")
        if cwd:
            cwd = str(Path(str(cwd)).expanduser())
        stdin_text = json.dumps({k: v for k, v in event.items() if not k.startswith("_")}) if seat_cfg.get("stdin_json") else None
        try:
            parent_hop = int(refs.get("hop", 0))
        except (TypeError, ValueError):
            parent_hop = 0
        if seat_cfg.get("detach") and run_cmd is _default_run_cmd:
            target_root = state_root if state_root is not None else bus_root()
            meta = _launch_detached_cli(
                target_root,
                f"{key}::{seat}",
                cmd,
                cwd,
                stdin_text,
                int(seat_cfg.get("timeout", 120)),
                {"AGENT_BUS_PARENT_HOP": str(parent_hop), "AGENT_BUS_ROOT": str(target_root)},
                seat_cfg,
                config_path=config.get("_config_path"),
            )
            return DeliveryResult(
                seat=seat,
                event_key=key,
                adapter=adapter,
                status="in_flight",
                detail=f"detached job {meta['job_id']} (log: {meta['log_path']})",
                detached_meta=meta,
            )
        if run_cmd is _default_run_cmd:
            rc, out = _default_run_cmd(
                cmd, cwd, stdin_text, int(seat_cfg.get("timeout", 120)),
                extra_env={"AGENT_BUS_PARENT_HOP": str(parent_hop)},
            )
        else:
            rc, out = run_cmd(cmd, cwd, stdin_text, int(seat_cfg.get("timeout", 120)))
        if rc == 0:
            return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="delivered", detail=out or "exit 0")
        return DeliveryResult(
            seat=seat,
            event_key=key,
            adapter=adapter,
            status="error",
            detail=f"exit {rc}: {out}",
            uncertain=_cli_result_is_uncertain(rc, out, seat_cfg),
        )

    if adapter in ("herdr_pane", "herdr"):
        return _deliver_herdr(event, seat, seat_cfg, adapter, config, run_cmd, state_root=state_root)

    return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="error", detail=f"unknown adapter: {adapter!r}")


def _herdr_run_cmd(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int = 10) -> tuple[int, str]:
    """Herdr discovery returns JSON larger than the legacy 400-character command output."""
    env = os.environ.copy()
    for k in ("HERDR_SESSION", "HERDR_SOCKET_PATH", "HERDR_PANE_ID"):
        env.pop(k, None)
    try:
        p = subprocess.run(cmd, cwd=cwd, input=stdin_text, capture_output=True, text=True,
                           timeout=timeout, env=env)
    except FileNotFoundError:
        return 127, "herdr executable not found"
    except subprocess.TimeoutExpired:
        return 124, "herdr command timed out"
    except OSError as exc:
        return 1, str(exc)
    if p.returncode:
        return p.returncode, ((p.stderr or "") + "\n" + (p.stdout or "")).strip()
    return 0, (p.stdout or "").strip()


def _foreground_matches(info: dict[str, Any], kind: str) -> bool:
    """Reject retained/suspended agents when the foreground process is a shell or another app."""
    for proc in info.get("foreground_processes") or []:
        if not isinstance(proc, dict):
            continue
        argv = [str(a) for a in (proc.get("argv") or [])]
        candidates = [str(proc.get("name") or "")]
        if argv:
            candidates.append(argv[0])
            if Path(argv[0]).name in ("node", "bun", "deno") and len(argv) > 1:
                candidates.append(argv[1])
        pid = proc.get("pid")
        if isinstance(pid, int):
            try:
                candidates.append(os.readlink(f"/proc/{pid}/exe"))
            except OSError:
                pass
        for c in candidates:
            name = Path(c).name.lower()
            if kind == "claude":
                if name in ("claude", "claude-code") or "/claude/versions/" in c or "/@anthropic-ai/claude-code/" in c:
                    return True
            elif kind == "grok":
                if name in ("grok", "grok-cli", "grok-build", "agent-host") or name.startswith("agent-host-"):
                    return True
                if name == "agent" and "/.grok/" in c:
                    return True
            elif name == kind:
                return True
    return False


_GITHUB_REPO_RE = re.compile(r"^https?://github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+?)(?:\.git)?(?:/|$)")
_DEFAULT_LANE_REPOS: dict[str, str] = {
    "nil": "cessnajim/northidaholabs",
    "north_idaho_labs": "cessnajim/northidaholabs",
    "nil_site": "cessnajim/northidaholabs",
    "latah": "cessnajim/latah-dispatch",
    "latah_dispatch": "cessnajim/latah-dispatch",
    "news_latah": "cessnajim/latah-dispatch",
    "naturenet_site": "cessnajim/naturenet-site",
    "weather_brief": "cessnajim/weather-brief",
    "rnn": "cessnajim/weather-brief",
    "pcc": "northidaholabs/pointcloudcraft",
    "corridor": "northidaholabs/pointcloudcraft",
    "pointcloudcraft": "northidaholabs/pointcloudcraft",
}
_DEFAULT_SITE_REPOS: dict[str, str] = {
    "northidaholabs.com": "cessnajim/northidaholabs",
    "www.northidaholabs.com": "cessnajim/northidaholabs",
    "bim.northidaholabs.com": "cessnajim/northidaholabs",
    "news.latah.northidaholabs.com": "cessnajim/latah-dispatch",
    "naturenet.ai": "cessnajim/naturenet-site",
    "www.naturenet.ai": "cessnajim/naturenet-site",
    "atlas.naturenet.ai": "cessnajim/naturenet-site",
}
_DEFAULT_PRODUCT_REPOS: dict[str, str] = {
    "pointcloudcraft": "northidaholabs/pointcloudcraft",
    "corridor/pcc": "northidaholabs/pointcloudcraft",
    "laz-to-dxf": "northidaholabs/laz-to-dxf-plugins",
    "laz-to-dxf-plugins": "northidaholabs/laz-to-dxf-plugins",
    "northidaholabs.com": "cessnajim/northidaholabs",
    "naturenet-site": "cessnajim/naturenet-site",
    "naturenetdatahub": "cessnajim/naturenetdatahub",
    "weather-brief": "cessnajim/weather-brief",
    "rnn": "cessnajim/weather-brief",
}


def _resolve_repo_mapping(config: dict[str, Any] | None, key: str, defaults: dict[str, str]) -> dict[str, str]:
    merged = dict(defaults)
    raw = (config or {}).get(key)
    if isinstance(raw, dict):
        for k, v in raw.items():
            norm_k = str(k).strip().lower()
            norm_v = str(v or "").strip()
            if not norm_k:
                continue
            if norm_v:
                merged[norm_k] = norm_v
            else:
                merged.pop(norm_k, None)
    return merged


def _infer_event_repo(event: dict[str, Any], *, config: dict[str, Any] | None = None) -> str:
    """Resolve owner/repo from explicit refs.repo, topic, refs.pr GitHub URL, or exact lane/site/product maps."""
    refs = event.get("refs") or {}
    if not isinstance(refs, dict):
        refs = {}
    explicit = str(refs.get("repo") or "").strip()
    if explicit:
        return explicit
    topic = str(event.get("topic") or "").strip()
    if topic == "pcc.bug_reported":
        return "northidaholabs/pointcloudcraft"
    pr_url = str(refs.get("pr") or "").strip()
    if pr_url:
        m = _GITHUB_REPO_RE.match(pr_url)
        if m:
            return m.group(1)
    lane = str(refs.get("lane") or "").strip().lower()
    if lane:
        lane_map = _resolve_repo_mapping(config, "lane_repos", _DEFAULT_LANE_REPOS)
        if lane in lane_map:
            return lane_map[lane]
    site_raw = str(refs.get("site") or "").strip().lower()
    if site_raw:
        host = site_raw.split("://", 1)[-1].split("/", 1)[0].split(":", 1)[0]
        site_map = _resolve_repo_mapping(config, "site_repos", _DEFAULT_SITE_REPOS)
        if host in site_map:
            return site_map[host]
    product = str(refs.get("product") or "").strip().lower()
    if product:
        product_map = _resolve_repo_mapping(config, "product_repos", _DEFAULT_PRODUCT_REPOS)
        if product in product_map:
            return product_map[product]
    return ""


def _deliver_herdr(event, seat, seat_cfg, adapter, config, run_cmd, *, state_root: Path | None = None) -> "DeliveryResult":
    key = str(event.get("idempotency_key", ""))

    def result(status, detail, uncertain=False):
        return DeliveryResult(seat=seat, event_key=key, adapter=adapter, status=status,
                              detail=detail, uncertain=uncertain)

    kinds = seat_cfg.get("herdr_agents") or {"Claude Code": ["claude"], "Grok CLI": ["grok"]}.get(seat, [])
    if isinstance(kinds, str):
        kinds = [kinds]
    kinds = [str(k).lower() for k in kinds]
    if not kinds:
        return result("unavailable", "no Herdr agent kind configured")

    runner = _herdr_run_cmd if run_cmd is _default_run_cmd else run_cmd
    binary = str(Path(str(seat_cfg.get("herdr_bin") or "~/.local/bin/herdr")).expanduser())

    def query(*args):
        rc, out = runner([binary, *args], None, None, 10)
        if rc:
            raise RuntimeError(f"herdr {' '.join(args[:4])} exited {rc}")
        data = json.loads(out)
        if not isinstance(data, dict) or data.get("error"):
            raise ValueError("invalid Herdr response")
        return data

    refs = event.get("refs") or {}
    explicit_repo = str(refs.get("repo") or "").strip() if isinstance(refs, dict) else ""
    repo = explicit_repo or _infer_event_repo(event, config=config)
    wanted = None
    if repo:
        mapped = (config.get("repo_roots") or {}).get(repo)
        if mapped:
            wanted = Path(str(mapped)).expanduser().resolve()
        elif explicit_repo:
            return result("unavailable", f"no repo root mapped for {repo}")

    def eligible(a):
        if not isinstance(a, dict) or str(a.get("agent") or "").lower() not in kinds:
            return False
        if a.get("agent_status") not in ("idle", "done"):
            return False
        if a.get("interactive_ready") is False or a.get("launch_pending") is True:
            return False
        if not a.get("pane_id"):
            return False
        if wanted is not None:
            cwd = a.get("foreground_cwd") or a.get("cwd")
            if not cwd:
                return False
            p = Path(str(cwd)).expanduser().resolve()
            if p != wanted and wanted not in p.parents:
                return False
        return True

    prompt = build_prompt(event, seat)
    # Never pass terminal control characters into a pane.
    prompt = "".join(ch for ch in prompt if ch in "\n\t" or (ord(ch) >= 32 and not 127 <= ord(ch) <= 159))

    try:
        sessions = query("session", "list", "--json").get("sessions") or []
    except Exception as exc:
        return result("unavailable", f"Herdr unavailable: {exc}")

    candidates = []
    allowed_sessions = seat_cfg.get("herdr_sessions")
    for s in sessions:
        if not isinstance(s, dict) or not s.get("running") or not s.get("name"):
            continue
        name = str(s["name"])
        if allowed_sessions and name not in allowed_sessions:
            continue
        try:
            agents = query("--session", name, "agent", "list").get("result", {}).get("agents") or []
        except Exception:
            continue
        for a in agents:
            if eligible(a):
                candidates.append((name, a))
    candidates.sort(key=lambda x: 0 if x[1].get("agent_status") == "idle" else 1)

    preferred: tuple[str, str] | None = None
    corr_keys = [
        f"{rk}:{refs[rk]}"
        for rk in ("work_id", "request_id", "bug_id")
        if refs.get(rk)
    ]
    if corr_keys and state_root is not None:
        try:
            aff_store = router_store.RouterStore(state_root / "state" / "router")
            preferred = aff_store.lookup_pane_affinity(corr_keys, seat)
        except Exception:
            preferred = None
    if preferred is not None:
        candidates.sort(
            key=lambda x: (
                0 if (x[0], str(x[1].get("pane_id") or "")) == preferred else 1,
                0 if x[1].get("agent_status") == "idle" else 1,
            )
        )

    for name, a in candidates:
        pane = str(a["pane_id"])
        kind = str(a["agent"]).lower()
        try:
            got = query("--session", name, "agent", "get", pane).get("result", {})
            current = got.get("agent") if isinstance(got.get("agent"), dict) else got
            if not eligible(current):
                continue
            if current.get("pane_id") != pane or current.get("agent") != a.get("agent"):
                continue
            if a.get("terminal_id") and current.get("terminal_id") != a.get("terminal_id"):
                continue
            info = query("--session", name, "pane", "process-info", "--pane", pane).get("result", {}).get("process_info") or {}
            if not _foreground_matches(info, kind):
                continue
        except Exception:
            continue

        try:
            rc, out = runner([binary, "--session", name, "agent", "prompt", pane, prompt], None, None, 15)
        except Exception as exc:
            return result("error", f"Herdr submission uncertain in {name}/{pane}: {exc}", True)
        code = ""
        data = None
        for line in [out, *str(out).splitlines()]:
            try:
                parsed = json.loads(line)
            except (ValueError, TypeError):
                continue
            if isinstance(parsed, dict):
                data = parsed
                err = parsed.get("error")
                if isinstance(err, dict):
                    code = str(err.get("code") or "")
                elif isinstance(err, str):
                    code = err
                break
        if rc == 0 and not (isinstance(data, dict) and data.get("error")):
            return result("delivered", f"submitted to Herdr session {name}, pane {pane}")
        if code in {
            "agent_blocked", "agent_not_found", "agent_not_ready", "agent_pane_not_found",
            "agent_pane_unavailable", "pane_not_found", "target_pane_not_found", "empty_agent_prompt",
        } or rc in (2, 127):
            return result("unavailable", f"Herdr rejected submission before input: {code or rc}")
        return result("error", f"Herdr submission uncertain in {name}/{pane}: exit {rc}: {str(out)[:300]}", True)

    return result("unavailable", f"no live idle matching Herdr agent for {seat}")


def adapter_chain(seat_cfg: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    if "adapters" in seat_cfg:
        raw = seat_cfg["adapters"]
        if not isinstance(raw, list) or not raw:
            return [("", dict(seat_cfg))]
    else:
        raw = [seat_cfg.get("adapter", "")]
    chain = []
    for item in raw:
        cfg = dict(seat_cfg)
        cfg.pop("adapters", None)
        if isinstance(item, dict):
            name = str(item.get("adapter") or item.get("name") or item.get("type") or "").strip()
            cfg.update({k: v for k, v in item.items() if k not in ("adapter", "name", "type")})
        else:
            name = str(item).strip()
        cfg["adapter"] = name
        chain.append((name, cfg))
    return chain


def _effective_config(seat_cfg: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
    relay = seat_cfg.get("relay_via")
    if not relay:
        return dict(seat_cfg)
    parent = (config.get("seats") or {}).get(relay) or {}
    inherited = {}
    for k in ("url", "url_env", "bearer_env", "signature_env", "signature_mode", "signature_header", "timeout"):
        if k in parent:
            inherited[k] = parent[k]
    inherited.update(seat_cfg)
    return inherited


def _redact(value: Any, config: dict[str, Any] | None = None) -> str:
    text = str(value)
    names = set()
    for name in os.environ:
        if re.search(r"SECRET|TOKEN|PASSWORD|PASSWD|CSRF|AUTHORIZATION|API_KEY|WEBHOOK_URL", name, re.I):
            names.add(name)

    def collect(x):
        if isinstance(x, dict):
            for k, v in x.items():
                if k in ("url_env", "bearer_env", "signature_env", "csrf_env", "address_env") and isinstance(v, str):
                    names.add(v)
                else:
                    collect(v)
        elif isinstance(x, list):
            for v in x:
                collect(v)
    collect(config or {})
    values = {os.environ.get(n, "").strip() for n in names}
    for v in sorted((v for v in values if v), key=len, reverse=True):
        if len(v) >= 4:
            text = text.replace(v, "[REDACTED]")
    return re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+", r"\1[REDACTED]", text)


def deliver_to_seat(
    event: dict[str, Any],
    seat: str,
    seat_cfg: dict[str, Any],
    *,
    config: dict[str, Any],
    dry_run: bool,
    http_post: Callable[[str, dict[str, str], dict[str, Any], int], tuple[int, str]] = _default_http_post,
    run_cmd: Callable[[list[str], str | None, str | None, int], tuple[int, str]] = _default_run_cmd,
    state_root: Path | None = None,
) -> DeliveryResult:
    key = str(event.get("idempotency_key", ""))
    effective = _effective_config(seat_cfg, config)
    chain = adapter_chain(effective)
    if dry_run:
        names = " -> ".join(name for name, _ in chain)
        detail = f"would deliver via {names}"
        if effective.get("relay_via"):
            detail += f" (relay via {effective['relay_via']} to {effective.get('agent_id')})"
        return DeliveryResult(seat=seat, event_key=key, adapter=chain[0][0], status="dry_run", detail=detail)

    trace: list[dict[str, Any]] = []
    last = None
    for name, cfg in chain:
        try:
            if effective.get("relay_via") and name == "webhook":
                if not effective.get("agent_id"):
                    raise ValueError("relay seat has no target agent_id")
                if effective["relay_via"] not in (config.get("seats") or {}):
                    raise ValueError("relay seat is not configured")
            res = _deliver_one(event, seat, cfg, config=config, dry_run=False,
                               http_post=http_post, run_cmd=run_cmd, state_root=state_root)
        except Exception as exc:
            res = DeliveryResult(seat=seat, event_key=key, adapter=name, status="error",
                                 detail=f"{type(exc).__name__}: {exc}")
        res.detail = _redact(res.detail, config)
        status = "failed" if res.status == "error" else res.status
        trace.append({"adapter": name, "status": status, "detail": res.detail[:400]})
        res.adapter_trace = list(trace)
        if res.status in ("delivered", "in_flight"):
            return res
        last = res
        if res.uncertain:
            break
    assert last is not None
    if len(chain) > 1:
        last.detail = "; ".join(f"{t['adapter']}: {t['status']} ({t['detail']})" for t in trace)
    if last.status != "error":
        last.status = "error"
    return last


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="seconds")


def _epoch(value: Any) -> float:
    if value is None:
        return float("inf")
    if isinstance(value, (int, float)):
        return float(value)
    return datetime.fromisoformat(str(value)).timestamp()


def _load_failed(
    path: Path,
    now_ts: float | None = None,
    *,
    dry_run: bool = False,
) -> tuple[dict[str, Any], Path | None]:
    ts = time.time() if now_ts is None else now_ts
    return router_store._load_legacy_failed(path, ts, dry_run=dry_run)


def _uses_larry_webhook(seat: str, seat_cfg: dict[str, Any] | None, config: dict[str, Any]) -> bool:
    if _norm_seat(seat) in ("grok bot", "larry"):
        return True
    if not seat_cfg:
        return False
    if seat_cfg.get("relay_via"):
        return True
    larry = (config.get("seats") or {}).get("Grok Bot") or {}
    for name, cfg in adapter_chain(_effective_config(seat_cfg, config)):
        if name != "webhook":
            continue
        for k in ("url_env", "bearer_env", "signature_env"):
            v = cfg.get(k)
            if v and (v in ("GROK_BOT_WEBHOOK_URL", "GROK_BOT_WEBHOOK_SECRET") or v == larry.get(k)):
                return True
        if cfg.get("url"):
            larry_url = larry.get("url") or os.environ.get(str(larry.get("url_env") or "GROK_BOT_WEBHOOK_URL"), "")
            if larry_url and cfg["url"] == larry_url:
                return True
    return str(seat_cfg.get("agent_id") or "") == LARRY_ID


def _default_publish_alert(root: Path, alert: dict[str, Any]) -> None:
    try:
        out = publish.publish_event(
            topic=ALERT_TOPIC,
            actor="bus-router",
            key=alert["key"],
            refs=dict(alert["refs"]),
            note=str(alert["note"]),
            root=root,
        )
    except publish.PublishError as exc:
        raise RuntimeError(f"alert publisher failed ({exc.exit_code}): {str(exc)[:300]}") from exc
    if out.get("status") not in ("published", "duplicate"):
        raise RuntimeError(f"unexpected alert publisher status: {out.get('status')}")


def _seat_max_in_flight(cfg: dict[str, Any] | None) -> int:
    if not isinstance(cfg, dict):
        return 1
    raw_adapters = cfg.get("adapters")
    if isinstance(raw_adapters, list):
        link_vals = [
            max(1, int(item["max_in_flight"]))
            for item in raw_adapters
            if isinstance(item, dict)
            and isinstance(item.get("max_in_flight"), int)
            and not isinstance(item.get("max_in_flight"), bool)
        ]
        if link_vals:
            return min(link_vals)
    if isinstance(cfg.get("max_in_flight"), int) and not isinstance(cfg.get("max_in_flight"), bool):
        return max(1, int(cfg["max_in_flight"]))
    return 1


def _seat_detach_enabled(cfg: dict[str, Any] | None) -> bool:
    if not isinstance(cfg, dict):
        return False
    chain = adapter_chain(cfg)
    cli_links = [(n, c) for n, c in chain if n in ("cli_oneshot", "command")]
    if cli_links:
        return any(bool(c.get("detach")) for _, c in cli_links)
    return bool(cfg.get("detach"))


def route_pending(
    root: Path,
    config: dict[str, Any],
    *,
    dry_run: bool = True,
    now_epoch: float | None = None,
    http_post: Callable[[str, dict[str, str], dict[str, Any], int], tuple[int, str]] = _default_http_post,
    run_cmd: Callable[[list[str], str | None, str | None, int], tuple[int, str]] = _default_run_cmd,
    publish_alert: Callable[[Path, dict[str, Any]], None] | None = None,
    retry_only: bool = False,
) -> list[DeliveryResult]:
    """Process new events and due retries with idempotency, hop-cap, and rate limits."""
    state_dir = root / "state" / "router"
    state_dir.mkdir(parents=True, exist_ok=True)
    lock_path = state_dir / "router.lock"
    store = router_store.RouterStore(state_dir)

    now = time.time() if now_epoch is None else now_epoch
    max_hops = int(config.get("max_hops", 3))
    rate_window = int(config.get("rate_window_seconds", 300))
    max_wakes = int(config.get("max_wakes_per_window", 3))
    retry_cfg = config.get("retry") or {}
    max_attempts = max(1, int(retry_cfg.get("max_attempts", 4)))
    base_delay = max(1, int(retry_cfg.get("base_delay_seconds", 60)))
    max_delay = max(base_delay, int(retry_cfg.get("max_delay_seconds", 3600)))
    max_entries = max(1, int(retry_cfg.get("max_entries", 200)))

    results: list[DeliveryResult] = []
    with lock_path.open("w", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        cursor, delivered, failed, quarantined_state = store.load_state(dry_run=dry_run, now_ts=now)
        delivered_keys: dict[str, str] = delivered.setdefault("keys", {})
        recent_wakes: dict[str, list[float]] = delivered.setdefault("recent_wakes", {})
        entries: dict[str, dict[str, Any]] = failed["entries"]
        failed_changed = False
        delivered_dirty = False
        catalog = _load_catalog_for_router(root)
        routing_doc = _load_routing_for_router(root)
        if quarantined_state is not None and not dry_run:
            alert = {
                "key": f"router-corrupt-failed-{quarantined_state.name}-{int(now)}",
                "refs": {
                    "event_key": quarantined_state.name,
                    "seat": "bus-router",
                    "attempts": 1,
                    "status": "corrupt_state_quarantined",
                    "hop": 1,
                },
                "note": (
                    f"Quarantined corrupt state/router/{quarantined_state.name.split('.corrupt-')[0]} to "
                    f"{quarantined_state.name} and continued routing; "
                    f"state was recovered from last exported snapshots (may be up to one run stale); verify pending retries."
                ),
            }
            try:
                (publish_alert or _default_publish_alert)(root, alert)
            except Exception as exc:
                print(f"bus_router: could not publish corrupt-state alert: {_redact(exc, config)}", file=sys.stderr)

        events, next_cursor = read_new_events(root / "events", cursor)
        seats_cfg = config.get("seats") or {}

        def _persist_state(*, export_cursor: bool = False, export_delivered: bool = False, export_failed: bool = False) -> None:
            store.save_state(
                cursor=next_cursor if export_cursor else cursor,
                delivered=delivered,
                failed=failed,
                write_snapshots=True,
                export_cursor=export_cursor,
                export_delivered=export_delivered,
                export_failed=export_failed,
            )

        def save_failed(*, export_delivered: bool = False):
            nonlocal failed_changed
            while len(entries) > max_entries:
                victim = None
                for status in ("resolved", "dead_letter", "retrying"):
                    candidates = [k for k, v in entries.items() if v.get("status") == status]
                    if candidates:
                        victim = candidates[0]
                        break
                if victim is None:
                    victim = next(iter(entries))
                removed = entries.pop(victim)
                failed["evicted"] = int(failed.get("evicted", 0)) + 1
                print(f"bus_router: failure state limit reached; evicted {removed.get('status')} entry "
                      f"key={removed.get('event_key')} seat={removed.get('seat')}", file=sys.stderr)
            _persist_state(export_delivered=export_delivered, export_failed=True)
            failed_changed = True

        def _is_alert_suppressed(seat: str, seat_cfg: dict[str, Any] | None, ev: dict[str, Any]) -> bool:
            return (
                _uses_larry_webhook(seat, seat_cfg, config)
                or str(ev.get("topic") or "").startswith("alert.")
                or ev.get("actor") == "bus-router"
            )

        def _resolve_entry(entry: dict[str, Any], resolution: str) -> None:
            entry.update(
                status="resolved",
                next_retry_at=None,
                updated_at=_iso(now),
                resolution=resolution,
            )
            entry.pop("delivery_event", None)
            if entry.get("alert_status") in ("pending", "rate_deferred", "waiter_deferred"):
                entry["alert_status"] = "suppressed"

        def emit_alert(fid: str):
            entry = entries.get(fid)
            if not entry or entry.get("alert_status") != "pending":
                return
            seat = entry["seat"]
            if _is_alert_suppressed(seat, seats_cfg.get(seat), entry["event"]):
                entry["alert_status"] = "suppressed"
                save_failed()
                return
            suffix = str(entry.get("alert_key_suffix") or "").strip()
            raw_key = f"{fid}::{suffix}" if suffix else fid
            alert_key = "router-failure-" + hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:24]
            if alert_key in failed["alerted"]:
                entry["alert_status"] = "sent"
                save_failed()
                return
            custom_note = str(entry.get("alert_note") or "").strip()
            note = custom_note or (
                f"Agent-bus delivery to {seat} failed for {entry['event_key']}; "
                f"{entry['status']}. See state/router/failed.json."
            )
            alert = {
                "key": alert_key,
                "refs": {
                    "event_key": entry["event_key"],
                    "seat": seat,
                    "attempts": entry["attempts"],
                    "status": entry["status"],
                    "hop": 1,
                },
                "note": _redact(note, config)[:400],
            }
            try:
                (publish_alert or _default_publish_alert)(root, alert)
            except Exception as exc:
                print(f"bus_router: could not publish failure alert for seat={seat} key={entry['event_key']}: "
                      f"{_redact(exc, config)}", file=sys.stderr)
                return
            entry["alert_status"] = "sent"
            failed["alerted"].append(alert_key)
            failed["alerted"] = failed["alerted"][-2000:]
            save_failed()

        def record_failure(ev, key, seat, res):
            fid = f"{key}::{seat}"
            previous = entries.get(fid)
            attempts = int(previous.get("attempts", 0)) + 1 if previous else 1
            limit = int(previous.get("max_attempts", max_attempts)) if previous else max_attempts
            dead = attempts >= limit or res.uncertain
            clean = {k: v for k, v in ev.items() if not k.startswith("_")}
            refs = clean.get("refs") or {}
            summary = {
                "topic": clean.get("topic"),
                "actor": clean.get("actor"),
                "idempotency_key": key,
                "ts": clean.get("ts"),
                "work_id": refs.get("work_id"),
                "owner": refs.get("owner"),
                "note": _redact(clean.get("note", ""), config)[:400],
            }
            suppressed = (
                _uses_larry_webhook(seat, seats_cfg.get(seat), config)
                or str(ev.get("topic", "")).startswith("alert.")
                or ev.get("actor") == "bus-router"
            )
            last_error = _redact(res.detail, config)
            handler = router_handlers.handler_for_topic(str(ev.get("topic") or ""))
            if handler is not None and res.uncertain:
                last_error = handler.annotate_uncertain_failure(root, ev, key, last_error)
            prev_alert = previous.get("alert_status") if previous else None
            if previous and previous.get("status") == "in_flight" and prev_alert == "suppressed":
                next_alert = "suppressed" if suppressed else "pending"
            elif previous and prev_alert not in (None, "rate_deferred", "waiter_deferred"):
                next_alert = prev_alert
            else:
                next_alert = "suppressed" if suppressed else "pending"
            delay = min(max_delay, base_delay * (2 ** (attempts - 1)))
            src_file = ev.get("_source_file") or (previous.get("source_file") if previous else None)
            src_line = ev.get("_source_line") if isinstance(ev.get("_source_line"), int) else (previous.get("source_line") if previous else None)
            entries[fid] = {
                "event_key": key,
                "seat": seat,
                "attempts": attempts,
                "max_attempts": limit,
                "next_retry_at": None if dead else _iso(now + delay),
                "last_error": last_error[:1200],
                "adapter_trace": res.adapter_trace,
                "event": summary,
                "delivery_event": clean,
                "source_file": str(src_file) if src_file else None,
                "source_line": int(src_line) if isinstance(src_line, int) else None,
                "status": "dead_letter" if dead else "retrying",
                "first_failed_at": previous.get("first_failed_at") if previous else _iso(now),
                "updated_at": _iso(now),
                "alert_status": next_alert,
            }
            save_failed()
            entry = entries[fid]
            print(f"bus_router: delivery failed seat={seat} key={key} attempt={attempts}/{limit} "
                  f"status={entry['status']} next_retry_at={entry['next_retry_at']} error={entry['last_error']}",
                  file=sys.stderr)
            emit_alert(fid)

        def record_in_flight(ev, key, seat, seat_cfg, res, wakes):
            fid = f"{key}::{seat}"
            previous = entries.get(fid)
            clean = {k: v for k, v in ev.items() if not k.startswith("_")}
            refs = clean.get("refs") or {}
            summary = {
                "topic": clean.get("topic"),
                "actor": clean.get("actor"),
                "idempotency_key": key,
                "ts": clean.get("ts"),
                "work_id": refs.get("work_id"),
                "owner": refs.get("owner"),
                "note": _redact(clean.get("note", ""), config)[:400],
            }
            det_meta = res.detached_meta if isinstance(res.detached_meta, dict) else {}
            raw_to = det_meta.get("timeout")
            if isinstance(raw_to, int) and not isinstance(raw_to, bool):
                timeout_s = raw_to
            elif isinstance(seat_cfg, dict):
                timeout_s = int(seat_cfg.get("timeout", 120))
            else:
                timeout_s = 120
            prev_alert = previous.get("alert_status") if previous else None
            entries[fid] = {
                "event_key": key,
                "seat": seat,
                "attempts": int(previous.get("attempts", 0)) if previous else 0,
                "max_attempts": int(previous.get("max_attempts", max_attempts)) if previous else max_attempts,
                "next_retry_at": None,
                "last_error": "",
                "adapter_trace": res.adapter_trace,
                "event": summary,
                "delivery_event": clean,
                "status": "in_flight",
                "detached": res.detached_meta,
                "started_at": _iso(now),
                "deadline_at": _iso(now + timeout_s + 60),
                "first_failed_at": previous.get("first_failed_at") if previous else _iso(now),
                "updated_at": _iso(now),
                "alert_status": prev_alert if prev_alert == "sent" else "suppressed",
            }
            nonlocal delivered_dirty
            wakes.append(now)
            recent_wakes[seat] = wakes
            delivered_dirty = True
            _persist_state(export_delivered=True)
            save_failed()

        def _make_deferred_entry(
            ev: dict[str, Any],
            key: str,
            seat: str,
            *,
            next_retry_at: str,
            last_error: str,
            alert_status: str,
        ) -> dict[str, Any]:
            clean = {k: v for k, v in ev.items() if not k.startswith("_")}
            ev_refs = clean.get("refs") or {}
            return {
                "event_key": key,
                "seat": seat,
                "attempts": 0,
                "max_attempts": max_attempts,
                "next_retry_at": next_retry_at,
                "last_error": last_error,
                "adapter_trace": [],
                "event": {
                    "topic": clean.get("topic"),
                    "actor": clean.get("actor"),
                    "idempotency_key": key,
                    "ts": clean.get("ts"),
                    "work_id": ev_refs.get("work_id"),
                    "owner": ev_refs.get("owner"),
                    "note": _redact(clean.get("note", ""), config)[:400],
                },
                "delivery_event": clean,
                "source_file": str(ev["_source_file"]) if ev.get("_source_file") else None,
                "source_line": int(ev["_source_line"]) if isinstance(ev.get("_source_line"), int) else None,
                "status": "retrying",
                "first_failed_at": _iso(now),
                "updated_at": _iso(now),
                "alert_status": alert_status,
            }

        def mark_delivered(fid, seat, wakes):
            nonlocal delivered_dirty
            delivered_keys[fid] = _iso(now)
            wakes.append(now)
            recent_wakes[seat] = wakes
            delivered_dirty = True
            _persist_state(export_delivered=True)

        completed = set()
        for ev in events:
            if ev.get("topic") == "work.done":
                wid = (ev.get("refs") or {}).get("work_id")
                if wid:
                    completed.add(str(wid))

        def _in_flight_count(seat_name: str) -> int:
            return sum(
                1 for e in entries.values()
                if isinstance(e, dict) and e.get("seat") == seat_name and e.get("status") == "in_flight"
            )

        def _reconcile_detached_result(fid: str, entry: dict[str, Any], ev: dict[str, Any], key: str, seat: str, adapter: str, res_file: Path) -> None:
            if dry_run:
                results.append(DeliveryResult(
                    seat=seat, event_key=key, adapter=adapter, status="dry_run",
                    detail="would reconcile completed in_flight detached job",
                ))
                return
            try:
                doc = json.loads(res_file.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                record_failure(
                    ev, key, seat,
                    DeliveryResult(
                        seat=seat, event_key=key, adapter=adapter, status="error",
                        detail=f"invalid detached result file: {exc}", uncertain=True,
                        adapter_trace=list(entry.get("adapter_trace") or []),
                    ),
                )
                return
            rc = int(doc.get("rc", 1))
            out = str(doc.get("out") or "")
            if rc == 0:
                nonlocal delivered_dirty
                delivered_keys[fid] = _iso(now)
                delivered_dirty = True
                entry["attempts"] = int(entry.get("attempts") or 0) + 1
                _resolve_entry(entry, "delivered")
                save_failed(export_delivered=True)
            else:
                record_failure(
                    ev, key, seat,
                    DeliveryResult(
                        seat=seat, event_key=key, adapter=adapter, status="error",
                        detail=f"exit {rc}: {out}", uncertain=bool(doc.get("uncertain")),
                        adapter_trace=list(entry.get("adapter_trace") or []),
                    ),
                )

        attempted: set[str] = set()
        for fid, entry in list(entries.items()):
            seat = entry["seat"]
            key = entry["event_key"]
            ev = dict(entry.get("delivery_event") or entry.get("event") or {})
            seat_cfg = seats_cfg.get(seat)
            adapter = adapter_chain(seat_cfg)[0][0] if seat_cfg else ""
            if entry.get("status") == "in_flight":
                det = entry.get("detached") if isinstance(entry.get("detached"), dict) else {}
                res_file = Path(str(det["result_path"])) if det.get("result_path") else None
                if res_file is not None and res_file.is_file():
                    _reconcile_detached_result(fid, entry, ev, key, seat, adapter, res_file)
                    continue
                ev_handler = router_handlers.handler_for_topic(str(ev.get("topic") or ""))
                resolution = ev_handler.reconcile_in_flight(root, ev, key) if ev_handler is not None else None
                if resolution:
                    if dry_run:
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter=adapter, status="dry_run",
                            detail=f"would reconcile in_flight ({resolution})",
                        ))
                    else:
                        _resolve_entry(entry, resolution)
                        save_failed()
                    continue
                deadline_ts = _epoch(entry.get("deadline_at"))
                if now > deadline_ts:
                    alive = _detached_worker_alive(det)
                    # Re-check result file after alive check to eliminate the exit race.
                    if not alive and res_file is not None and res_file.is_file():
                        _reconcile_detached_result(fid, entry, ev, key, seat, adapter, res_file)
                        continue
                    if not alive:
                        if dry_run:
                            results.append(DeliveryResult(
                                seat=seat, event_key=key, adapter=adapter, status="dry_run",
                                detail="would dead_letter vanished in_flight detached job",
                            ))
                        else:
                            record_failure(
                                ev, key, seat,
                                DeliveryResult(
                                    seat=seat, event_key=key, adapter=adapter, status="error",
                                    detail="detached worker exited without writing result before deadline",
                                    uncertain=True,
                                    adapter_trace=list(entry.get("adapter_trace") or []),
                                ),
                            )
                        continue
                    if now > deadline_ts + 60:
                        if dry_run:
                            results.append(DeliveryResult(
                                seat=seat, event_key=key, adapter=adapter, status="dry_run",
                                detail="would stop and dead_letter stuck in_flight detached job",
                            ))
                        else:
                            _stop_detached_worker(det)
                            if res_file is not None and res_file.is_file():
                                _reconcile_detached_result(fid, entry, ev, key, seat, adapter, res_file)
                            else:
                                record_failure(
                                    ev, key, seat,
                                    DeliveryResult(
                                        seat=seat, event_key=key, adapter=adapter, status="error",
                                        detail="detached worker exceeded hard deadline and was stopped",
                                        uncertain=True,
                                        adapter_trace=list(entry.get("adapter_trace") or []),
                                    ),
                                )
                        continue
                if dry_run:
                    results.append(DeliveryResult(
                        seat=seat, event_key=key, adapter=adapter, status="dry_run",
                        detail="in_flight detached job still running",
                    ))
                continue
            if entry.get("status") == "dead_letter":
                ev_handler = router_handlers.handler_for_topic(str(ev.get("topic") or ""))
                resolution = ev_handler.reconcile_dead_letter(root, ev, key) if ev_handler is not None else None
                if resolution:
                    if dry_run:
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter=adapter, status="dry_run",
                            detail=f"would reconcile dead_letter ({resolution})",
                        ))
                    else:
                        _resolve_entry(entry, resolution)
                        save_failed()
                continue
            if entry.get("status") != "retrying":
                continue
            ev = dict(entry.get("delivery_event") or {})
            if entry.get("source_file") and not ev.get("_source_file"):
                ev["_source_file"] = entry["source_file"]
            if isinstance(entry.get("source_line"), int) and not isinstance(ev.get("_source_line"), int):
                ev["_source_line"] = entry["source_line"]
            wid = (ev.get("refs") or {}).get("work_id")
            done = ev.get("topic") == "work.owed" and wid and str(wid) in completed
            if fid in delivered_keys or done:
                if not dry_run:
                    _resolve_entry(entry, "already delivered" if fid in delivered_keys else "work.done")
                    save_failed()
                continue
            is_mif_deferred = (
                entry.get("alert_status") == "rate_deferred"
                and "deferred by max_in_flight" in str(entry.get("last_error") or "")
            )
            is_waiter_deferred = entry.get("alert_status") == "waiter_deferred"
            mif_slot_open = bool(is_mif_deferred and seat_cfg and _in_flight_count(seat) < _seat_max_in_flight(seat_cfg))
            waiter_now = store.find_matching_waiter(seat, ev, now_ts=now, read_only=dry_run) if is_waiter_deferred else None
            waiter_ready = bool(
                is_waiter_deferred and (waiter_now is None or bool(waiter_now.get("claimed_event_key")))
            )
            if _epoch(entry.get("next_retry_at")) > now and not mif_slot_open and not waiter_ready:
                continue
            if not seat_cfg or seat not in resolve_targets(ev, config, catalog=catalog, routing_doc=routing_doc):
                if not dry_run:
                    if entry.get("alert_status") in (None, "rate_deferred", "waiter_deferred"):
                        entry["alert_status"] = "suppressed" if _is_alert_suppressed(seat, seat_cfg, ev) else "pending"
                    entry.update(status="dead_letter", next_retry_at=None, updated_at=_iso(now),
                                 last_error="seat or route no longer eligible in router config")
                    save_failed()
                    emit_alert(fid)
                continue
            ev_handler = router_handlers.handler_for_topic(str(ev.get("topic") or ""))
            guard_action, guard_detail = (
                ev_handler.pre_dispatch_guard(root, ev, key, int(entry.get("attempts") or 0))
                if ev_handler is not None
                else (None, "")
            )
            if guard_action == "resolve":
                if dry_run:
                    results.append(DeliveryResult(
                        seat=seat, event_key=key, adapter=adapter, status="dry_run",
                        detail=f"would resolve retry ({guard_detail})",
                    ))
                else:
                    _resolve_entry(entry, guard_detail)
                    save_failed()
                continue
            if guard_action == "dead_letter_stranded":
                if dry_run:
                    results.append(DeliveryResult(
                        seat=seat, event_key=key, adapter=adapter, status="dry_run",
                        detail=f"would dead_letter stranded in_progress {guard_detail}",
                    ))
                else:
                    stranded = ev_handler.build_stranded_details(root, ev, key, seat, guard_detail)
                    entry.update(
                        status="dead_letter",
                        next_retry_at=None,
                        updated_at=_iso(now),
                        last_error=stranded["last_error"],
                        alert_key_suffix=stranded["alert_key_suffix"],
                        alert_note=_redact(stranded["alert_note"], config)[:400],
                        alert_status="suppressed" if _is_alert_suppressed(seat, seat_cfg, ev) else "pending",
                    )
                    save_failed()
                    emit_alert(fid)
                continue
            waiter = waiter_now if is_waiter_deferred else store.find_matching_waiter(seat, ev, now_ts=now, read_only=dry_run)
            if waiter is not None:
                w_id = str(waiter.get("waiter_id") or "")
                w_pid = waiter.get("pid")
                is_claimed = bool(waiter.get("claimed_event_key"))
                if is_claimed:
                    if dry_run:
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter="waiter", status="dry_run",
                            detail=f"would resolve retry via waiter {w_id}",
                        ))
                    else:
                        delivered_keys[fid] = _iso(now)
                        delivered_dirty = True
                        _resolve_entry(entry, f"handled_by_waiter:{w_id}")
                        save_failed(export_delivered=True)
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter="waiter", status="handled_by_waiter",
                            detail=f"waiter {w_id} pid={w_pid}",
                        ))
                    continue
            wakes = [t for t in recent_wakes.get(seat, []) if now - t < rate_window]
            cur_in_flight = _in_flight_count(seat)
            max_if = _seat_max_in_flight(seat_cfg)
            if cur_in_flight >= max_if and (_seat_detach_enabled(seat_cfg) or cur_in_flight > 0):
                results.append(DeliveryResult(
                    seat=seat, event_key=key, adapter=adapter, status="skipped_rate",
                    detail=f"retry deferred by max_in_flight ({cur_in_flight}/{max_if})",
                ))
                continue
            if len(wakes) >= max_wakes:
                results.append(DeliveryResult(seat=seat, event_key=key, adapter=adapter, status="skipped_rate",
                                              detail="retry deferred by rate limit"))
                continue
            if waiter is not None:
                w_id = str(waiter.get("waiter_id") or "")
                w_pid = waiter.get("pid")
                if dry_run:
                    results.append(DeliveryResult(
                        seat=seat, event_key=key, adapter="waiter", status="dry_run",
                        detail=f"would defer retry via waiter {w_id}",
                    ))
                else:
                    entry.update(
                        next_retry_at=_iso(now + 10),
                        updated_at=_iso(now),
                        last_error=f"deferred to live waiter {w_id} pid={w_pid}",
                        alert_status="waiter_deferred",
                    )
                    save_failed()
                    results.append(DeliveryResult(
                        seat=seat, event_key=key, adapter="waiter", status="waiter_deferred",
                        detail=f"waiter {w_id} pid={w_pid}",
                    ))
                continue
            attempted.add(fid)
            res = deliver_to_seat(ev, seat, seat_cfg, config=config, dry_run=dry_run,
                                  http_post=http_post, run_cmd=run_cmd, state_root=root)
            if now_epoch is None:
                now = time.time()
            results.append(res)
            if dry_run:
                continue
            if res.status == "delivered":
                mark_delivered(fid, seat, wakes)
                if entry.get("alert_status") in ("rate_deferred", "waiter_deferred"):
                    entry["alert_status"] = "suppressed"
                entry.update(attempts=int(entry["attempts"]) + 1, status="resolved", next_retry_at=None,
                             updated_at=_iso(now), adapter_trace=res.adapter_trace, resolution="delivered")
                entry.pop("delivery_event", None)
                save_failed()
            elif res.status == "in_flight":
                record_in_flight(ev, key, seat, seat_cfg, res, wakes)
            else:
                record_failure(ev, key, seat, res)

        if not dry_run:
            for fid, entry in list(entries.items()):
                if fid not in attempted and entry.get("alert_status") == "pending":
                    emit_alert(fid)

        for ev in ([] if retry_only else events):
            key = str(ev.get("idempotency_key") or f"{ev.get('_source_file')}:{ev.get('_source_line')}")
            refs = ev.get("refs") or {}
            try:
                hop = int(refs.get("hop", 0))
            except (TypeError, ValueError):
                hop = 0

            targets, diag_results = resolve_targets_detailed(ev, config, catalog=catalog, routing_doc=routing_doc)
            results.extend(diag_results)
            for seat in targets:
                dedupe_id = f"{key}::{seat}"
                first_adapter = adapter_chain(seats_cfg[seat])[0][0]
                if dedupe_id in delivered_keys or dedupe_id in entries:
                    results.append(DeliveryResult(seat=seat, event_key=key, adapter=first_adapter, status="skipped_dupe"))
                    continue
                if hop >= max_hops:
                    results.append(DeliveryResult(seat=seat, event_key=key, adapter=first_adapter, status="skipped_hop", detail=f"hop={hop} >= {max_hops}"))
                    continue
                ev_handler = router_handlers.handler_for_topic(str(ev.get("topic") or ""))
                guard_action, guard_detail = (
                    ev_handler.pre_dispatch_guard(root, ev, key, 0)
                    if ev_handler is not None
                    else (None, "")
                )
                if guard_action == "resolve":
                    if dry_run:
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter=first_adapter, status="dry_run",
                            detail=f"would skip new event ({guard_detail})",
                        ))
                    else:
                        delivered_keys[dedupe_id] = _iso(now)
                        delivered_dirty = True
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter=first_adapter, status="skipped_dupe",
                            detail=guard_detail,
                        ))
                    continue

                cur_in_flight = _in_flight_count(seat)
                max_if = _seat_max_in_flight(seats_cfg[seat])
                if cur_in_flight >= max_if and (_seat_detach_enabled(seats_cfg[seat]) or cur_in_flight > 0):
                    next_at = _iso(now + 60)
                    if not dry_run:
                        entries[dedupe_id] = _make_deferred_entry(
                            ev,
                            key,
                            seat,
                            next_retry_at=next_at,
                            last_error=f"deferred by max_in_flight ({cur_in_flight}/{max_if})",
                            alert_status="rate_deferred",
                        )
                        save_failed()
                    results.append(DeliveryResult(
                        seat=seat,
                        event_key=key,
                        adapter=first_adapter,
                        status="skipped_rate",
                        detail=f"deferred by max_in_flight ({cur_in_flight}/{max_if})",
                    ))
                    continue

                wakes = [t for t in recent_wakes.get(seat, []) if now - t < rate_window]
                if len(wakes) >= max_wakes:
                    next_at = _iso(min(wakes) + rate_window)
                    if not dry_run:
                        entries[dedupe_id] = _make_deferred_entry(
                            ev,
                            key,
                            seat,
                            next_retry_at=next_at,
                            last_error=f"rate limited ({len(wakes)}/{max_wakes} in {rate_window}s)",
                            alert_status="rate_deferred",
                        )
                        save_failed()
                    results.append(DeliveryResult(
                        seat=seat,
                        event_key=key,
                        adapter=first_adapter,
                        status="skipped_rate",
                        detail=f"{len(wakes)}/{max_wakes} in {rate_window}s (queued for {next_at})",
                    ))
                    continue

                waiter = store.find_matching_waiter(seat, ev, now_ts=now, read_only=dry_run)
                if waiter is not None:
                    w_id = str(waiter.get("waiter_id") or "")
                    w_pid = waiter.get("pid")
                    is_claimed = bool(waiter.get("claimed_event_key"))
                    if dry_run:
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter="waiter", status="dry_run",
                            detail=f"would {'suppress' if is_claimed else 'defer'} via waiter {w_id}",
                        ))
                    elif is_claimed:
                        delivered_keys[dedupe_id] = _iso(now)
                        delivered_dirty = True
                        _persist_state(export_delivered=True)
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter="waiter", status="handled_by_waiter",
                            detail=f"waiter {w_id} pid={w_pid}",
                        ))
                    else:
                        entries[dedupe_id] = _make_deferred_entry(
                            ev,
                            key,
                            seat,
                            next_retry_at=_iso(now + 10),
                            last_error=f"deferred to live waiter {w_id} pid={w_pid}",
                            alert_status="waiter_deferred",
                        )
                        save_failed()
                        results.append(DeliveryResult(
                            seat=seat, event_key=key, adapter="waiter", status="waiter_deferred",
                            detail=f"waiter {w_id} pid={w_pid}",
                        ))
                    continue

                res = deliver_to_seat(ev, seat, seats_cfg[seat], config=config, dry_run=dry_run,
                                      http_post=http_post, run_cmd=run_cmd, state_root=root)
                if now_epoch is None:
                    now = time.time()
                results.append(res)
                if not dry_run and res.status == "delivered":
                    mark_delivered(dedupe_id, seat, wakes)
                elif not dry_run and res.status == "in_flight":
                    record_in_flight(ev, key, seat, seats_cfg[seat], res, wakes)
                elif not dry_run and res.status != "dry_run":
                    record_failure(ev, key, seat, res)

        if not dry_run:
            # Fast-path for unrouted telemetry (e.g. herdr.agent_status): advance cursor only.
            if not retry_only and not failed_changed and not delivered_dirty and not results:
                has_in_flight = any(
                    isinstance(e, dict) and e.get("status") == "in_flight"
                    for e in entries.values()
                )
                if not has_in_flight:
                    store.commit_cursor_only(next_cursor, write_snapshot=True)
                    return results
            _prune_old_runs(root, entries, now)
            # Trim old delivered keys if huge (keep last 2000)
            if len(delivered_keys) > 2000:
                delivered["keys"] = dict(list(delivered_keys.items())[-2000:])
                delivered_dirty = True
            if retry_only and not results and not failed_changed and not delivered_dirty:
                return results
            _persist_state(
                export_cursor=not retry_only,
                export_delivered=delivered_dirty,
                export_failed=failed_changed,
            )

    return results


KNOWN_ADAPTERS = {"webhook", "agy_http", "cli_oneshot", "command", "herdr_pane", "herdr"}


def _load_env_file(path: Path) -> dict[str, str]:
    loaded: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k:
            loaded[k] = v
    return loaded


def lint_config_detailed(
    config: dict[str, Any],
    environ: Mapping[str, str] | None = None,
) -> tuple[list[str], list[str]]:
    """Return (fatal_errors, warnings) for router.json seats."""
    env = os.environ if environ is None else environ
    errors: list[str] = []
    warnings: list[str] = []
    seats_cfg = config.get("seats") or {}
    for seat, raw_cfg in seats_cfg.items():
        if not isinstance(raw_cfg, dict):
            errors.append(f"seat {seat!r}: config is not a dict")
            continue
        eff = _effective_config(raw_cfg, config)
        chain = adapter_chain(eff)
        if not chain or all(not name for name, _ in chain):
            errors.append(f"seat {seat!r}: no adapters configured")
            continue
        for ad_name, ad_cfg in chain:
            if ad_name not in KNOWN_ADAPTERS:
                errors.append(f"seat {seat!r}: unknown or empty adapter {ad_name!r}")
                continue
            if ad_name == "webhook":
                if not str(ad_cfg.get("url", "")).strip():
                    url_env = str(ad_cfg.get("url_env", "")).strip()
                    if not url_env:
                        errors.append(f"seat {seat!r} (webhook): missing url/url_env")
                    elif not str(env.get(url_env, "")).strip():
                        warnings.append(f"seat {seat!r} (webhook): missing env var {url_env}")
                bearer_env = str(ad_cfg.get("bearer_env", "")).strip()
                sig_env = str(ad_cfg.get("signature_env", "")).strip()
                bearer_val = str(env.get(bearer_env, "")).strip() if bearer_env else ""
                sig_val = str(env.get(sig_env, "")).strip() if sig_env else ""
                if bearer_env and not bearer_val:
                    warnings.append(f"seat {seat!r} (webhook): missing env var {bearer_env}")
                if sig_env and not sig_val:
                    warnings.append(f"seat {seat!r} (webhook): missing env var {sig_env}")
                if bearer_env and sig_env and bearer_env == sig_env:
                    warnings.append(
                        f"seat {seat!r} (webhook): bearer_env and signature_env share {bearer_env}; use separate secrets"
                    )
                elif bearer_val and sig_val and bearer_val == sig_val:
                    warnings.append(
                        f"seat {seat!r} (webhook): {bearer_env} and {sig_env} hold the same secret value; use distinct secrets"
                    )
            elif ad_name == "agy_http":
                addr_env = str(ad_cfg.get("address_env", "ANTIGRAVITY_LS_ADDRESS")).strip()
                csrf_env = str(ad_cfg.get("csrf_env", "ANTIGRAVITY_CSRF_TOKEN")).strip()
                if not str(env.get(addr_env, "")).strip():
                    warnings.append(f"seat {seat!r} (agy_http): missing env var {addr_env}")
                if not str(env.get(csrf_env, "")).strip():
                    warnings.append(f"seat {seat!r} (agy_http): missing env var {csrf_env}")
            elif ad_name in ("cli_oneshot", "command"):
                if "uncertain_exit_codes" in ad_cfg:
                    uc = ad_cfg.get("uncertain_exit_codes")
                    if not isinstance(uc, list) or not all(isinstance(x, int) and not isinstance(x, bool) for x in uc):
                        errors.append(f"seat {seat!r} ({ad_name}): uncertain_exit_codes must be a list of ints")
                if "uncertain_markers" in ad_cfg:
                    um = ad_cfg.get("uncertain_markers")
                    if not isinstance(um, list) or not all(isinstance(x, str) and x.strip() for x in um):
                        errors.append(f"seat {seat!r} ({ad_name}): uncertain_markers must be a list of non-empty strings")
                if "detach" in ad_cfg and not isinstance(ad_cfg.get("detach"), bool):
                    errors.append(f"seat {seat!r} ({ad_name}): detach must be a bool")
                if "detach_mode" in ad_cfg and ad_cfg.get("detach_mode") not in ("auto", "systemd_run", "popen"):
                    errors.append(f"seat {seat!r} ({ad_name}): detach_mode must be auto, systemd_run, or popen")
                if "max_in_flight" in ad_cfg:
                    mif = ad_cfg.get("max_in_flight")
                    if not isinstance(mif, int) or isinstance(mif, bool) or mif < 1:
                        errors.append(f"seat {seat!r} ({ad_name}): max_in_flight must be an int >= 1")
                if ad_cfg.get("detach") and ad_cfg.get("detach_mode") == "popen" and env.get("INVOCATION_ID"):
                    warnings.append(
                        f"seat {seat!r} ({ad_name}): detach_mode='popen' under systemd oneshot will be killed on exit; use 'auto' or 'systemd_run'"
                    )
                cmd_list = ad_cfg.get("command")
                if (
                    isinstance(cmd_list, list)
                    and any("--print-timeout" in str(a) for a in cmd_list)
                    and "uncertain_exit_codes" not in ad_cfg
                    and "uncertain_markers" not in ad_cfg
                ):
                    warnings.append(
                        f"seat {seat!r} ({ad_name}): command uses --print-timeout without uncertain_exit_codes or uncertain_markers"
                    )
    return errors, warnings


def lint_config(config: dict[str, Any], environ: Mapping[str, str] | None = None) -> list[str]:
    """Validate router.json seats against required env vars, adapter names, and secret-hygiene rules."""
    errors, warnings = lint_config_detailed(config, environ=environ)
    return errors + warnings


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Event-driven push router for agent-bus.")
    ap.add_argument("--bus-root", help="Override AGENT_BUS_ROOT")
    ap.add_argument("--config", default=str(DEFAULT_CONFIG), help="Path to router.json config")
    ap.add_argument("--init", action="store_true", help="Initialize cursor to current EOF without dispatching old events")
    ap.add_argument("--go", action="store_true", help="Actually deliver events (default is dry-run)")
    ap.add_argument("--retry-failed", action="store_true", help="Only retry due failed deliveries (requires --go to deliver)")
    ap.add_argument("--check-config", action="store_true", help="Lint router.json structure (fatal) and env/hygiene (warnings), then exit")
    ap.add_argument("--strict-config", action="store_true", help="With --check-config, treat env/hygiene warnings as fatal")
    ap.add_argument("--env-file", help="Optional dotenv file to load before --check-config")
    ap.add_argument("--run-detached", action="store_true", help="Internal worker mode: run a single detached CLI job file")
    ap.add_argument("--job-file", help="Path to detached job JSON file (with --run-detached)")
    args = ap.parse_args(argv)

    if args.run_detached:
        if not args.job_file:
            print("bus_router: --run-detached requires --job-file", file=sys.stderr)
            return 2
        return run_detached_job(Path(args.job_file))

    root = bus_root(args.bus_root)
    if args.init:
        state_dir = root / "state" / "router"
        state_dir.mkdir(parents=True, exist_ok=True)
        lock_path = state_dir / "router.lock"
        with lock_path.open("w", encoding="utf-8") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            pos = latest_position(root / "events")
            router_store.RouterStore(state_dir).commit_cursor_only(pos, write_snapshot=True)
        print(f"router cursor initialized at {pos['file']}:{pos['line']}")
        return 0

    cfg_path = Path(args.config).expanduser()
    if not cfg_path.is_file():
        print(f"bus_router: config not found at {cfg_path} (see examples/router.example.json)", file=sys.stderr)
        return 2
    config = json.loads(cfg_path.read_text(encoding="utf-8"))
    config["_config_path"] = str(cfg_path.resolve())

    if args.check_config:
        check_env = dict(os.environ)
        if args.env_file:
            env_path = Path(args.env_file).expanduser()
            if not env_path.is_file():
                print(f"bus_router: env file not found at {env_path}", file=sys.stderr)
                return 2
            check_env.update(_load_env_file(env_path))
        errors, warnings = lint_config_detailed(config, environ=check_env)
        for err in errors:
            print(f"config error: {err}", file=sys.stderr)
        for warn in warnings:
            print(f"config warning: {warn}", file=sys.stderr)
        if not errors and not warnings:
            print("bus_router: config ok")
        if errors or (args.strict_config and warnings):
            return 1
        return 0

    results = route_pending(root, config, dry_run=not args.go, retry_only=args.retry_failed)
    for r in results:
        trace = ""
        if len(r.adapter_trace) > 1:
            trace = " trace=" + ",".join(f"{t['adapter']}:{t['status']}" for t in r.adapter_trace)
        print(_redact(f"{r.status:14s} seat={r.seat} adapter={r.adapter} key={r.event_key} {r.detail}{trace}".rstrip(), config))
    if not results and not args.retry_failed:
        print("bus_router: no new matching events")
    return 1 if any(r.status == "error" for r in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
