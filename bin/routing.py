#!/usr/bin/env python3
"""Self-describing routing directory for agent-bus (catalog/routing.json)."""
from __future__ import annotations

import json
import shlex
from pathlib import Path
from typing import Any

DEFAULT_TRIAGE_SEAT = "Grok Bot"
DEFAULT_ROUTER_CONFIG = Path.home() / ".config" / "agent-bus" / "router.json"


def load_routing(root: Path) -> dict[str, Any]:
    path = root / "catalog" / "routing.json"
    if not path.is_file():
        return {"version": 1, "triage_seat": DEFAULT_TRIAGE_SEAT, "seats": {}, "kind_routes": {}}
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"invalid routing catalog at {path}: expected JSON object")
    return data


def triage_seat(routing: dict[str, Any] | None = None) -> str:
    if isinstance(routing, dict):
        raw = str(routing.get("triage_seat") or "").strip()
        if raw:
            return raw
    return DEFAULT_TRIAGE_SEAT


def resolve_repo_owner(repo: str, routing: dict[str, Any]) -> tuple[str, str]:
    target = str(repo or "").strip().lower()
    if target:
        seats = routing.get("seats") or {}
        if isinstance(seats, dict):
            for seat_name, meta in seats.items():
                if not isinstance(meta, dict):
                    continue
                for r in meta.get("repos") or []:
                    if str(r).strip().lower() == target:
                        return str(seat_name), f"repo {repo!r} mapped in catalog/routing.json"
    fallback = triage_seat(routing)
    if target:
        return fallback, f"repo {repo!r} unmapped; fell back to triage seat {fallback!r}"
    return fallback, f"no repo provided; fell back to triage seat {fallback!r}"


def _read_push_seats(router_config_path: Path | None) -> set[str] | None:
    """Return configured push seat names, or None if router config is unavailable."""
    cfg_path = router_config_path if router_config_path is not None else DEFAULT_ROUTER_CONFIG
    if not cfg_path.is_file():
        return None
    try:
        data = json.loads(cfg_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    seats = data.get("seats") if isinstance(data, dict) else None
    if not isinstance(seats, dict):
        return None
    return {str(name) for name in seats}


def build_roster(
    root: Path,
    *,
    router_config_path: Path | None = None,
) -> list[dict[str, Any]]:
    routing = load_routing(root)
    push_seats = _read_push_seats(router_config_path)
    seats_doc = routing.get("seats") or {}
    rows: list[dict[str, Any]] = []
    if isinstance(seats_doc, dict):
        for seat_name, meta in seats_doc.items():
            if not isinstance(meta, dict):
                continue
            rows.append({
                "seat": str(seat_name),
                "owns": str(meta.get("owns") or ""),
                "repos": [str(r) for r in (meta.get("repos") or [])],
                "intake": str(meta.get("intake") or ""),
                "push_enabled": (str(seat_name) in push_seats) if push_seats is not None else None,
            })
    return rows


def render_roster_table(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return "No seats defined in catalog/routing.json."
    lines = ["SEAT                 PUSH  REPOS / INTAKE :: OWNS"]
    for row in rows:
        push = row.get("push_enabled")
        push_str = "yes" if push is True else ("no" if push is False else "?")
        repos = ", ".join(row.get("repos") or [])
        meta = f"repos=[{repos}]" if repos else str(row.get("intake") or "")
        lines.append(f"{row['seat']:<20} {push_str:<5} {meta} :: {row['owns']}")
    return "\n".join(lines)


def valid_kinds(routing: dict[str, Any]) -> list[str]:
    kinds = routing.get("kind_routes") or {}
    if not isinstance(kinds, dict):
        return []
    return sorted(str(k) for k in kinds)


def _scan_shell_tokens(cmd: str) -> list[tuple[str, int]]:
    """Return (unquoted_token, start_index) pairs using POSIX-like quote rules."""
    tokens: list[tuple[str, int]] = []
    n = len(cmd)
    i = 0
    while i < n:
        while i < n and cmd[i].isspace():
            i += 1
        if i >= n:
            break
        start = i
        chars: list[str] = []
        quote: str | None = None
        while i < n:
            ch = cmd[i]
            if quote is not None:
                if ch == quote:
                    quote = None
                elif quote == '"' and ch == "\\" and i + 1 < n:
                    i += 1
                    chars.append(cmd[i])
                else:
                    chars.append(ch)
                i += 1
            elif ch in ("'", '"'):
                quote = ch
                i += 1
            elif ch == "\\" and i + 1 < n:
                i += 1
                chars.append(cmd[i])
                i += 1
            elif ch.isspace():
                break
            else:
                chars.append(ch)
                i += 1
        tokens.append(("".join(chars), start))
    return tokens


def _inject_repo_ref(publish_template: str, repo_tok: str) -> str:
    """Insert --ref repo=<repo_tok> before the real --note/--note= flag unless repo= is already present."""
    tokens = _scan_shell_tokens(publish_template)
    i = 0
    note_pos: int | None = None
    while i < len(tokens):
        tok, start = tokens[i]
        if tok == "--ref" and i + 1 < len(tokens):
            if tokens[i + 1][0].startswith("repo="):
                return publish_template
            i += 2
            continue
        if tok.startswith("--ref=repo="):
            return publish_template
        if tok in ("--topic", "--actor", "--key", "--note") and i + 1 < len(tokens):
            if tok == "--note" and note_pos is None:
                note_pos = start
            i += 2
            continue
        if tok.startswith("--note=") and note_pos is None:
            note_pos = start
        i += 1

    repo_flag = f"--ref repo={repo_tok}"
    if note_pos is not None:
        return f"{publish_template[:note_pos]}{repo_flag} {publish_template[note_pos:]}"
    return f"{publish_template} {repo_flag}"


def resolve_route(
    root: Path,
    *,
    kind: str,
    repo: str = "",
    actor: str = "",
    router_config_path: Path | None = None,
) -> dict[str, Any]:
    routing = load_routing(root)
    kinds = routing.get("kind_routes") or {}
    key = str(kind or "").strip()
    if not isinstance(kinds, dict) or key not in kinds:
        allowed = ", ".join(valid_kinds(routing))
        raise ValueError(f"unknown route kind {key!r}; valid kinds: {allowed}")
    spec = kinds[key]
    if not isinstance(spec, dict):
        raise ValueError(f"invalid route spec for kind {key!r}")

    raw_owner = str(spec.get("owner") or "auto").strip()
    if raw_owner.lower() == "auto":
        owner, reason = resolve_repo_owner(repo, routing)
    elif raw_owner.lower() == "triage":
        owner = triage_seat(routing)
        reason = f"kind {key!r} routes to triage seat {owner!r}"
    else:
        owner = raw_owner
        reason = f"kind {key!r} routes to {owner!r} in catalog/routing.json"

    push_seats = _read_push_seats(router_config_path)
    push_enabled = (owner in push_seats) if push_seats is not None else None
    actor_raw = str(actor or "").strip()
    repo_raw = str(repo or "").strip()
    actor_tok = shlex.quote(actor_raw) if actor_raw else "<actor>"
    repo_tok = shlex.quote(repo_raw) if repo_raw else "<owner/name>"
    owner_tok = shlex.quote(owner)
    topic = str(spec.get("topic") or "work.owed")
    tmpl = str(spec.get("template") or "")
    if tmpl:
        publish_template = tmpl.format(actor=actor_tok, owner=owner_tok, repo=repo_tok)
        if "{repo}" not in tmpl and repo_raw:
            publish_template = _inject_repo_ref(publish_template, repo_tok)
    else:
        publish_template = ""

    wait_topic = str(spec.get("wait_topic") or "").strip()
    wait_refs = spec.get("wait_refs") or {}
    wait_template = ""
    if wait_topic:
        ref_parts = [f"--ref {rk}={rv}" for rk, rv in wait_refs.items()] if isinstance(wait_refs, dict) else []
        wait_template = " ".join(
            [
                "~/Projects/agent-bus/bin/busctl.py wait",
                f"--actor {actor_tok}",
                f"--topic {wait_topic}",
                *ref_parts,
                "--after-key <request-key>",
                "--timeout 900",
            ]
        )

    return {
        "kind": key,
        "topic": topic,
        "owner": owner,
        "repo": repo,
        "push_enabled": push_enabled,
        "reason": reason,
        "description": str(spec.get("description") or ""),
        "publish_template": publish_template,
        "wait_template": wait_template,
    }


def validate_routing(catalog: dict[str, Any], routing: dict[str, Any]) -> list[str]:
    out: list[str] = []
    if not isinstance(routing, dict):
        return ["routing.json must be a JSON object"]
    agents = catalog.get("agents") or {}
    if not isinstance(agents, dict):
        return ["catalog.agents must be a JSON object"]

    ts = routing.get("triage_seat")
    if not isinstance(ts, str) or not ts.strip():
        out.append("routing.triage_seat is required")
    elif ts not in agents:
        out.append(f"routing.triage_seat {ts!r} is missing from catalog.agents")

    seats = routing.get("seats")
    if not isinstance(seats, dict) or not seats:
        out.append("routing.seats must be a non-empty object")
    else:
        for seat_name, meta in seats.items():
            if seat_name not in agents:
                out.append(f"routing.seats[{seat_name!r}] is missing from catalog.agents")
            if not isinstance(meta, dict):
                out.append(f"routing.seats[{seat_name!r}] must be an object")

    kind_routes = routing.get("kind_routes")
    if not isinstance(kind_routes, dict) or not kind_routes:
        out.append("routing.kind_routes must be a non-empty object")
    else:
        for kind_name, spec in kind_routes.items():
            if not isinstance(spec, dict):
                out.append(f"routing.kind_routes[{kind_name!r}] must be an object")
                continue
            owner = str(spec.get("owner") or "").strip()
            if not owner:
                out.append(f"routing.kind_routes[{kind_name!r}].owner is required")
            elif owner.lower() not in ("auto", "triage") and owner not in agents:
                out.append(f"routing.kind_routes[{kind_name!r}].owner {owner!r} is missing from catalog.agents")
    return out
