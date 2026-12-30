#!/usr/bin/env python3
"""Validate catalog/topics.json external_actors and related seat wiring.

No third-party jsonschema dependency: checks the fields this repo actually
uses. Exit 0 when the live catalog is consistent; exit 1 with findings.
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402

ROOT = chase.bus_root()
UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.I,
)
REQUIRED_SLUGS = ("claude-code", "antigravity", "grok-cli")


def _alias_key(name) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(name).casefold())


def findings(catalog: dict, routing_doc: dict | None = None) -> list[str]:
    out: list[str] = []
    ext = catalog.get("external_actors")
    if not isinstance(ext, dict):
        return ["catalog.external_actors is missing"]
    actors = ext.get("actors")
    if not isinstance(actors, dict) or not actors:
        return ["catalog.external_actors.actors is missing"]

    for slug in REQUIRED_SLUGS:
        if slug not in actors:
            out.append(f"external actor {slug!r} is missing")

    agents = catalog.get("agents") or {}
    cov_agents = (catalog.get("coverage") or {}).get("agents") or {}
    aliases = (catalog.get("coverage") or {}).get("actor_aliases") or {}
    topics = catalog.get("topics") or {}

    seats_seen: dict[str, str] = {}
    for slug, meta in actors.items():
        if not isinstance(meta, dict):
            out.append(f"{slug}: entry must be an object")
            continue
        seat = meta.get("seat")
        if not seat:
            out.append(f"{slug}: seat is required")
            continue
        if seat in seats_seen:
            out.append(f"{slug}: seat {seat!r} already used by {seats_seen[seat]}")
        seats_seen[seat] = slug
        if meta.get("kind") != "cli":
            out.append(f"{slug}: kind must be 'cli'")
        if meta.get("pull_only") is not True:
            out.append(f"{slug}: pull_only must be true")
        if meta.get("never_dm") is not True:
            out.append(f"{slug}: never_dm must be true")
        if meta.get("silent_exempt") is not True:
            out.append(f"{slug}: silent_exempt must be true")
        if meta.get("grok_bot_agent_id") is not None:
            out.append(f"{slug}: grok_bot_agent_id must be null")
        aliases_list = meta.get("aliases")
        if not isinstance(aliases_list, list) or not aliases_list:
            out.append(f"{slug}: aliases must be a non-empty list")
            aliases_list = []
        if slug not in aliases_list and slug != seat:
            # slug itself must resolve; either listed or equal to seat
            if chase.canonical_name(slug, catalog) != seat:
                out.append(f"{slug}: slug does not resolve to seat {seat!r}")

        if seat not in agents:
            out.append(f"{slug}: seat {seat!r} missing from catalog.agents")
        else:
            aid = agents.get(seat)
            if isinstance(aid, str) and UUID_RE.match(aid):
                out.append(f"{slug}: catalog.agents[{seat!r}] looks like a Grok Bot agent id")
        cfg = cov_agents.get(seat) or {}
        if not cfg:
            out.append(f"{slug}: seat {seat!r} missing from coverage.agents")
        elif not (cfg.get("on_request") or cfg.get("exempt")):
            out.append(f"{slug}: coverage must be on_request or exempt so silent flags skip it")

        for alias in list(aliases_list) + [slug, seat]:
            resolved = chase.canonical_name(alias, catalog)
            if resolved != seat:
                out.append(f"{slug}: alias {alias!r} resolves to {resolved!r}, not {seat!r}")
            # actor_aliases should carry non-seat spellings so publish.py stores one name
            if _alias_key(alias) != _alias_key(seat) and alias not in aliases and alias.casefold() not in {a.casefold() for a in aliases}:
                # canonical_name also indexes agent names; aliases still belong in actor_aliases
                if chase.canonical_name(alias, catalog) != seat:
                    out.append(f"{slug}: alias {alias!r} is not in coverage.actor_aliases")

        for topic, tmeta in topics.items():
            if not isinstance(tmeta, dict):
                continue
            if seat in (tmeta.get("must_act") or []):
                out.append(f"{slug}: seat {seat!r} is in {topic}.must_act")
            for rule in tmeta.get("must_act_rules") or []:
                if seat in (rule.get("must_act") or []):
                    out.append(f"{slug}: seat {seat!r} is in {topic}.must_act_rules")
                when = json.dumps(rule.get("when_refs") or {})
                if seat in when or slug in when:
                    if rule.get("must_act") != []:
                        out.append(f"{slug}: {topic} rule naming the seat must set must_act to []")

        # work.owed owner=<alias> must not DM the CLI seat
        owed = topics.get("work.owed") or {}
        if owed:
            for alias in [seat, slug] + list(aliases_list):
                told = chase.resolve_must_act(owed, {"owner": alias}, "Grok Bot", catalog)
                if seat in told or alias in told:
                    out.append(f"{slug}: work.owed owner={alias!r} still DMs {told}")

    deployed = topics.get("site.deployed") or {}
    if deployed and "ask_id" not in (deployed.get("optional_refs") or []):
        out.append("site.deployed: optional_refs must include ask_id")
    done = topics.get("work.done") or {}
    if done:
        if "ask_id" not in (done.get("optional_refs") or []):
            out.append("work.done: optional_refs must include ask_id")
        enums = (done.get("ref_enums") or {}).get("outcome") or []
        if list(enums) != ["done", "dropped"]:
            out.append("work.done: ref_enums.outcome must be ['done', 'dropped']")

    for tname, tmeta in topics.items():
        if isinstance(tmeta, dict) and "dormant" in tmeta and not isinstance(tmeta["dormant"], bool):
            out.append(f"{tname}: dormant must be a boolean")

    if routing_doc is not None:
        import routing
        out.extend(routing.validate_routing(catalog, routing_doc))

    return out


def check_root(root: Path) -> list[str]:
    catalog = json.loads((root / "catalog" / "topics.json").read_text(encoding="utf-8"))
    routing_doc: dict | None = None
    parse_errors: list[str] = []
    rpath = root / "catalog" / "routing.json"
    if rpath.is_file():
        try:
            loaded = json.loads(rpath.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                routing_doc = loaded
            else:
                parse_errors.append("catalog/routing.json: expected a JSON object")
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            parse_errors.append(f"catalog/routing.json: invalid JSON ({exc})")
    return parse_errors + findings(catalog, routing_doc=routing_doc)


def main(argv: list[str] | None = None) -> int:
    import argparse
    ap = argparse.ArgumentParser(description="Validate external-actor catalog wiring")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    found = check_root(ROOT)
    if args.json:
        print(json.dumps({"ok": not found, "findings": found}, indent=2))
    elif found:
        for line in found:
            print(line, file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
