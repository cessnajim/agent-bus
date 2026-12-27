#!/usr/bin/env python3
"""Bus liveness / coverage logic (2026-10-23). Shared by busctl.py and bus_watchdog.py.

Answers two questions from the event log alone:
  1. Which catalog publisher has gone silent longer than its threshold?
  2. Which Writing Critic PASS (outbound lane) has no downstream publish/send
     event after it, past its SLA? (a side effect that probably happened but
     was never put on the bus)

Thresholds live in catalog/topics.json -> "coverage". Actor spellings are
normalized (fte-apply == FTE Apply, investment == Investment).
bus.test events and refs.test=true are ignored.
"""
from __future__ import annotations

import json
import re
from datetime import date, datetime, timedelta
from pathlib import Path

import chase

DEFAULT_SILENT_DAYS = 3


def _key(name) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(name).casefold())


def actor_index(catalog: dict) -> dict:
    """normalized-key -> canonical actor name."""
    cov = catalog.get("coverage", {})
    idx: dict[str, str] = {}
    names = set(cov.get("agents", {})) | set(cov.get("system_actors", [])) | set(catalog.get("agents", {}))
    for meta in catalog.get("topics", {}).values():
        names.update(meta.get("publishers", []))
    for n in names:
        idx[_key(n)] = n
    for alias, canon in cov.get("actor_aliases", {}).items():
        idx[_key(alias)] = canon
    for slug, meta in ((catalog.get("external_actors") or {}).get("actors") or {}).items():
        if not isinstance(meta, dict):
            continue
        seat = meta.get("seat") or slug
        idx[_key(slug)] = seat
        idx[_key(seat)] = seat
        for alias in meta.get("aliases") or []:
            idx[_key(alias)] = seat
    return idx


def canonical_actor(name, catalog: dict) -> str:
    if name is None:
        return ""
    s = str(name).strip()
    return actor_index(catalog).get(_key(s), s)


def load_all_events(events_dir: Path) -> list[dict]:
    rows: list[dict] = []
    for f in sorted(events_dir.glob("*.jsonl")):
        rows.extend(chase.read_jsonl(f))
    rows = [e for e in rows if chase.parse_ts(e.get("ts"))]
    rows.sort(key=lambda e: chase.ts_sort_key(e.get("ts")))
    return rows


def real_events(events: list[dict]) -> list[dict]:
    out = []
    for e in events:
        if e.get("topic") == "bus.test":
            continue
        if isinstance(e.get("refs"), dict) and e["refs"].get("test") is True:
            continue
        out.append(e)
    return out


def _age_days(last: datetime, now: datetime, weekdays_only: bool) -> int:
    d0, d1 = last.date(), now.date()
    if d1 <= d0:
        return 0
    if not weekdays_only:
        return (d1 - d0).days
    n, d = 0, d0
    while d < d1:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n += 1
    return n


LIVENESS_LINE = re.compile(r"^-\s*(?:[^,]*,\s*)?([A-Za-z][A-Za-z &]*?)\s*(?:\([^)]*\))?\s*:")


def _log_day(path: Path):
    m = re.fullmatch(r"(\d{4}-\d{2}-\d{2})\.md", path.name)
    return date.fromisoformat(m.group(1)) if m else None


def _extract_heartbeat_date(data: dict, today: date) -> str | None:
    for key in ("last_run", "ts", "updated_at", "date", "last_hit"):
        val = data.get(key)
        if not isinstance(val, str):
            continue
        s = val.strip()
        if not s:
            continue
        parsed_day: date | None = None
        if len(s) == 10 and re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
            try:
                parsed_day = date.fromisoformat(s)
            except ValueError:
                parsed_day = None
        else:
            dt = chase.parse_ts(s)
            if dt is not None:
                parsed_day = dt.astimezone(chase.BUS_TZ).date()
        if parsed_day is not None:
            if parsed_day > today + timedelta(days=1):
                return None
            if parsed_day > today:
                parsed_day = today
            return parsed_day.isoformat()
    return None


def _heartbeat_dirs(catalog: dict, log_dirs: list[Path], explicit_dirs: list[Path] | None = None) -> list[Path]:
    cov = catalog.get("coverage", {})
    dirs: list[Path] = []
    if explicit_dirs:
        dirs.extend(Path(d).expanduser() for d in explicit_dirs)
    env_hb = __import__("os").environ.get("AGENT_BUS_HEARTBEAT_DIR", "").strip()
    if env_hb:
        dirs.extend(Path(d).expanduser() for d in env_hb.split(":") if d.strip())
    for d in cov.get("heartbeat_dirs") or []:
        dirs.append(Path(d).expanduser())
    for ld in log_dirs:
        dirs.append(ld / "heartbeats")
    seen: set[str] = set()
    uniq: list[Path] = []
    for d in dirs:
        s = str(d)
        if s not in seen:
            seen.add(s)
            uniq.append(d)
    return uniq


def context_log_liveness(
    catalog: dict,
    root: Path,
    heartbeat_dirs: list[Path] | None = None,
    now: datetime | None = None,
) -> dict:
    """agent -> {'date': 'YYYY-MM-DD', 'source': ...} from context-log lines,
    overwritten watch heartbeat files (heartbeats/*.json), and liveness snapshot.

    Reads daily logs from coverage.liveness_log_dirs (env AGENT_BUS_LIVENESS_DIR
    overrides), overwritten per-watch heartbeat JSONs from coverage.heartbeat_dirs
    (env AGENT_BUS_HEARTBEAT_DIR overrides, plus <liveness_dir>/heartbeats), and
    merges coverage.liveness_snapshot when no daily log dir is readable.
    """
    cov = catalog.get("coverage", {})
    agents_cfg = cov.get("agents", {})
    today = (now or chase.bus_now()).astimezone(chase.BUS_TZ).date()
    name_to_agent: dict[str, str] = {}
    for agent, cfg in agents_cfg.items():
        for n in [agent] + list(cfg.get("context_log_names") or []):
            name_to_agent[_key(n)] = agent
    for alias, canon in (cov.get("actor_aliases") or {}).items():
        name_to_agent.setdefault(_key(alias), canon)
    env = __import__("os").environ.get("AGENT_BUS_LIVENESS_DIR", "").strip()
    dirs = [Path(d).expanduser() for d in (env.split(":") if env else cov.get("liveness_log_dirs") or [])]
    out: dict[str, dict] = {}
    logs_readable = False
    for d in dirs:
        if not d.is_dir():
            continue
        logs_readable = True
        for f in sorted(d.glob("*.md")):
            day = _log_day(f)
            if not day:
                continue
            try:
                lines = f.read_text(errors="replace").splitlines()
            except OSError:
                continue
            for line in lines:
                m = LIVENESS_LINE.match(line.strip())
                if not m:
                    continue
                agent = name_to_agent.get(_key(m.group(1)))
                if not agent:
                    continue
                prev = out.get(agent)
                if prev is None or day.isoformat() > prev["date"]:
                    out[agent] = {"date": day.isoformat(), "source": f"context-log {f.name}"}
    if not logs_readable:
        snap = cov.get("liveness_snapshot")
        sp = (root / snap) if snap else None
        if sp and sp.exists():
            try:
                data = json.loads(sp.read_text())
            except (OSError, json.JSONDecodeError):
                data = {}
            for agent, val in (data.get("agents") or data).items() if isinstance(data, dict) else []:
                if isinstance(val, dict):
                    val = val.get("date")
                if isinstance(val, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", val[:10]):
                    try:
                        d_snap = date.fromisoformat(val[:10])
                    except ValueError:
                        continue
                    if d_snap > today:
                        d_snap = today
                    canon = canonical_actor(agent, catalog)
                    prev = out.get(canon)
                    if prev is None or d_snap.isoformat() > prev["date"]:
                        out[canon] = {"date": d_snap.isoformat(), "source": f"liveness snapshot {snap}"}
    for hd in _heartbeat_dirs(catalog, dirs, heartbeat_dirs):
        if not hd.is_dir():
            continue
        for f in sorted(hd.glob("*.json")):
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(data, dict):
                continue
            day_str = _extract_heartbeat_date(data, today)
            if not day_str:
                continue
            raw_agent = data.get("agent") or data.get("owner") or f.stem
            agent = name_to_agent.get(_key(raw_agent))
            if not agent:
                continue
            prev = out.get(agent)
            if prev is None or day_str > prev["date"]:
                out[agent] = {"date": day_str, "source": f"heartbeat {f.name}"}
    return out


def agent_rows(catalog: dict, events: list[dict], now: datetime, days: int, liveness: dict | None = None) -> list[dict]:
    cov = catalog.get("coverage", {})
    agents_cfg = cov.get("agents", {})
    system = set(cov.get("system_actors", []))
    evs = real_events(events)
    by_actor: dict[str, list[dict]] = {}
    for e in evs:
        by_actor.setdefault(canonical_actor(e.get("actor"), catalog), []).append(e)
    liveness = liveness or {}
    published_topics: dict[str, set] = {}
    for topic, meta in catalog.get("topics", {}).items():
        if topic == "bus.test":
            continue
        for p in meta.get("publishers", []):
            published_topics.setdefault(p, set()).add(topic)
    names = list(agents_cfg)
    for a in by_actor:
        if a not in names and a not in system:
            names.append(a)
    since = now - timedelta(days=days)
    today = now.date().isoformat()
    rows = []
    for name in names:
        cfg = agents_cfg.get(name, {})
        mine = by_actor.get(name, [])
        last = chase.parse_ts(mine[-1]["ts"]) if mine else None
        in_window = [e for e in mine if chase.ts_sort_key(e["ts"]) >= since.timestamp()]
        thr = cfg.get("silent_days", DEFAULT_SILENT_DAYS)
        wd = bool(cfg.get("weekdays_only"))
        if last is not None:
            age = _age_days(last, now, wd)
        elif cfg.get("since"):
            age = _age_days(datetime.fromisoformat(cfg["since"]).replace(tzinfo=chase.BUS_TZ), now, wd)
        else:
            age = None
        snooze = cfg.get("snooze_until")
        live = liveness.get(name) if cfg.get("opportunity_driven") else None
        live_age = None
        if live:
            live_age = _age_days(datetime.fromisoformat(live["date"]).replace(tzinfo=chase.BUS_TZ), now, wd)
        if cfg.get("exempt"):
            status = "EXEMPT"
        elif cfg.get("on_request"):
            status = "ON_REQUEST"  # v8: works only when asked; never flagged silent
        elif snooze and today <= snooze:
            status = "SNOOZED"
        elif age is None:
            status = "NEVER"
        elif age > thr:
            status = "SILENT"
        else:
            status = "OK"
        # Opportunity-driven lanes (Jim 2026-12-17): deal events are not liveness.
        if cfg.get("opportunity_driven") and status in ("SILENT", "NEVER"):
            if live_age is not None and live_age <= thr:
                status = "LIVE_NO_DEALS"
            else:
                status = "OPPORTUNITY_QUIET"
        rows.append({
            "agent": name,
            "topics": sorted(published_topics.get(name, [])),
            "last_event": last.isoformat(timespec="seconds") if last else None,
            "last_topic": mine[-1].get("topic") if mine else None,
            "age_days": age,
            "threshold_days": thr,
            "weekdays_only": wd,
            "events_in_window": len(in_window),
            "events_total": len(mine),
            "status": status,
            "quiet_ok": cfg.get("quiet_ok"),
            **({"opportunity_driven": True, "liveness_date": live["date"] if live else None,
                "liveness_source": live["source"] if live else None, "liveness_age_days": live_age}
               if cfg.get("opportunity_driven") else {}),
        })
    return rows


def missing_downstream(catalog: dict, events: list[dict], now: datetime, days: int) -> list[dict]:
    """Critic PASSes with no later downstream event past SLA (version-collapsing:
    one downstream event satisfies every earlier PASS in that rule)."""
    out = []
    evs = real_events(events)
    since = now - timedelta(days=days)
    for rule in catalog.get("coverage", {}).get("expected_downstream", []):
        lanes = {_key(l) for l in rule.get("lanes", [])}
        to_topics = set(rule.get("to_topics", []))
        last_down = max((chase.ts_sort_key(e["ts"]) for e in evs if e.get("topic") in to_topics), default=float("-inf"))
        sla = timedelta(hours=rule.get("sla_hours", 72))
        pending = []
        for e in evs:
            if e.get("topic") != rule.get("from_topic", "critic.pass.outbound"):
                continue
            if _key((e.get("refs") or {}).get("lane", "")) not in lanes:
                continue
            ts = chase.parse_ts(e["ts"])
            k = chase.ts_sort_key(e["ts"])
            if ts < since or k <= last_down or now - ts <= sla:
                continue
            pending.append(e)
        if pending:
            first = pending[0]
            out.append({
                "rule": rule["name"],
                "owner": rule.get("owner"),
                "expected_topics": sorted(to_topics),
                "sla_hours": rule.get("sla_hours", 72),
                "pass_count": len(pending),
                "oldest_pass_ts": first["ts"],
                "oldest_pass_key": first.get("idempotency_key"),
                "latest_pass_key": pending[-1].get("idempotency_key"),
            })
    return out


def hygiene(catalog: dict, events: list[dict]) -> list[dict]:
    """Actor spellings that differ from the canonical name (publish.py now fixes new ones)."""
    seen: dict[str, int] = {}
    for e in real_events(events):
        raw = str(e.get("actor", "")).strip()
        if raw and canonical_actor(raw, catalog) != raw:
            seen[raw] = seen.get(raw, 0) + 1
    return [{"raw": r, "canonical": canonical_actor(r, catalog), "events": n} for r, n in sorted(seen.items())]


def build_report(root: Path | None = None, now: datetime | None = None, days: int = 3, lookback: int = 7, heartbeat_dirs: list[Path] | None = None) -> dict:
    root = root or chase.bus_root()
    now = now or chase.bus_now()
    catalog = json.loads((root / "catalog" / "topics.json").read_text())
    events = load_all_events(root / "events")
    liveness = context_log_liveness(catalog, root, heartbeat_dirs=heartbeat_dirs, now=now)
    rows = agent_rows(catalog, events, now, days, liveness)
    missing = missing_downstream(catalog, events, now, max(lookback, days))
    flags = [r for r in rows if r["status"] in ("SILENT", "NEVER")]
    return {
        "now": now.isoformat(timespec="seconds"),
        "days": days,
        "lookback_days": max(lookback, days),
        "catalog_version": catalog.get("version"),
        "agents": rows,
        "silent": flags,
        "missing_downstream": missing,
        "hygiene": hygiene(catalog, events),
    }


def _fmt_last(r):
    if not r["last_event"]:
        return "never"
    return chase.parse_ts(r["last_event"]).strftime("%a %m/%d %H:%M PT")


def render_table(rep: dict) -> str:
    lines = [f"agent-bus coverage @ {rep['now']} (catalog v{rep['catalog_version']}, window {rep['days']}d, PASS lookback {rep['lookback_days']}d)", ""]
    hdr = f"{'agent':<21} {'last real event':<19} {'age':>4} {'thr':>4} {'win':>4} {'all':>5}  status"
    lines += [hdr, "-" * len(hdr)]
    for r in rep["agents"]:
        age = "-" if r["age_days"] is None else str(r["age_days"])
        flag = {"SILENT": f"SILENT {r['age_days']}d", "NEVER": "NEVER published"}.get(r["status"], r["status"])
        lines.append(f"{r['agent']:<21} {_fmt_last(r):<19} {age:>4} {r['threshold_days']:>4} {r['events_in_window']:>4} {r['events_total']:>5}  {flag}")
    lines += ["", "age = days since last real event (business days for Job Search); thr = silent_days; "
              "bus.test and test=true events are ignored."]
    if rep["missing_downstream"]:
        lines += ["", "Critic PASS with no downstream event past SLA:"]
        for m in rep["missing_downstream"]:
            lines.append(f"  - {m['rule']}: {m['pass_count']} PASS since last {'/'.join(m['expected_topics'])}; oldest {m['oldest_pass_key']} ({m['oldest_pass_ts']}); owner {m['owner']}")
    else:
        lines += ["", "Critic PASS -> downstream: none outstanding."]
    if rep["hygiene"]:
        lines += ["", "Actor spellings (normalized above):"]
        for h in rep["hygiene"]:
            lines.append(f"  - {h['raw']!r} -> {h['canonical']!r} ({h['events']} events)")
    return "\n".join(lines)
