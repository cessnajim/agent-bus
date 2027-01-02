#!/usr/bin/env python3
"""Query the agent graph by name, built on the fly in in-memory SQLite (stdlib only).

  graphq.py list                         # show every named query
  graphq.py stalls --param hours=24      # run one, override a default param
  graphq.py agents_silent --json         # machine-readable output
  graphq.py --sql 'SELECT count(*) AS jobs FROM subjects WHERE label="Job"'

Queries live in graph/queries.sql (resolved relative to this script). Read-only (PRAGMA query_only = ON).
Zero external dependencies, zero credentials, zero 15-minute staleness.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sqlite3
import sys
import time
from pathlib import Path

BIN_DIR = Path(__file__).resolve().parent
REPO_ROOT = BIN_DIR.parent
for p in (str(BIN_DIR), str(REPO_ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)

import buscov  # noqa: E402
import chase  # noqa: E402
from graph import load_bus  # noqa: E402

ROOT = Path(os.environ.get("AGENT_BUS_ROOT", REPO_ROOT))
QFILE = REPO_ROOT / "graph" / "queries.sql"

class UnknownQueryError(Exception):
    pass


BOOL_COLS = {"in_catalog", "flagged", "opportunity_driven", "urgent"}
JSON_LIST_COLS = {"publishers", "never_published"}


def conv(v):
    if re.fullmatch(r"-?\d+", v):
        return int(v)
    if re.fullmatch(r"-?\d+\.\d*", v):
        return float(v)
    return v


def parse_queries(qfile: Path | None = None) -> dict[str, dict]:
    path = qfile or QFILE
    qs: dict[str, dict] = {}
    cur = None
    for line in path.read_text().splitlines():
        stripped = line.strip()
        m = re.match(r"(?:--|//)\s*(name|desc|params|engine):\s*(.*)$", stripped)
        if m:
            k, v = m.groups()
            if k == "name":
                cur = {"name": v.strip(), "desc": "", "params": {}, "engine": "sql", "body": []}
                qs[cur["name"]] = cur
            elif cur is not None and k == "desc":
                cur["desc"] = v.strip()
            elif cur is not None and k == "engine":
                cur["engine"] = v.strip()
            elif cur is not None and k == "params":
                for kv in v.split(","):
                    if "=" in kv:
                        a, b = kv.split("=", 1)
                        cur["params"][a.strip()] = conv(b.strip())
            continue
        if cur is not None and not stripped.startswith("--") and not stripped.startswith("//"):
            cur["body"].append(line)
    for q in qs.values():
        q["sql"] = "\n".join(q["body"]).strip().rstrip(";")
    return qs


def _raw_events_from_rows(rows: list[dict]) -> list[dict]:
    """Reconstruct raw-shaped bus event dicts from load_bus rows for chase/buscov helpers."""
    out = []
    for r in rows:
        out.append({
            "topic": r["topic"],
            "ts": r["ts"],
            "idempotency_key": r["key"],
            "actor": r["raw_actor"] or r["actor"],
            "refs": r["refs"],
            "note": r["note"],
            "day": r["day"],
        })
    return out


def _run_agents_silent(
    params: dict,
    root: Path,
    catalog: dict,
    event_rows: list[dict],
    now_epoch: float,
) -> list[dict]:
    """Deduplicated with bin/buscov.py: single canonical liveness policy."""
    days_override = int(params.get("days", 0) or 0)
    now_dt = dt.datetime.fromtimestamp(now_epoch, tz=chase.BUS_TZ)
    raw_events = _raw_events_from_rows(event_rows)
    liveness = buscov.context_log_liveness(catalog, root)
    cov_rows = buscov.agent_rows(catalog, raw_events, now_dt, days=3, liveness=liveness)
    cov_agents = (catalog.get("coverage") or {}).get("agents", {})

    out = []
    for row in cov_rows:
        name = row["agent"]
        cfg = cov_agents.get(name, {})
        last_iso = row["last_event"]
        last_dt = chase.parse_ts(last_iso) if last_iso else None
        days_silent = round((now_epoch - last_dt.timestamp()) / 86400.0, 1) if last_dt else None
        allowed = days_override if days_override > 0 else row["threshold_days"]
        status = row["status"]
        if days_override > 0:
            non_flag = status in ("EXEMPT", "ON_REQUEST", "SNOOZED", "OPPORTUNITY_QUIET", "LIVE_NO_DEALS") or bool(row.get("opportunity_driven"))
            flagged = (not non_flag) and (row["age_days"] is None or row["age_days"] > allowed)
        else:
            flagged = status in ("SILENT", "NEVER")
        quiet_ok = (row.get("quiet_ok") or "")[:50]
        out.append({
            "agent": name,
            "events": row["events_total"],
            "days_silent": days_silent,
            "allowed_days": allowed,
            "flagged": bool(flagged),
            "opportunity_driven": bool(row.get("opportunity_driven", False)),
            "snoozed_until": cfg.get("snooze_until"),
            "quiet_ok": quiet_ok,
        })
    out.sort(key=lambda r: (
        0 if r["flagged"] else 1,
        0 if r["days_silent"] is None else 1,
        -(r["days_silent"] if r["days_silent"] is not None else 0.0),
        r["agent"],
    ))
    return out


def _run_critic_pass_not_submitted(
    conn: sqlite3.Connection,
    event_rows: list[dict],
    now_epoch: float,
) -> list[dict]:
    """Deduplicated with bin/chase.py: excludes master CVs, Jim self-submits, interview folios,
    and non-FTE lanes using chase.is_submit_ready_pass + chase.non_agent_submit_pass_reason."""
    apps = conn.execute(
        """SELECT ap.uid, ap.status, j.company, j.role, j.source_id
           FROM applications ap
           JOIN subjects j ON j.label = 'Job' AND j.uid = ap.job_uid
           WHERE ap.status IN ('submitted', 'rejected', 'parked', 'not_submitted')"""
    ).fetchall()
    closed_uids = {a["uid"] for a in apps}
    closed_sids = {
        chase.canonical_source_id(a["source_id"])
        for a in apps
        if a["source_id"] and chase.canonical_source_id(a["source_id"])
    }
    closed_pairs = [(a["company"] or "", a["role"] or "") for a in apps]

    by_job: dict[str, dict] = {}
    for r in event_rows:
        if r["test"] or r["topic"] != "critic.pass":
            continue
        refs = r["refs"]
        if not chase.is_submit_ready_pass(refs):
            continue
        raw_ev = {
            "topic": r["topic"],
            "idempotency_key": r["key"],
            "refs": refs,
            "note": r["note"],
        }
        if chase.non_agent_submit_pass_reason(raw_ev):
            continue
        company = str(refs.get("company") or "").strip()
        if not company:
            continue
        role = str(refs.get("role") or "")
        sid = str(refs.get("source_id") or "")
        row_ev = conn.execute("SELECT subject_uid FROM events WHERE uid=?", (r["uid"],)).fetchone()
        job_uid = (row_ev["subject_uid"] if row_ev and row_ev["subject_uid"] else f"{load_bus.slug(company)}|{load_bus.norm_sid(sid) if sid else load_bus.slug(role)}")

        if job_uid in closed_uids:
            continue
        csid = chase.canonical_source_id(sid) if sid else ""
        if csid and csid in closed_sids:
            continue
        if any(
            chase.companies_compatible(company, ac) and chase.roles_compatible(role, ar)
            for ac, ar in closed_pairs
        ):
            continue

        ep = r["epoch"]
        if ep is None:
            continue
        prev = by_job.get(job_uid)
        if prev is None or ep > prev["last_pass"]:
            by_job[job_uid] = {"company": company, "role": role, "last_pass": ep}

    out = [
        {
            "company": v["company"],
            "role": v["role"][:60],
            "days_since_pass": int((now_epoch - v["last_pass"]) // 86400),
        }
        for v in by_job.values()
    ]
    out.sort(key=lambda r: (r["days_since_pass"], r["company"], r["role"]))
    return out


def _run_stalls(
    params: dict,
    catalog: dict,
    conn: sqlite3.Connection,
    event_rows: list[dict],
    now_epoch: float,
) -> list[dict]:
    """Deduplicated with bin/chase.py: uses catalog chase rules + chase clearing/exclusion predicates."""
    hours = int(params.get("hours", 48))
    limit = int(params.get("limit", 25))
    cutoff = now_epoch - hours * 3600

    real_raw = []
    for r in event_rows:
        if r["test"]:
            continue
        real_raw.append({
            "topic": r["topic"],
            "ts": r["ts"],
            "idempotency_key": r["key"],
            "actor": r["actor"],
            "refs": r["refs"],
            "note": r["note"],
            "day": r["day"],
            "_uid": r["uid"],
            "_epoch": r["epoch"],
        })

    ordered = chase.order_events(real_raw)
    topics_cfg = catalog.get("topics") or {}
    chase_topics: dict[str, dict] = {}
    for tname, tmeta in topics_cfg.items():
        ch = tmeta.get("chase") if isinstance(tmeta, dict) else None
        if isinstance(ch, dict) and ch.get("expect") and not ch.get("while"):
            chase_topics[tname] = ch

    stalled_rows: list[dict] = []
    seen_uids: set[str] = set()
    suppressions = chase.load_report_suppressions()

    for topic, ch in chase_topics.items():
        open_by_id = chase.open_expect_triggers(topic, ch, ordered)
        for ev in open_by_id.values():
            ep = ev.get("_epoch")
            if ep is None or ep >= cutoff:
                continue
            uid = ev["_uid"]
            if uid in seen_uids:
                continue
            seen_uids.add(uid)
            refs = ev.get("refs") or {}
            if chase.stall_suppressed(topic, ev.get("actor"), ev.get("idempotency_key"), ev.get("day"), suppressions):
                continue
            stalled_rows.append({
                "topic": topic,
                "actor": ev["actor"],
                "subject": str(refs.get("company") or refs.get("prospect") or refs.get("work_id") or ""),
                "role": str(refs.get("role") or refs.get("path") or "")[:50],
                "day": ev["day"],
                "hours_waiting": int((now_epoch - ep) // 3600),
            })

    legacy_topics = {"fte.park", "social.post", "shop.exclusive_draft_ready", "fte.hold_cleared"} - set(chase_topics)
    if legacy_topics:
        for r in conn.execute(
            """SELECT uid, topic, actor, key, ts, coalesce(company, '') AS subject,
                      substr(coalesce(role, ''), 1, 50) AS role, day, epoch, status
               FROM events
               WHERE test = 0 AND epoch < ? AND next_uid IS NULL""",
            (cutoff,),
        ):
            t = r["topic"]
            if t not in legacy_topics:
                continue
            if t == "fte.park" and r["status"] != "open":
                continue
            if t == "social.post" and not str(r["status"] or "").startswith("draft"):
                continue
            if r["uid"] in seen_uids:
                continue
            seen_uids.add(r["uid"])
            if chase.stall_suppressed(t, r["actor"], r["key"], r["day"] or str(r["ts"] or "")[:10], suppressions):
                continue
            stalled_rows.append({
                "topic": t,
                "actor": r["actor"],
                "subject": r["subject"],
                "role": r["role"],
                "day": r["day"],
                "hours_waiting": int((now_epoch - r["epoch"]) // 3600),
            })

    stalled_rows.sort(key=lambda r: (r["hours_waiting"], r["topic"], r["subject"]))
    return stalled_rows[:limit]


def _normalize_sql_row(row: sqlite3.Row) -> dict:
    out = {}
    for k in row.keys():
        v = row[k]
        if k in BOOL_COLS and v is not None:
            out[k] = bool(v)
        elif k in JSON_LIST_COLS and isinstance(v, str):
            try:
                parsed = json.loads(v)
                out[k] = [x for x in parsed if x is not None] if isinstance(parsed, list) else parsed
            except json.JSONDecodeError:
                out[k] = v
        else:
            out[k] = v
    return out


def execute_query(
    name: str | None = None,
    *,
    sql: str | None = None,
    params: dict | None = None,
    bus_root: Path | str | None = None,
    asks_path: Path | str | None = None,
    qfile: Path | None = None,
    now_epoch: float | None = None,
) -> list[dict]:
    root = Path(bus_root) if bus_root is not None else ROOT
    now_ep = time.time() if now_epoch is None else float(now_epoch)
    qs = parse_queries(qfile)

    if sql is not None:
        q = {"name": None, "engine": "sql", "sql": sql.strip().rstrip(";"), "params": {}}
    else:
        if name not in qs:
            raise UnknownQueryError(f"unknown query {name!r}; run 'graphq.py list'")
        q = qs[name]

    merged_params = dict(q["params"])
    if params:
        merged_params.update(params)

    conn, catalog, event_rows, _asks = load_bus.build_db(root=root, asks_path=asks_path, now_epoch=now_ep)
    try:
        conn.execute("PRAGMA query_only = ON")
        allowed_actions = {
            sqlite3.SQLITE_SELECT,
            sqlite3.SQLITE_READ,
            sqlite3.SQLITE_FUNCTION,
            getattr(sqlite3, "SQLITE_RECURSIVE", 33),
        }
        conn.set_authorizer(lambda action, *_a: sqlite3.SQLITE_OK if action in allowed_actions else sqlite3.SQLITE_DENY)
        if q["engine"] == "python":
            if q["name"] == "agents_silent":
                return _run_agents_silent(merged_params, root, catalog, event_rows, now_ep)
            if q["name"] == "critic_pass_not_submitted":
                return _run_critic_pass_not_submitted(conn, event_rows, now_ep)
            if q["name"] == "stalls":
                return _run_stalls(merged_params, catalog, conn, event_rows, now_ep)
            raise ValueError(f"no python handler for query {q['name']!r}")
        cur = conn.execute(q["sql"], merged_params)
        return [_normalize_sql_row(r) for r in cur.fetchall()]
    finally:
        conn.close()


def fmt(v):
    if isinstance(v, list):
        return ", ".join(str(x) for x in v)
    return "" if v is None else str(v)


def table(rows):
    if not rows:
        print("(no rows)")
        return
    cols = list(rows[0].keys())
    data = [[fmt(r.get(c)) for c in cols] for r in rows]
    w = [min(max(len(c), *(len(d[i]) for d in data)), 90) for i, c in enumerate(cols)]
    print("  ".join(c.ljust(w[i]) for i, c in enumerate(cols)))
    print("  ".join("-" * w[i] for i in range(len(cols))))
    for d in data:
        print("  ".join(d[i][:w[i]].ljust(w[i]) for i in range(len(cols))))


def main(argv=None):
    ap = argparse.ArgumentParser(description="Named read-only queries over the agent graph (in-memory SQLite)")
    ap.add_argument("name", nargs="?", default="list")
    ap.add_argument("--param", action="append", default=[], help="key=value (repeatable)")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--sql", help="ad hoc read-only SQLite SQL instead of a named query")
    ap.add_argument("--cypher", help=argparse.SUPPRESS)
    ap.add_argument("--bus-root", default=None, help="override AGENT_BUS_ROOT")
    ap.add_argument("--asks", default=None, help="override AGENT_GRAPH_ASKS")
    a = ap.parse_args(argv)

    if a.cypher is not None:
        sys.exit("Neo4j and --cypher were retired; use --sql for ad hoc read-only SQLite queries (see graph/SCHEMA.md)")

    qs = parse_queries()
    if not a.sql and a.name == "list":
        for q in qs.values():
            p = ", ".join(f"{k}={v}" for k, v in q["params"].items())
            print(f"{q['name']:<28} {q['desc']}" + (f"  [{p}]" if p else ""))
        return 0

    params = {}
    for kv in a.param:
        if "=" not in kv:
            sys.exit(f"invalid --param {kv!r}; expected key=value")
        k, v = kv.split("=", 1)
        params[k.strip()] = conv(v.strip())

    try:
        rows = execute_query(
            None if a.sql else a.name,
            sql=a.sql,
            params=params,
            bus_root=a.bus_root,
            asks_path=a.asks,
        )
    except (UnknownQueryError, sqlite3.Error) as exc:
        sys.exit(str(exc))

    if a.json:
        print(json.dumps(rows, indent=2, default=str))
    else:
        table(rows)
    return 0


if __name__ == "__main__":
    sys.exit(main())
