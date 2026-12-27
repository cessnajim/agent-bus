#!/usr/bin/env python3
"""Build the agent graph in-memory in SQLite from the agent bus (stdlib only).

Reads (never writes) $AGENT_BUS_ROOT/events/*.jsonl and catalog/topics.json, plus an
optional Jim asks queue snapshot (jsonl). Zero external dependencies, zero credentials,
zero staleness. Event uid = sha1(topic|idempotency_key|ts).

Usage: load_bus.py [--bus-root PATH] [--asks PATH] [--quiet]
Env:   AGENT_BUS_ROOT,
       AGENT_GRAPH_ASKS (default ~/.local/share/agent-graph/inputs/jim-asks-queue.jsonl)
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import sys
import time
from pathlib import Path

ROOT = Path(os.environ.get("AGENT_BUS_ROOT", Path(__file__).resolve().parents[1]))
ASKS = Path(os.environ.get("AGENT_GRAPH_ASKS", "~/.local/share/agent-graph/inputs/jim-asks-queue.jsonl")).expanduser()

JOB_TOPICS = {"fte.submit", "fte.reject", "fte.park", "fte.hold_cleared"}
APP_STATUS = {
    "fte.submit": "submitted",
    "fte.reject": "rejected",
    "fte.park": "parked",
    "fte.hold_cleared": "hold_cleared",
}
ROSTER = [
    "Admin", "Job Search", "Writing Critic", "Unemployment", "Travel & Personal", "Books", "Consulting",
    "Social Media", "Content Studio", "OAWJ Shop", "Ops", "North Idaho Labs", "NatureNet", "Markets", "Jim",
    "Claude Code", "Antigravity", "Grok CLI",
]
KNOWN_IDS = {
    "Job Search": "a8926586-fbf3-4d6c-8f0a-790e65ead1bd",
    "Admin": "fa50d9b1-127a-404a-81d2-7bf61b49e1fe",
    "Writing Critic": "80f6148a-faf0-4d35-96b5-d9047389209a",
    "Unemployment": "b31aa760-294c-437c-82fe-9be43ebeff0c",
    "Consulting": "dd0ab463-c048-4751-87c7-68b6f041d6d9",
}


def _akey(n):
    return re.sub(r"[^a-z0-9]+", "", str(n).casefold())


def canon_actor(aliases, name, catalog=None):
    """v8 (2026-11-01): old agent names (FTE Apply, Investment, Sales...) resolve to the new roster,
    case/punctuation-insensitive like bin/buscov.py. External CLI slugs (claude-code, grok-cli) resolve
    to the canonical seat so owed work is not split."""
    if not name:
        return name
    k = _akey(name)
    for a, v in aliases.items():
        if _akey(a) == k:
            return v
    catalog = catalog or {}
    for slug_name, meta in ((catalog.get("external_actors") or {}).get("actors") or {}).items():
        if not isinstance(meta, dict):
            continue
        seat = meta.get("seat") or slug_name
        keys = {_akey(slug_name), _akey(seat), *(_akey(a) for a in (meta.get("aliases") or []))}
        if k in keys:
            return seat
    return name


def slug(s):
    return re.sub(r"[^a-z0-9]+", "-", str(s).lower()).strip("-")


def norm_sid(s):
    """Canonical posting id: a UUID if present, else the longest 4+ digit run, else a slug.
    Lets 'gh5465434008', 'li-5465434008' and 5465434008 land on the same Job."""
    s = str(s).strip().lower()
    m = re.search(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", s)
    if m:
        return m.group(0)
    runs = re.findall(r"\d{4,}", s)
    if runs:
        return max(runs, key=len)
    return slug(s)


def parse_ts(s):
    try:
        return dt.datetime.fromisoformat(str(s))
    except Exception:
        return None


def h(*parts):
    return hashlib.sha1("|".join(str(p) for p in parts).encode()).hexdigest()[:20]


def is_master(refs):
    c = str(refs.get("company", "")).lower()
    return c in ("master", "masters") or "master" in str(refs.get("source_id", "")).lower() or refs.get("lane") == "master"


def read_events(aliases, catalog=None, root=None):
    base = Path(root) if root is not None else ROOT
    rows = []
    events_dir = base / "events"
    if not events_dir.exists():
        return rows
    for f in sorted(events_dir.glob("*.jsonl")):
        for n, line in enumerate(f.read_text().splitlines(), 1):
            line = line.strip()
            if not line:
                continue
            try:
                e = json.loads(line)
            except Exception:
                print(f"skip bad json {f.name}:{n}", file=sys.stderr)
                continue
            refs = e.get("refs") or {}
            ts = parse_ts(e.get("ts"))
            actor = canon_actor(aliases, e.get("actor"), catalog=catalog) or "unknown"
            topic = e.get("topic") or "unknown"
            rows.append({
                "uid": h(topic, e.get("idempotency_key"), e.get("ts")),
                "topic": topic,
                "domain": topic.split(".")[0],
                "key": e.get("idempotency_key"),
                "ts": e.get("ts"),
                "epoch": ts.timestamp() if ts else None,
                "day": f.stem,
                "occurred_at": str(refs.get("occurred_at") or f.stem)[:10],
                "actor": actor,
                "raw_actor": e.get("actor"),
                "note": e.get("note"),
                "test": bool(refs.get("test")) or topic == "bus.test",
                "backfill": bool(refs.get("backfill")),
                "refs": refs,
                "refs_json": json.dumps(refs, sort_keys=True, default=str),
                "delta_json": json.dumps(e.get("state_delta") or {}, sort_keys=True, default=str),
                "file": f.name,
                "line": n,
            })
    rows.sort(key=lambda r: (r["epoch"] or 0, r["file"], r["line"]))
    return rows


ROLE_SID = {}  # (company_slug, role_slug) -> sid, learned from events that carry a source_id


def learn_role_sids(rows, role_sid=None):
    target = ROLE_SID if role_sid is None else role_sid
    for r in rows:
        refs = r["refs"]
        if refs.get("company") and refs.get("role") and refs.get("source_id") not in (None, ""):
            target.setdefault((slug(refs["company"]), slug(refs["role"])), norm_sid(refs["source_id"]))
    return target


def subject_for(r, role_sid=None):
    """(label, uid, props) of the main thing an event is about, or None."""
    t, refs = r["topic"], r["refs"]
    rsid = ROLE_SID if role_sid is None else role_sid
    if t in JOB_TOPICS or (t == "critic.pass" and refs.get("company") and not is_master(refs)):
        if refs.get("source_id") not in (None, ""):
            sid = norm_sid(refs["source_id"])
        else:
            sid = rsid.get((slug(refs.get("company", "")), slug(refs.get("role", ""))), slug(refs.get("role", "")))
        return ("Job", f"{slug(refs.get('company', ''))}|{sid}", {})
    if t == "critic.pass":
        return ("Asset", "cv|" + slug(refs.get("role", "master"))[:80], {"name": refs.get("role"), "kind": "cv_master"})
    if t == "critic.pass.outbound":
        return ("Asset", "out|" + slug(refs.get("asset", ""))[:80], {"name": str(refs.get("asset"))[:200], "kind": refs.get("lane")})
    if t == "social.post":
        k = refs.get("critic_key") or re.sub(r"-\d{4}-\d{2}-\d{2}$", "", r["key"] or "")
        return ("Post", "social|" + slug(k), {"channel": refs.get("channel"), "name": str(refs.get("asset"))[:200]})
    if t == "youtube.published":
        return ("Post", "yt|" + str(refs.get("video_id")), {"channel": refs.get("channel"), "name": refs.get("title"), "url": refs.get("url")})
    if t in ("assets.ready", "adobe.batch_submitted"):
        return ("AssetBatch", str(refs.get("batch_id")), {"theme": refs.get("theme"), "for": refs.get("for")})
    if t in ("shop.exclusive_sent", "shop.exclusive_draft_ready"):
        return ("Prospect", slug(refs.get("prospect", "")), {"name": refs.get("prospect")})
    if t in ("catalant.pitch_submitted", "marketplace.pitch_submitted"):
        net = refs.get("network") or "Catalant"
        return (
            "Opportunity",
            f"{slug(net)}|{refs.get('opportunity_id')}",
            {"network": net, "name": refs.get("title") or refs.get("role"), "rate": refs.get("rate"), "band": refs.get("band")},
        )
    if t == "expense.logged":
        return (
            "Expense",
            r["key"],
            {
                "amount": refs.get("amount"),
                "vendor": refs.get("vendor"),
                "entity": refs.get("entity"),
                "status": refs.get("status"),
                "occurred_at": refs.get("occurred_at"),
            },
        )
    if t == "ui.cert_filed":
        return ("CertWeek", str(refs.get("week")), {"claim": refs.get("claim")})
    if t == "seo.audit":
        return (
            "Finding",
            r["key"],
            {"site": refs.get("site"), "finding": str(refs.get("finding"))[:300], "status": refs.get("status"), "owner": refs.get("owner")},
        )
    if t.startswith("travel."):
        return ("Trip", slug(refs.get("trip", "")), {"name": refs.get("trip")})
    if t == "adobe.review_logged" or t == "adobe.reject_reasons_captured":
        return ("AdobeReview", str(refs.get("date")), {})
    return None


def clean_agents(names):
    """Catalog lists sometimes annotate names ('Admin (day-ledger)') or use rule refs ('refs.owner')."""
    out = []
    for n in names or []:
        if not isinstance(n, str) or n.startswith("refs."):
            continue
        out.append(re.sub(r"\s*\(.*\)$", "", n).strip())
    return out


SQLITE_SCHEMA = """
CREATE TABLE agents (
    name TEXT PRIMARY KEY,
    kind TEXT,
    agent_id TEXT,
    silent_days INTEGER,
    quiet_ok TEXT,
    weekdays_only INTEGER,
    snooze_until TEXT,
    exempt INTEGER DEFAULT 0,
    on_request INTEGER DEFAULT 0,
    opportunity_driven INTEGER DEFAULT 0,
    system INTEGER,
    external INTEGER DEFAULT 0,
    pull_only INTEGER DEFAULT 0,
    never_dm INTEGER DEFAULT 0
);
CREATE TABLE topics (
    name TEXT PRIMARY KEY,
    description TEXT,
    domain TEXT,
    state_file TEXT,
    in_catalog INTEGER DEFAULT 0
);
CREATE TABLE topic_publishers (
    agent TEXT NOT NULL,
    topic TEXT NOT NULL,
    PRIMARY KEY (agent, topic)
);
CREATE TABLE topic_subscribers (
    agent TEXT NOT NULL,
    topic TEXT NOT NULL,
    PRIMARY KEY (agent, topic)
);
CREATE TABLE topic_must_act (
    topic TEXT NOT NULL,
    agent TEXT NOT NULL,
    PRIMARY KEY (topic, agent)
);
CREATE TABLE days (
    date TEXT PRIMARY KEY
);
CREATE TABLE events (
    uid TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    domain TEXT,
    key TEXT,
    ts TEXT,
    epoch REAL,
    day TEXT,
    occurred_at TEXT,
    actor TEXT NOT NULL,
    raw_actor TEXT,
    note TEXT,
    test INTEGER DEFAULT 0,
    backfill INTEGER DEFAULT 0,
    refs_json TEXT,
    delta_json TEXT,
    file TEXT,
    line INTEGER,
    lane TEXT,
    company TEXT,
    role TEXT,
    status TEXT,
    subject_label TEXT,
    subject_uid TEXT,
    next_uid TEXT
);
CREATE INDEX idx_events_topic ON events(topic);
CREATE INDEX idx_events_epoch ON events(epoch);
CREATE INDEX idx_events_actor ON events(actor);
CREATE INDEX idx_events_next ON events(next_uid);

CREATE TABLE subjects (
    label TEXT NOT NULL,
    uid TEXT NOT NULL,
    name TEXT,
    role TEXT,
    source_id TEXT,
    ats TEXT,
    company TEXT,
    kind TEXT,
    channel TEXT,
    url TEXT,
    theme TEXT,
    for_target TEXT,
    network TEXT,
    rate TEXT,
    band TEXT,
    amount TEXT,
    vendor TEXT,
    entity TEXT,
    status TEXT,
    occurred_at TEXT,
    claim TEXT,
    site TEXT,
    finding TEXT,
    owner TEXT,
    last_epoch REAL,
    PRIMARY KEY (label, uid)
);
CREATE INDEX idx_subjects_label ON subjects(label);
CREATE INDEX idx_subjects_company ON subjects(company);

CREATE TABLE companies (name TEXT PRIMARY KEY);
CREATE TABLE cv_versions (name TEXT PRIMARY KEY);
CREATE TABLE reject_reasons (name TEXT PRIMARY KEY);
CREATE TABLE park_reasons (name TEXT PRIMARY KEY);
CREATE TABLE vendors (name TEXT PRIMARY KEY);
CREATE TABLE entities (name TEXT PRIMARY KEY);

CREATE TABLE applications (
    uid TEXT PRIMARY KEY,
    job_uid TEXT NOT NULL,
    status TEXT,
    submitted_on TEXT,
    submitted_epoch REAL,
    ats TEXT,
    cv_variant TEXT,
    rejected_on TEXT,
    reject_type TEXT,
    rejected_epoch REAL,
    park_status TEXT,
    park_reason TEXT,
    park_epoch REAL,
    critic_passes INTEGER DEFAULT 0
);
CREATE INDEX idx_apps_status ON applications(status);
CREATE INDEX idx_apps_job ON applications(job_uid);

CREATE TABLE application_cv_versions (
    app_uid TEXT NOT NULL,
    name TEXT NOT NULL,
    PRIMARY KEY (app_uid, name)
);
CREATE TABLE application_reject_reasons (
    app_uid TEXT NOT NULL,
    reason TEXT NOT NULL,
    PRIMARY KEY (app_uid, reason)
);
CREATE TABLE application_park_reasons (
    app_uid TEXT NOT NULL,
    reason TEXT NOT NULL,
    status TEXT,
    ts TEXT,
    PRIMARY KEY (app_uid, reason)
);

CREATE TABLE critic_reviews (
    uid TEXT PRIMARY KEY,
    event_uid TEXT NOT NULL,
    subject_label TEXT NOT NULL,
    subject_uid TEXT NOT NULL,
    result TEXT,
    lane TEXT,
    ts TEXT,
    epoch REAL,
    packet_path TEXT,
    reviewer TEXT
);
CREATE INDEX idx_cr_subject ON critic_reviews(subject_label, subject_uid);

CREATE TABLE asks (
    uid TEXT PRIMARY KEY,
    ts TEXT,
    epoch REAL,
    agent TEXT,
    status TEXT,
    status_raw TEXT,
    urgent INTEGER DEFAULT 0,
    ask TEXT,
    answered_at TEXT,
    owner_confirmed TEXT,
    id TEXT,
    waiting_on_jim INTEGER DEFAULT 0
);
"""


def _register_functions(conn: sqlite3.Connection, now_epoch: float) -> None:
    def _regexp(pattern, value):
        if value is None or pattern is None:
            return 0
        return 1 if re.search(pattern, str(value)) is not None else 0

    def _iso_week(epoch):
        if epoch is None:
            return None
        return dt.datetime.fromtimestamp(int(epoch), tz=dt.timezone.utc).isocalendar().week

    today_str = dt.datetime.fromtimestamp(now_epoch, tz=dt.timezone.utc).date().isoformat()
    conn.create_function("regexp", 2, _regexp)
    conn.create_function("iso_week", 1, _iso_week)
    conn.create_function("now_epoch", 0, lambda: now_epoch)
    conn.create_function("today_utc", 0, lambda: today_str)


def _str_or_none(v):
    if v is None:
        return None
    return str(v) if isinstance(v, (dict, list)) else v


def load_into_sqlite(conn: sqlite3.Connection, rows: list[dict], catalog: dict, asks: list[dict], role_sid: dict | None = None) -> None:
    cur = conn.cursor()
    cur.executescript(SQLITE_SCHEMA)

    # 1. Catalog: agents, topics, wiring
    topics = catalog.get("topics", {})
    cov = (catalog.get("coverage") or {}).get("agents", {})
    ext_by_seat = {}
    for slug_name, meta in ((catalog.get("external_actors") or {}).get("actors") or {}).items():
        if isinstance(meta, dict) and meta.get("seat"):
            ext_by_seat[meta["seat"]] = meta

    for name in set(ROSTER) | set(cov) | set((catalog.get("agents") or {})):
        a = cov.get(name, {})
        ext = ext_by_seat.get(name) or {}
        agent_id = None if ext else ((catalog.get("agents") or {}).get(name) or KNOWN_IDS.get(name))
        cur.execute(
            """INSERT INTO agents (name, agent_id, silent_days, quiet_ok, weekdays_only, snooze_until,
                                   exempt, on_request, opportunity_driven, system, external, pull_only, never_dm)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
               ON CONFLICT(name) DO UPDATE SET
                   agent_id=excluded.agent_id, silent_days=excluded.silent_days, quiet_ok=excluded.quiet_ok,
                   weekdays_only=excluded.weekdays_only, snooze_until=excluded.snooze_until,
                   exempt=excluded.exempt, on_request=excluded.on_request,
                   opportunity_driven=excluded.opportunity_driven, system=0,
                   external=excluded.external, pull_only=excluded.pull_only, never_dm=excluded.never_dm""",
            (
                name, agent_id, a.get("silent_days"), a.get("quiet_ok"),
                1 if a.get("weekdays_only") else (0 if a.get("weekdays_only") is not None else None),
                a.get("snooze_until"),
                1 if a.get("exempt") else 0,
                1 if (a.get("on_request") or ext.get("silent_exempt")) else 0,
                1 if a.get("opportunity_driven") else 0,
                1 if ext else 0,
                1 if ext.get("pull_only") else 0,
                1 if ext.get("never_dm") else 0,
            ),
        )

    for name in (catalog.get("coverage") or {}).get("system_actors", []):
        cur.execute(
            "INSERT INTO agents (name, system) VALUES (?, 1) ON CONFLICT(name) DO UPDATE SET system=1",
            (name,),
        )

    for tname, meta in topics.items():
        cur.execute(
            """INSERT INTO topics (name, description, domain, state_file, in_catalog)
               VALUES (?, ?, ?, ?, 1)
               ON CONFLICT(name) DO UPDATE SET
                   description=excluded.description, domain=excluded.domain,
                   state_file=excluded.state_file, in_catalog=1""",
            (tname, meta.get("description"), tname.split(".")[0], meta.get("state_file")),
        )
        for tbl, key in (("topic_publishers", "publishers"), ("topic_subscribers", "subscribers")):
            for ag in clean_agents(meta.get(key, [])):
                cur.execute("INSERT OR IGNORE INTO agents (name) VALUES (?)", (ag,))
                cur.execute(f"INSERT OR IGNORE INTO {tbl} (agent, topic) VALUES (?, ?)", (ag, tname))
        for ag in clean_agents(meta.get("must_act", [])):
            cur.execute("INSERT OR IGNORE INTO agents (name) VALUES (?)", (ag,))
            cur.execute("INSERT OR IGNORE INTO topic_must_act (topic, agent) VALUES (?, ?)", (tname, ag))

    # 2. Days
    for d in sorted({r["day"] for r in rows}):
        cur.execute("INSERT OR IGNORE INTO days (date) VALUES (?)", (d,))

    # 3. Events, subjects, applications, critic reviews
    subjects_chain: dict[tuple[str, str], list[str]] = {}
    app_events: dict[str, list[tuple[float, str]]] = {}

    for r in rows:
        refs = r["refs"]
        subj = subject_for(r, role_sid=role_sid)
        slabel, suid, sprops = subj if subj else (None, None, {})

        cur.execute("INSERT OR IGNORE INTO agents (name) VALUES (?)", (r["actor"],))
        cur.execute(
            "INSERT OR IGNORE INTO topics (name, domain, in_catalog) VALUES (?, ?, 0)",
            (r["topic"], r["domain"]),
        )
        cur.execute(
            """INSERT INTO events (uid, topic, domain, key, ts, epoch, day, occurred_at, actor, raw_actor,
                                   note, test, backfill, refs_json, delta_json, file, line,
                                   lane, company, role, status, subject_label, subject_uid)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(uid) DO UPDATE SET
                   topic=excluded.topic, domain=excluded.domain, key=excluded.key, ts=excluded.ts,
                   epoch=excluded.epoch, day=excluded.day, occurred_at=excluded.occurred_at,
                   actor=excluded.actor, raw_actor=excluded.raw_actor, note=excluded.note,
                   test=excluded.test, backfill=excluded.backfill, refs_json=excluded.refs_json,
                   delta_json=excluded.delta_json, file=excluded.file, line=excluded.line,
                   lane=excluded.lane, company=excluded.company, role=excluded.role, status=excluded.status,
                   subject_label=excluded.subject_label, subject_uid=excluded.subject_uid""",
            (
                r["uid"], r["topic"], r["domain"], r["key"], r["ts"], r["epoch"], r["day"],
                r["occurred_at"], r["actor"], r["raw_actor"], r["note"],
                1 if r["test"] else 0, 1 if r["backfill"] else 0,
                r["refs_json"], r["delta_json"], r["file"], r["line"],
                refs.get("lane"), refs.get("company") or refs.get("prospect"),
                refs.get("role"), refs.get("status"), slabel, suid,
            ),
        )

        if not subj:
            continue

        subjects_chain.setdefault((slabel, suid), []).append(r["uid"])

        # Upsert polymorphic subject row
        cur.execute("INSERT OR IGNORE INTO subjects (label, uid) VALUES (?, ?)", (slabel, suid))
        prop_map = {
            "name": sprops.get("name"),
            "kind": sprops.get("kind"),
            "channel": sprops.get("channel"),
            "url": sprops.get("url"),
            "theme": sprops.get("theme"),
            "for_target": sprops.get("for"),
            "network": sprops.get("network"),
            "rate": sprops.get("rate"),
            "band": sprops.get("band"),
            "amount": sprops.get("amount"),
            "vendor": sprops.get("vendor"),
            "entity": sprops.get("entity"),
            "status": sprops.get("status"),
            "occurred_at": sprops.get("occurred_at"),
            "claim": sprops.get("claim"),
            "site": sprops.get("site"),
            "finding": sprops.get("finding"),
            "owner": sprops.get("owner"),
        }
        updates = {k: _str_or_none(v) for k, v in prop_map.items() if v is not None}
        if updates:
            set_clause = ", ".join(f"{k}=?" for k in updates)
            cur.execute(f"UPDATE subjects SET {set_clause} WHERE label=? AND uid=?", (*updates.values(), slabel, suid))

        t = r["topic"]
        if slabel == "Job":
            company = str(refs.get("company")).strip()
            cur.execute("INSERT OR IGNORE INTO companies (name) VALUES (?)", (company,))
            cur.execute(
                """UPDATE subjects
                   SET role=coalesce(role, ?),
                       source_id=coalesce(source_id, ?),
                       ats=coalesce(?, ats),
                       company=?
                   WHERE label='Job' AND uid=?""",
                (refs.get("role"), str(refs.get("source_id", "")), refs.get("ats"), company, suid),
            )
            if t == "critic.pass":
                cur.execute(
                    """INSERT INTO critic_reviews (uid, event_uid, subject_label, subject_uid, result, lane, ts, epoch, packet_path, reviewer)
                       VALUES (?, ?, 'Job', ?, 'PASS', ?, ?, ?, ?, ?)
                       ON CONFLICT(uid) DO UPDATE SET
                           result='PASS', lane=excluded.lane, ts=excluded.ts, epoch=excluded.epoch,
                           packet_path=excluded.packet_path, reviewer=excluded.reviewer""",
                    (r["uid"], r["uid"], suid, refs.get("lane") or "fte", r["ts"], r["epoch"], refs.get("packet_path"), r["actor"]),
                )
            else:
                cur.execute("INSERT OR IGNORE INTO applications (uid, job_uid) VALUES (?, ?)", (suid, suid))
                if t in JOB_TOPICS:
                    app_events.setdefault(suid, []).append((r["epoch"] or 0.0, t))
                if t == "fte.submit":
                    cv = refs.get("cv_variant")
                    cur.execute(
                        """UPDATE applications
                           SET submitted_on=coalesce(?, submitted_on, ?),
                               submitted_epoch=coalesce(submitted_epoch, ?),
                               ats=coalesce(?, ats),
                               cv_variant=coalesce(?, cv_variant)
                           WHERE uid=?""",
                        (refs.get("submitted_on"), r["day"], r["epoch"], refs.get("ats"), cv, suid),
                    )
                    if cv is not None:
                        cur.execute("INSERT OR IGNORE INTO cv_versions (name) VALUES (?)", (cv,))
                        cur.execute("INSERT OR IGNORE INTO application_cv_versions (app_uid, name) VALUES (?, ?)", (suid, cv))
                elif t == "fte.reject":
                    ro = refs.get("rejected_on") or refs.get("lost_on")
                    rt = refs.get("reject_type")
                    rr_name = rt if rt is not None else "unspecified"
                    cur.execute(
                        """UPDATE applications
                           SET rejected_on=coalesce(?, ?),
                               reject_type=coalesce(?, reject_type, 'unspecified'),
                               rejected_epoch=?
                           WHERE uid=?""",
                        (ro, r["day"], rt, r["epoch"], suid),
                    )
                    cur.execute("INSERT OR IGNORE INTO reject_reasons (name) VALUES (?)", (rr_name,))
                    cur.execute("INSERT OR IGNORE INTO application_reject_reasons (app_uid, reason) VALUES (?, ?)", (suid, rr_name))
                elif t == "fte.park":
                    st = refs.get("status")
                    rs = refs.get("reason")
                    pr_name = rs if rs is not None else "other"
                    cur.execute(
                        """UPDATE applications
                           SET park_status=?, park_reason=?, park_epoch=?
                           WHERE uid=?""",
                        (st, rs, r["epoch"], suid),
                    )
                    cur.execute("INSERT OR IGNORE INTO park_reasons (name) VALUES (?)", (pr_name,))
                    cur.execute(
                        """INSERT INTO application_park_reasons (app_uid, reason, status, ts)
                           VALUES (?, ?, ?, ?)
                           ON CONFLICT(app_uid, reason) DO UPDATE SET status=excluded.status, ts=excluded.ts""",
                        (suid, pr_name, st, r["ts"]),
                    )
        elif t in ("critic.pass", "critic.pass.outbound"):
            lane = refs.get("lane") or ("master" if slabel == "Asset" else None)
            cur.execute(
                """INSERT INTO critic_reviews (uid, event_uid, subject_label, subject_uid, result, lane, ts, epoch, packet_path, reviewer)
                   VALUES (?, ?, ?, ?, 'PASS', ?, ?, ?, ?, ?)
                   ON CONFLICT(uid) DO UPDATE SET
                       result='PASS', lane=excluded.lane, ts=excluded.ts, epoch=excluded.epoch,
                       packet_path=excluded.packet_path, reviewer=excluded.reviewer""",
                (r["uid"], r["uid"], slabel, suid, lane, r["ts"], r["epoch"], refs.get("packet_path"), r["actor"]),
            )
        elif slabel == "Expense":
            v = str(refs.get("vendor"))
            ent = str(refs.get("entity"))
            cur.execute("INSERT OR IGNORE INTO vendors (name) VALUES (?)", (v,))
            cur.execute("INSERT OR IGNORE INTO entities (name) VALUES (?)", (ent,))
            cur.execute("UPDATE subjects SET vendor=?, entity=? WHERE label='Expense' AND uid=?", (v, ent, suid))
        elif slabel == "Finding" and refs.get("owner"):
            cur.execute("INSERT OR IGNORE INTO agents (name) VALUES (?)", (str(refs["owner"]),))
        elif slabel == "Post" and t == "social.post":
            cur.execute("UPDATE subjects SET status=?, last_epoch=? WHERE label='Post' AND uid=?", (refs.get("status"), r["epoch"], suid))

    # 4. NEXT chains per subject (dedupe uids to prevent self-loops on duplicate events)
    for (_label, _suid), uids in subjects_chain.items():
        deduped = list(dict.fromkeys(uids))
        for a, b in zip(deduped, deduped[1:]):
            cur.execute("UPDATE events SET next_uid=? WHERE uid=?", (b, a))

    # 5. Derived application status (latest lifecycle event wins; rejection is terminal)
    for app_uid, ev_list in app_events.items():
        ev_list.sort(key=lambda x: x[0])
        topics_seq = [t for _, t in ev_list]
        park_status = cur.execute("SELECT park_status FROM applications WHERE uid=?", (app_uid,)).fetchone()[0]
        if "fte.reject" in topics_seq:
            status = "rejected"
        elif "fte.submit" in topics_seq:
            status = "submitted"
        elif topics_seq and topics_seq[-1] == "fte.park" and park_status == "open":
            status = "parked"
        else:
            status = "not_submitted"
        cur.execute("UPDATE applications SET status=? WHERE uid=?", (status, app_uid))

    cur.execute(
        """UPDATE applications
           SET critic_passes = (
               SELECT count(*) FROM critic_reviews cr
               WHERE cr.subject_label = 'Job' AND cr.subject_uid = applications.job_uid
           )"""
    )

    # 6. Jim asks queue snapshot
    if asks:
        cur.execute("INSERT OR IGNORE INTO agents (name) VALUES ('Jim')")
        aliases = (catalog.get("coverage") or {}).get("actor_aliases", {})
        for a in asks:
            who = a.get("agent") or a.get("from") or a.get("asker")
            who = canon_actor(aliases, who)
            text = a.get("ask") or a.get("q") or a.get("question") or a.get("topic") or ""
            urgent = bool(a.get("urgent")) or a.get("priority") == "urgent"
            uid = a.get("id") or h(a.get("ts"), who, str(text)[:120])
            ts = parse_ts(a.get("ts"))
            st = str(a.get("status", "")).split(":")[0].split(" ")[0]
            ag = (clean_agents([who]) or ["unknown"])[0]
            if ag != "unknown":
                cur.execute("INSERT OR IGNORE INTO agents (name) VALUES (?)", (ag,))
            waiting = 1 if st in ("open", "waiting-essays", "pending") else 0
            cur.execute(
                """INSERT INTO asks (uid, ts, epoch, agent, status, status_raw, urgent, ask, answered_at, owner_confirmed, id, waiting_on_jim)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(uid) DO UPDATE SET
                       ts=excluded.ts, epoch=excluded.epoch, agent=excluded.agent, status=excluded.status,
                       status_raw=excluded.status_raw, urgent=excluded.urgent, ask=excluded.ask,
                       answered_at=excluded.answered_at, owner_confirmed=excluded.owner_confirmed,
                       id=excluded.id, waiting_on_jim=excluded.waiting_on_jim""",
                (
                    uid, a.get("ts"), ts.timestamp() if ts else None, ag, st,
                    str(a.get("status")), 1 if urgent else 0, str(text)[:500],
                    a.get("answered_at"), a.get("owner_confirmed"), a.get("id"), waiting,
                ),
            )

    # 7. Agent kinds (flows vs system vs agent)
    placeholders = ",".join("?" for _ in ROSTER)
    cur.execute(
        f"""UPDATE agents
            SET kind = 'flow'
            WHERE system IS NULL
              AND name NOT IN (SELECT DISTINCT actor FROM events)
              AND name NOT IN ({placeholders})""",
        ROSTER,
    )
    cur.execute(
        """UPDATE agents
           SET kind = CASE WHEN system = 1 THEN 'system' ELSE 'agent' END
           WHERE kind IS NULL"""
    )
    conn.commit()


def load_asks(asks_path: Path | str | None = None) -> list[dict]:
    p = Path(asks_path if asks_path is not None else ASKS).expanduser()
    asks: list[dict] = []
    if p.exists():
        for line in p.read_text().splitlines():
            if line.strip():
                try:
                    asks.append(json.loads(line))
                except Exception:
                    pass
    return asks


def build_db(
    root: Path | str | None = None,
    asks_path: Path | str | None = None,
    now_epoch: float | None = None,
) -> tuple[sqlite3.Connection, dict, list[dict], list[dict]]:
    """Build a fresh in-memory SQLite database from the bus and asks snapshot.

    Returns (conn, catalog, event_rows, asks).
    """
    base = Path(root) if root is not None else ROOT
    catalog_path = base / "catalog" / "topics.json"
    catalog = json.loads(catalog_path.read_text()) if catalog_path.exists() else {"topics": {}}
    aliases = (catalog.get("coverage") or {}).get("actor_aliases", {})
    rows = read_events(aliases, catalog=catalog, root=base)
    role_sid = learn_role_sids(rows, role_sid={})
    asks = load_asks(asks_path)

    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    _register_functions(conn, time.time() if now_epoch is None else float(now_epoch))
    load_into_sqlite(conn, rows, catalog, asks, role_sid=role_sid)
    return conn, catalog, rows, asks


def main():
    ap = argparse.ArgumentParser(description="Build the agent graph in-memory in SQLite and print counts")
    ap.add_argument("--bus-root", default=str(ROOT))
    ap.add_argument("--asks", default=str(ASKS))
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args()
    t0 = time.perf_counter()
    conn, _catalog, rows, asks = build_db(root=args.bus_root, asks_path=args.asks)
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
    counts = {
        r["label"]: r["n"]
        for r in conn.execute(
            """SELECT label, n FROM (
                 SELECT label, count(*) AS n FROM subjects GROUP BY label
                 UNION ALL SELECT 'Agent', count(*) FROM agents
                 UNION ALL SELECT 'Application', count(*) FROM applications
                 UNION ALL SELECT 'Ask', count(*) FROM asks
                 UNION ALL SELECT 'CVVersion', count(*) FROM cv_versions
                 UNION ALL SELECT 'Company', count(*) FROM companies
                 UNION ALL SELECT 'CriticReview', count(*) FROM critic_reviews
                 UNION ALL SELECT 'Day', count(*) FROM days
                 UNION ALL SELECT 'Entity', count(*) FROM entities
                 UNION ALL SELECT 'Event', count(*) FROM events
                 UNION ALL SELECT 'ParkReason', count(*) FROM park_reasons
                 UNION ALL SELECT 'RejectReason', count(*) FROM reject_reasons
                 UNION ALL SELECT 'Topic', count(*) FROM topics
                 UNION ALL SELECT 'Vendor', count(*) FROM vendors
               ) WHERE n > 0 ORDER BY label"""
        )
    }
    conn.close()
    summary = {
        "backend": "sqlite-memory",
        "built_at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
        "elapsed_ms": elapsed_ms,
        "events_read": len(rows),
        "asks_read": len(asks),
        "nodes": counts,
    }
    if not args.quiet:
        print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
