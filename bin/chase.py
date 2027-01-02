#!/usr/bin/env python3
"""Follow-through helpers: stall detection and absolute WS submitted counts.

Imported by publish.py and busctl.py. The bus stores the board; this module
does not nudge anyone. Primary runs docs/skills/agent-bus-chase.SKILL.md.
"""
from __future__ import annotations

import json
import os
import re
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

# The bus runs on Pacific time no matter what TZ the calling shell has
# (local-exec shells have shipped with TZ=America/New_York). Event ts,
# day-file names, and "today" all roll over at PT midnight. Older events
# carry -04:00 offsets; they are normalized on read, never rewritten.
BUS_TZ_NAME = "America/Los_Angeles"
BUS_TZ = ZoneInfo(BUS_TZ_NAME)
os.environ["TZ"] = BUS_TZ_NAME
if hasattr(time, "tzset"):
    time.tzset()


def bus_now() -> datetime:
    return datetime.now(BUS_TZ)

MATCH_REF_KEYS = (
    "company",
    "role",
    "packet_path",
    "source_id",
    "asset",
    "item_id",
    "lane",
)


def bus_root() -> Path:
    env = os.environ.get("AGENT_BUS_ROOT", "").strip()
    if env:
        return Path(env).expanduser().resolve()
    return Path(__file__).resolve().parents[1]


def _ref_matches(actual, expected) -> bool:
    if isinstance(expected, list):
        return any(_ref_matches(actual, e) for e in expected)
    if actual is None:
        return False
    a, e = str(actual).strip().lower(), str(expected).strip().lower()
    # 2026-11-02: trailing '*' is a prefix match (e.g. asset "latah-dispatch*").
    if e.endswith("*"):
        return a.startswith(e[:-1])
    return a == e


def _alias_key(name) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(name).casefold())


def _load_catalog_for_aliases() -> dict:
    try:
        return json.loads((bus_root() / "catalog" / "topics.json").read_text())
    except Exception:
        return {}


def canonical_name(name, catalog: dict | None = None) -> str:
    """Resolve a name through catalog agents + actor_aliases, case-insensitive (2026-11-11)."""
    if name is None:
        return ""
    s = str(name).strip()
    if not s:
        return ""
    cat = catalog if catalog is not None else _load_catalog_for_aliases()
    cov = cat.get("coverage", {}) or {}
    idx: dict[str, str] = {}
    for n in set(cat.get("agents", {}) or {}) | set(cov.get("agents", {}) or {}):
        idx[_alias_key(n)] = n
    for alias, canon in (cov.get("actor_aliases", {}) or {}).items():
        idx[_alias_key(alias)] = canon
    for slug, meta in ((cat.get("external_actors") or {}).get("actors") or {}).items():
        if not isinstance(meta, dict):
            continue
        seat = meta.get("seat") or slug
        idx[_alias_key(slug)] = seat
        idx[_alias_key(seat)] = seat
        for alias in meta.get("aliases") or []:
            idx[_alias_key(alias)] = seat
    return idx.get(_alias_key(s), s)


def never_dm_seats(catalog: dict | None = None) -> set[str]:
    """Seats that must never appear on a DM / must_act list (external CLI actors)."""
    cat = catalog if catalog is not None else _load_catalog_for_aliases()
    seats: set[str] = set()
    for slug, meta in ((cat.get("external_actors") or {}).get("actors") or {}).items():
        if isinstance(meta, dict) and meta.get("never_dm", True):
            seats.add(str(meta.get("seat") or slug))
        elif isinstance(meta, str):
            seats.add(meta)
    for name, aid in (cat.get("agents") or {}).items():
        if isinstance(aid, str) and aid.endswith("-no-dm"):
            seats.add(name)
        if aid in (None, "") and name in seats:
            seats.add(name)
    return seats


def resolve_must_act(meta: dict, refs: dict | None, actor: str | None = None, catalog: dict | None = None) -> list[str]:
    """DM list for one event (pull-first bus, 2026-10-08).

    First must_act_rules entry whose when_refs all match wins; else must_act.
    A catalog without must_act falls back to subscribers (pre-v4 behavior).
    "refs.<key>" tokens resolve from the event refs. The actor is dropped.
    """
    refs = refs or {}
    if "must_act" not in meta and "must_act_rules" not in meta:
        chosen = list(meta.get("subscribers") or [])
    else:
        chosen = list(meta.get("must_act") or [])
        for rule in meta.get("must_act_rules") or []:
            when = rule.get("when_refs") or {}
            if when and all(_ref_matches(refs.get(k), v) for k, v in when.items()):
                chosen = list(rule.get("must_act") or [])
                break
    cat = catalog if catalog is not None else _load_catalog_for_aliases()
    actor_c = canonical_name(actor, cat) if actor else actor
    out: list[str] = []
    for name in chosen:
        if isinstance(name, str) and name.startswith("refs."):
            val = refs.get(name[5:])
            name = str(val).strip() if val not in (None, "") else ""
        name = canonical_name(name, cat) if name else name
        if name and name != actor_c and name not in out and name not in never_dm_seats(cat):
            out.append(name)
    return out


def pull_only(meta: dict, must_act: list[str]) -> list[str]:
    return [s for s in (meta.get("subscribers") or []) if s not in must_act]


def parse_ts(ts) -> datetime | None:
    if not isinstance(ts, str) or not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=BUS_TZ)
    return dt.astimezone(BUS_TZ)


def ts_sort_key(ts) -> float:
    """Chronological sort key across mixed offsets (-04:00 legacy, -07:00/-08:00 PT)."""
    parsed = parse_ts(ts)
    return parsed.timestamp() if parsed else float("-inf")


def bus_day(ts) -> str:
    """PT calendar day (YYYY-MM-DD) of an event ts, whatever offset it was written with."""
    parsed = parse_ts(ts)
    return parsed.date().isoformat() if parsed else ""


def read_jsonl(path: Path) -> list[dict]:
    rows: list[dict] = []
    if not path.exists():
        return rows
    for line in path.read_text().splitlines():
        if not line.strip():
            continue
        try:
            ev = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(ev, dict):
            rows.append(ev)
    return rows


def events_for_bus_day(events_dir: Path, day: str | date) -> list[dict]:
    """Events whose ts falls on PT `day`.

    Legacy events were filed by Eastern date, so PT evening (21:00-24:00)
    events can sit in the next day's file and the first hours of a file can
    belong to the previous PT day. Read the day file plus the next one and
    keep rows by PT date of ts.
    """
    d = day if isinstance(day, date) else date.fromisoformat(day)
    want = d.isoformat()
    rows: list[dict] = []
    for f in (d, d + timedelta(days=1)):
        for ev in read_jsonl(events_dir / f"{f.isoformat()}.jsonl"):
            if bus_day(ev.get("ts")) == want:
                rows.append(ev)
    rows.sort(key=lambda ev: ts_sort_key(ev.get("ts")))
    return rows


# --- duplicate fte.submit guard -------------------------------------------

SUBMIT_URL_KEYS = ("job_url", "ats_url", "apply_url", "url")
_COMPANY_SUFFIXES = {
    "inc", "incorporated", "llc", "ltd", "limited", "corp", "corporation",
    "co", "company", "plc", "gmbh", "bv", "sa", "ag",
}


def normalize_company(value) -> str:
    if value is None:
        return ""
    words = re.sub(r"[^a-z0-9]+", " ", str(value).casefold()).split()
    while len(words) > 1 and words[-1] in _COMPANY_SUFFIXES:
        words.pop()
    return " ".join(words)


def normalize_source_id(value) -> str:
    if value is None or isinstance(value, bool):
        return ""
    return str(value).strip().casefold()


def normalize_job_url(value) -> str:
    if not isinstance(value, str) or not value.strip():
        return ""
    try:
        parts = urlsplit(value.strip())
    except ValueError:
        return ""
    if not parts.netloc:
        return ""
    host = parts.netloc.casefold()
    if host.startswith("www."):
        host = host[4:]
    path = parts.path.rstrip("/")
    query = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=True)
        if not k.casefold().startswith("utm_") and k.casefold() not in ("source", "src", "ref", "gh_src", "lever-source")
    ]
    query.sort()
    return urlunsplit(("https", host, path, urlencode(query), ""))


def submit_identity(refs: dict) -> dict:
    refs = refs or {}
    return {
        "company": normalize_company(refs.get("company")),
        "source_id": normalize_source_id(refs.get("source_id")),
        "urls": sorted({u for u in (normalize_job_url(refs.get(k)) for k in SUBMIT_URL_KEYS) if u}),
    }


def find_duplicate_submits(events_dir: Path, refs: dict) -> list[dict]:
    """Prior fte.submit events (any day file) for the same company+source_id or job URL."""
    want = submit_identity(refs)
    hits: list[dict] = []
    if not events_dir.exists():
        return hits
    for path in sorted(events_dir.glob("*.jsonl")):
        for ev in read_jsonl(path):
            if ev.get("topic") != "fte.submit":
                continue
            have = submit_identity(ev.get("refs") or {})
            why = []
            if want["company"] and want["source_id"] and (want["company"], want["source_id"]) == (have["company"], have["source_id"]):
                why.append("company+source_id")
            if set(want["urls"]) & set(have["urls"]):
                why.append("job_url")
            if why:
                hits.append({
                    "file": path.name,
                    "ts": ev.get("ts"),
                    "idempotency_key": ev.get("idempotency_key"),
                    "company": (ev.get("refs") or {}).get("company"),
                    "role": (ev.get("refs") or {}).get("role"),
                    "source_id": (ev.get("refs") or {}).get("source_id"),
                    "matched_on": why,
                })
    return hits


def int_or_none(value):
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        try:
            return int(value)
        except ValueError:
            return None
    return None


def norm(value) -> str:
    return str(value).strip().casefold()


def values_match(left, right) -> bool:
    if left is None or right is None:
        return False
    return norm(left) == norm(right)


def refs_satisfy(refs: dict, expected: dict) -> bool:
    if not expected:
        return False
    for key, value in expected.items():
        if not values_match(refs.get(key), value):
            return False
    return True


def refs_match_keys(left: dict, right: dict, keys: list) -> bool:
    if not keys:
        return True
    for key in keys:
        if key not in left or key not in right:
            return False
        if not values_match(left.get(key), right.get(key)):
            return False
    return True


def norm_path(value) -> str:
    return norm(str(value).rstrip("/"))


def companies_compatible(left, right) -> bool:
    """Company gate for chase proofs (2026-10-13 optimize).

    Critic often records the legal name ("Anduril Industries", "Ethos Risk
    Services") while fte.submit records the short name ("Anduril", "Ethos").
    Treat a whole-word prefix as the same company; the durable id
    (source_id / packet_path) still has to match after this gate.
    """
    # 2026-10-22 optimize: also compare with parentheticals dropped, so
    # "Aquatic Informatics (Hach/Veralto)" == "Aquatic Informatics (Veralto)"
    # and "Salesforce (Slack)" == "Salesforce".
    def _variants(v):
        out = {normalize_company(v)}
        out.add(normalize_company(re.sub(r"\([^)]*\)", " ", str(v or ""))))
        return {x for x in out if x}

    for a in _variants(left):
        for b in _variants(right):
            if a == b:
                return True
            aw, bw = a.split(), b.split()
            short, long_ = (aw, bw) if len(aw) <= len(bw) else (bw, aw)
            if long_[: len(short)] == short:
                return True
    return False


def bare_source_id(value) -> str:
    """'workday:JR361288' and 'JR361288' are the same req (2026-10-22 optimize)."""
    s = norm(value)
    return re.sub(r"^[a-z_\-]+:", "", s) if s else s


# ATS names that publishers glue in front of a posting id ("zoho-403...", "gh-898...",
# "gh898...", "workday-4040154", "ukg-VPAID001615", "jazzhr-Az20LeguBK").
ATS_ID_PREFIXES = (
    "greenhouse", "smartrecruiters", "jazzhr", "workday", "ashby", "lever", "zoho",
    "ukg", "builtin", "linkedin", "gh", "li", "wd", "jr",
)


def canonical_source_id(value) -> str:
    """Posting id without its ATS prefix (Jim 2026-12-17, 'Let's do it').

    'zoho-403102000053608395' -> '403102000053608395', 'ukg-VPAID001615' -> 'vpaid001615',
    'gh8981993002' -> '8981993002', 'workday:JR361288' -> 'jr361288'. Only a known ATS
    name is stripped, and only when what is left is at least 4 chars and has a digit,
    so ids like 'R0006075' or 'disco-head' are left alone.
    """
    s = bare_source_id(value)
    if not s:
        return s
    for p in sorted(ATS_ID_PREFIXES, key=len, reverse=True):
        if not s.startswith(p) or len(s) <= len(p):
            continue
        rest = s[len(p):]
        sep = rest[0] in "-_:."
        if sep:
            rest = rest[1:]
        elif not rest[0].isdigit():
            continue  # glued prefix only when the id starts with a digit
        rest = rest.strip()
        if len(rest) >= 4 and any(ch.isdigit() for ch in rest):
            return rest
    return s


def packet_slug(value) -> str:
    """Packet folder name, so a box path and the Fedora copy of the same packet match.

    '/workspace/ws-apply-2026-12-14/packets/ziply-dir-platforms-403.../' and
    '/home/jim/Projects/GeneralEmployment/applications/ws-apply-2026-12-14/packets/ziply-dir-platforms-403...'
    both give 'ziply-dir-platforms-403...'. A file inside the packet (CV.pdf) is ignored.
    Returns '' when the path has no packets/<slug> part.
    """
    s = norm(value)
    if not s:
        return ""
    parts = [p for p in s.replace("\\", "/").split("/") if p]
    if "packets" not in parts:
        return ""
    i = len(parts) - 1 - parts[::-1].index("packets")
    if i + 1 >= len(parts):
        return ""
    return parts[i + 1]


def roles_compatible(left, right) -> bool:
    """Role fallback: same words after dropping punctuation, '&' and a trailing region ('- US')."""
    def _r(v):
        words = re.sub(r"[^a-z0-9]+", " ", str(v or "").casefold().replace("&", " and ")).split()
        while len(words) > 2 and words[-1] in ("us", "usa"):
            words.pop()
        return " ".join(words)
    a, b = _r(left), _r(right)
    return bool(a) and a == b


def chase_refs_match(left: dict, right: dict, keys: list) -> bool:
    """Match a chase trigger to a later proof event.

    Prefer durable ids over role strings. Critic may PASS
    "Director/Sr Director, AI Engineering" while submit records
    "Director of AI Engineering" for the same source_id / packet.
    Skill: agent-bus-chase — clear on matching source_id (or packet_path).
    """
    left = left or {}
    right = right or {}
    if left.get("company") not in (None, "") and right.get("company") not in (None, ""):
        if not companies_compatible(left.get("company"), right.get("company")):
            return False

    ls, rs = left.get("source_id"), right.get("source_id")
    if ls not in (None, "") and rs not in (None, "") and (
        values_match(ls, rs)
        or bare_source_id(ls) == bare_source_id(rs)
        or canonical_source_id(ls) == canonical_source_id(rs)
    ):
        return True

    lp, rp = left.get("packet_path"), right.get("packet_path")
    if lp not in (None, "") and rp not in (None, ""):
        if norm_path(lp) == norm_path(rp):
            return True
        # 2026-12-17: box packet path vs Fedora packet path of the same packet.
        lslug, rslug = packet_slug(lp), packet_slug(rp)
        if lslug and lslug == rslug:
            return True

    if refs_match_keys(left, right, keys):
        return True

    # 2026-12-17: company+role fallback tolerates company prefix variants and
    # role punctuation / trailing '- US' (only when the keys are company+role).
    if set(keys) == {"company", "role"} and all(k in left and k in right for k in keys):
        if companies_compatible(left.get("company"), right.get("company")) and roles_compatible(left.get("role"), right.get("role")):
            return True
    return False


def event_is_after(event: dict, trigger: dict) -> bool:
    """True when event is later than trigger.

    Timestamps are second-resolution, so a submit published in the same second
    as a Critic PASS still counts when it appears later in the log.
    """
    event_ts = parse_ts(event.get("ts"))
    trigger_ts = parse_ts(trigger.get("ts"))
    if event_ts and trigger_ts and event_ts != trigger_ts:
        return event_ts > trigger_ts
    if (not event_ts or not trigger_ts) and str(event.get("ts") or "") != str(trigger.get("ts") or ""):
        return str(event.get("ts") or "") > str(trigger.get("ts") or "")
    if "_seq" in event and "_seq" in trigger:
        return event["_seq"] > trigger["_seq"]
    return False


def order_events(events: list[dict]) -> list[dict]:
    decorated = sorted(enumerate(events), key=lambda pair: (ts_sort_key(pair[1].get("ts")), pair[0]))
    ordered = []
    for seq, (_, ev) in enumerate(decorated):
        copy = dict(ev)
        copy["_seq"] = seq
        ordered.append(copy)
    return ordered


def submitted_floor(claimed, ledger_count: int) -> tuple[int, bool]:
    """Absolute day count. Never store less than today's fte.submit events.

    Publishers pass the absolute total (including off-bus submits). A repeated
    `--delta submitted=1` must not stick the snapshot at 1 after the second
    receipt. Returns (stored, adjusted).
    """
    claimed_n = int_or_none(claimed)
    filled = claimed_n is None
    if claimed_n is None:
        claimed_n = 0
    stored = max(claimed_n, int(ledger_count))
    return stored, filled or stored != claimed_n


def split_expect(expect, owed_topic: str | None) -> list[str]:
    if isinstance(expect, list):
        parts = [str(p).strip() for p in expect if str(p).strip()]
    elif isinstance(expect, str):
        parts = [p.strip() for p in expect.split(",") if p.strip()]
    else:
        parts = []
    if not parts and owed_topic:
        parts = [str(owed_topic)]
    return parts


def chase_match_from_refs(refs: dict) -> dict:
    match = {}
    for key in MATCH_REF_KEYS:
        if key in refs and refs[key] not in (None, ""):
            match[key] = refs[key]
    return match


def owed_row_active(row: dict | None) -> bool:
    """True when a chase.owed snapshot row is still owed (open, nudged, ...)."""
    if not isinstance(row, dict):
        return False
    return str(row.get("status") or "open").strip().casefold() != "cleared"


def proof_clears_owed(row: dict, event: dict) -> bool:
    if not isinstance(row, dict):
        return False
    if not owed_row_active(row):
        return False
    expect = split_expect(row.get("expect"), row.get("owed_topic"))
    if event.get("topic") not in expect:
        return False
    since = parse_ts(row.get("since"))
    event_ts = parse_ts(event.get("ts"))
    if since and event_ts and event_ts < since:
        return False
    if since and not event_ts and str(event.get("ts") or "") < str(row.get("since") or ""):
        return False
    match = row.get("match") or {}
    refs = event.get("refs") or {}
    return chase_refs_match(match, refs, list(match.keys()))


def owed_ids_cleared_by(owed_map: dict, event: dict) -> list[str]:
    cleared = []
    for stall_id, row in (owed_map or {}).items():
        if proof_clears_owed(row, event):
            cleared.append(str(stall_id))
    return cleared


def apply_owed_row(cur: dict, refs: dict, event: dict, key: str, actor: str) -> None:
    stall_id = str(refs["stall_id"])
    owed_map = cur.setdefault("owed", {})
    if refs.get("status") == "cleared":
        owed_map.pop(stall_id, None)
    else:
        owed_map[stall_id] = {
            "stall_id": stall_id,
            "owed_topic": refs.get("owed_topic"),
            "expect": split_expect(refs.get("expect"), refs.get("owed_topic")),
            "owner": refs.get("owner"),
            "status": refs.get("status") or "open",
            "since": refs.get("since") or event.get("ts"),
            "match": chase_match_from_refs(refs),
            "updated_at": event.get("ts"),
            "key": key,
            "actor": actor,
        }
    cur["open_count"] = sum(1 for row in owed_map.values() if owed_row_active(row))


def apply_parks_row(cur: dict, refs: dict, event: dict, key: str, actor: str) -> None:
    """Merge an open/cleared park. Id is source_id (live catalog) or item_id (example)."""
    raw_id = refs.get("source_id")
    if raw_id in (None, ""):
        raw_id = refs.get("item_id")
    if raw_id is None or refs.get("status") in (None, ""):
        return
    sid = str(raw_id)
    parks_map = cur.setdefault("parks", {})
    if refs.get("status") == "cleared":
        parks_map.pop(sid, None)
    else:
        parks_map[sid] = {
            "company": refs.get("company"),
            "role": refs.get("role"),
            "source_id": refs.get("source_id"),
            "item_id": refs.get("item_id"),
            "reason": refs.get("reason"),
            "status": refs.get("status"),
            "do_not_reprompt": refs.get("do_not_reprompt"),
            "until": refs.get("until"),
            "packet_path": refs.get("packet_path"),
            "updated_at": event.get("ts"),
            "key": key,
            "actor": actor,
        }
    cur["open_count"] = sum(1 for row in parks_map.values() if row.get("status") == "open")


PCC_BUG_OPEN_STATUSES = ("new", "triaged", "in_progress")
_PCC_BUG_OPTIONAL_REFS = (
    "fingerprint",
    "app_version",
    "reporter_agent",
    "s3_key",
    "github_issue",
    "work_id",
    "pr",
    "receipt_sha256",
    "report_path",
)


def apply_pcc_bug_row(cur: dict, refs: dict, event: dict, key: str, actor: str) -> None:
    """Upsert a PointCloudCraft bug row and recompute open/severity/component counters."""
    raw_id = refs.get("bug_id")
    if raw_id in (None, ""):
        return
    bid = str(raw_id)
    bugs_map = cur.setdefault("bugs", {})
    prev = bugs_map.get(bid) if isinstance(bugs_map.get(bid), dict) else {}
    ts = event.get("ts")

    try:
        prev_occ = int(prev.get("occurrences") or 1) if prev else 0
    except (TypeError, ValueError):
        prev_occ = 1
    try:
        new_occ = int(refs.get("occurrences") or 1)
    except (TypeError, ValueError):
        new_occ = 1

    is_occ_bump = (
        refs.get("action") in ("reopened", "bumped")
        or key.startswith(f"pcc-bug-{bid}-occ-")
        or key.startswith(f"pcc-ext-{bid}-occ-")
    )
    prev_status = str(prev.get("status") or "") if prev else ""
    if prev and is_occ_bump and prev_status == "fixed":
        # Recurrence after a fix reopens the bug so real regressions are never swallowed.
        status = "new"
        severity = str(prev.get("severity") or refs.get("severity") or "medium")
    elif prev and is_occ_bump and prev_status in ("wontfix", "duplicate", "in_progress", "triaged"):
        status = prev_status
        severity = str(prev.get("severity") or refs.get("severity") or "medium")
    else:
        status = str(refs.get("status") or prev_status or "new")
        severity = str(refs.get("severity") or prev.get("severity") or "medium")

    row: dict = {
        "bug_id": bid,
        "severity": severity,
        "component": str(refs.get("component") or prev.get("component") or "other"),
        "title": str(refs.get("title") or prev.get("title") or ""),
        "status": status,
        "source": str(refs.get("source") or prev.get("source") or "external_cli"),
        "occurrences": max(prev_occ, new_occ, 1),
        "first_seen_at": prev.get("first_seen_at") or ts,
        "last_seen_at": ts,
        "updated_at": ts,
        "last_key": key,
        "last_actor": actor,
    }
    for field in _PCC_BUG_OPTIONAL_REFS:
        if refs.get(field) not in (None, ""):
            row[field] = refs[field]
        elif prev.get(field) not in (None, ""):
            row[field] = prev[field]
    if status == "in_progress":
        for lfield in ("lease_owner", "lease_expires_at"):
            if refs.get(lfield) not in (None, ""):
                row[lfield] = refs[lfield]
            elif prev.get(lfield) not in (None, ""):
                row[lfield] = prev[lfield]
    else:
        row.pop("lease_owner", None)
        row.pop("lease_expires_at", None)
    if event.get("note"):
        row["note"] = event["note"]
    elif prev.get("note"):
        row["note"] = prev["note"]

    bugs_map[bid] = row

    open_rows = [
        r for r in bugs_map.values() if isinstance(r, dict) and r.get("status") in PCC_BUG_OPEN_STATUSES
    ]
    by_severity: dict[str, int] = {}
    by_component: dict[str, int] = {}
    for r in open_rows:
        sev = str(r.get("severity") or "medium")
        comp = str(r.get("component") or "other")
        by_severity[sev] = by_severity.get(sev, 0) + 1
        by_component[comp] = by_component.get(comp, 0) + 1

    cur["total_count"] = len(bugs_map)
    cur["open_count"] = len(open_rows)
    cur["by_severity"] = by_severity
    cur["by_component"] = by_component


def _read_json(path: Path) -> dict:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text())
    except json.JSONDecodeError:
        return {}
    return data if isinstance(data, dict) else {}


def load_recent_events(events_dir: Path, now: datetime, lookback_days: int) -> list[dict]:
    rows: list[dict] = []
    days = max(int(lookback_days), 1)
    for offset in range(days):
        day = (now.date() - timedelta(days=offset)).isoformat()
        path = events_dir / f"{day}.jsonl"
        if not path.exists():
            continue
        for line in path.read_text().splitlines():
            if not line.strip():
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(ev, dict):
                rows.append(ev)
    rows.sort(key=lambda ev: ts_sort_key(ev.get("ts")))
    return rows


def _event_day(ev: dict) -> str:
    return bus_day(ev.get("ts"))


def _age_minutes(now: datetime, ts) -> int | None:
    parsed = parse_ts(ts)
    if not parsed:
        return None
    return int((now - parsed).total_seconds() // 60)


def debounce_minutes(chase: dict, follow: dict) -> int:
    raw = chase.get("debounce_minutes", follow.get("debounce_minutes", 30))
    parsed = int_or_none(raw)
    return parsed if parsed is not None and parsed >= 0 else 30


def _state_is_today(state: dict, today: str) -> bool:
    if not state:
        return False
    nested = state.get("state") if isinstance(state.get("state"), dict) else {}
    date = state.get("date")
    if date in (None, ""):
        date = nested.get("date")
    if date not in (None, ""):
        return str(date)[:10] == today
    return bus_day(state.get("updated_at")) == today


def _collect_numbers(events: list[dict], today: str, field: str) -> list[int]:
    found = []
    for ev in events:
        if _event_day(ev) != today:
            continue
        if ev.get("topic") not in ("fte.submit", "ws.short_of_target"):
            continue
        for bag in (ev.get("refs") or {}, ev.get("state_delta") or {}):
            number = int_or_none(bag.get(field))
            if number is not None:
                found.append(number)
    return found


def _latest_target(events: list[dict], today: str, ws: dict) -> int | None:
    target = None
    if _state_is_today(ws, today):
        nested = ws.get("state") if isinstance(ws.get("state"), dict) else {}
        target = int_or_none(ws.get("target"))
        if target is None:
            target = int_or_none(nested.get("target"))
    for ev in events:
        if _event_day(ev) != today:
            continue
        if ev.get("topic") not in ("fte.submit", "ws.short_of_target"):
            continue
        for bag in (ev.get("refs") or {}, ev.get("state_delta") or {}):
            number = int_or_none(bag.get("target"))
            if number is not None:
                target = number
    return target


def _effective_submitted(events: list[dict], today: str, ws: dict) -> int:
    numbers = []
    if _state_is_today(ws, today):
        nested = ws.get("state") if isinstance(ws.get("state"), dict) else {}
        for bag in (ws, nested):
            number = int_or_none(bag.get("submitted"))
            if number is not None:
                numbers.append(number)
    numbers.extend(_collect_numbers(events, today, "submitted"))
    ledger = sum(1 for ev in events if ev.get("topic") == "fte.submit" and _event_day(ev) == today)
    numbers.append(ledger)
    return max(numbers) if numbers else 0


def _last_nudge_ts(stall_id: str, owed: dict, events: list[dict]):
    ts = None
    row = (owed.get("owed") or {}).get(stall_id)
    if isinstance(row, dict) and owed_row_active(row):
        ts = row.get("updated_at")
    for ev in events:
        if ev.get("topic") != "chase.owed":
            continue
        refs = ev.get("refs") or {}
        if str(refs.get("stall_id")) != stall_id:
            continue
        if refs.get("status") == "cleared":
            continue
        ev_ts = ev.get("ts")
        if ev_ts and (not ts or str(ev_ts) > str(ts)):
            ts = ev_ts
    return ts


def _stall_row(
    *,
    stall_id: str,
    kind: str,
    source_topic: str,
    owner: str,
    expect: list[str],
    since,
    chase: dict,
    follow: dict,
    now: datetime,
    owed: dict,
    events: list[dict],
    match: dict | None = None,
    detail: dict | None = None,
) -> dict:
    debounce = debounce_minutes(chase, follow)
    age = _age_minutes(now, since)
    overdue = True if age is None else age >= debounce
    last_nudge = _last_nudge_ts(stall_id, owed, events)
    nudge_age = _age_minutes(now, last_nudge) if last_nudge else None
    nudged_recently = nudge_age is not None and nudge_age < debounce
    return {
        "stall_id": stall_id,
        "kind": kind,
        "source_topic": source_topic,
        "owner": owner or follow.get("primary") or "Admin",
        "owed_topic": expect[0] if expect else None,
        "expect": expect,
        "match": match or {},
        "since": since,
        "age_minutes": age,
        "debounce_minutes": debounce,
        "overdue": overdue,
        "nudge_due": bool(overdue and not nudged_recently),
        "last_nudge": last_nudge,
        "detail": detail or {},
    }


def _short_stall(topic: str, meta: dict, chase: dict, events: list[dict], states: dict, follow: dict, now: datetime, owed: dict) -> dict | None:
    today = now.date().isoformat()
    state_name = meta.get("state_file") or "ws"
    ws = states.get(state_name) or {}
    target = _latest_target(events, today, ws if state_name == "ws" else {})
    if state_name != "ws":
        blob = states.get(state_name) or {}
        if _state_is_today(blob, today):
            nested = blob.get("state") if isinstance(blob.get("state"), dict) else {}
            if target is None:
                target = int_or_none(blob.get("target"))
            if target is None:
                target = int_or_none(nested.get("target"))
    if target is None:
        return None
    submitted = _effective_submitted(events, today, ws if state_name == "ws" else {})
    if submitted >= target:
        return None
    clear_refs = chase.get("clear_refs") or {}
    progress_topics = {topic, "fte.submit"}
    progress = [ev for ev in events if ev.get("topic") in progress_topics and _event_day(ev) == today]
    if progress:
        latest = progress[-1]
        if latest.get("topic") == topic and refs_satisfy(latest.get("refs") or {}, clear_refs):
            return None
        since = latest.get("ts")
    else:
        since = ws.get("updated_at") if _state_is_today(ws, today) else None
    if not since:
        return None
    expect = split_expect(chase.get("expect"), "fte.submit")
    return _stall_row(
        stall_id=f"{topic}:{today}",
        kind="submitted_below_target",
        source_topic=topic,
        owner=chase.get("owner") or "",
        expect=expect,
        since=since,
        chase=chase,
        follow=follow,
        now=now,
        owed=owed,
        events=events,
        detail={"submitted": submitted, "target": target, "gap": target - submitted, "date": today},
    )


# --- Derived closes and report suppressions (Jim 2027-01-01 4:12 PM PT, "Yes, all three") ---

WC_VERDICT_TOPICS = ("critic.pass", "critic.pass.outbound", "critic.revise")
WC_OWNERS = {"writing critic", "writing-critic", "writingcritic"}
SUPPRESSIONS_FILE = "report-suppressions.json"


def _is_writing_critic(owner) -> bool:
    return str(owner or "").strip().casefold() in WC_OWNERS


def _pr_id(value) -> str:
    """'owner/repo#N' from a PR URL or 'owner/repo#N'; '' when not a PR."""
    text = str(value or "").strip().rstrip("/")
    if not text:
        return ""
    m = re.search(r"github\.com/([^/]+/[^/]+)/pull/(\d+)", text)
    if m:
        return f"{m.group(1).lower()}#{m.group(2)}"
    m = re.fullmatch(r"([^/\s]+/[^/#\s]+)#(\d+)", text)
    if m:
        return f"{m.group(1).lower()}#{m.group(2)}"
    return ""


def _sha_match(a, b) -> bool:
    a = str(a or "").strip().lower()
    b = str(b or "").strip().lower()
    if len(a) < 7 or len(b) < 7:
        return False
    return a.startswith(b) or b.startswith(a)


def wc_verdict_closes(owed_ev: dict, verdict: dict) -> bool:
    """True when a Writing Critic verdict event answers this Writing Critic work.owed item.

    The verdict must come after the owed item. It matches when its key (or refs.work_id)
    is the work_id, or the key is the work_id plus a suffix such as '-pass'. Otherwise it
    matches when both name the same PR and the same head SHA. A verdict on another head
    of the same PR does not close the item.
    """
    if verdict.get("topic") not in WC_VERDICT_TOPICS:
        return False
    if str(verdict.get("actor") or "").strip().casefold() not in WC_OWNERS:
        return False
    refs = owed_ev.get("refs") or {}
    if not _is_writing_critic(refs.get("owner")):
        return False
    if not event_is_after(verdict, owed_ev):
        return False
    wid = str(refs.get("work_id") or "").strip()
    if not wid:
        return False
    vrefs = verdict.get("refs") or {}
    vkey = str(verdict.get("idempotency_key") or "").strip()
    if vkey == wid or str(vrefs.get("work_id") or "").strip() == wid:
        return True
    if vkey.startswith(wid + "-"):
        return True
    owed_pr = _pr_id(refs.get("pr"))
    v_pr = _pr_id(vrefs.get("pr") or vrefs.get("asset"))
    if owed_pr and owed_pr == v_pr and _sha_match(refs.get("head_sha"), vrefs.get("head_sha")):
        return True
    return False


def wc_verdict_closed_ids(events: list[dict]) -> set[str]:
    """work_ids of Writing Critic work.owed items that a later WC verdict answers.

    Derived only: no event is written or changed. A later work.owed republished under the
    same work_id after that verdict is open again only if no verdict follows it.
    """
    latest: dict[str, dict] = {}
    for ev in events:
        refs = ev.get("refs") or {}
        if ev.get("topic") == "work.owed" and refs.get("work_id") not in (None, ""):
            latest[str(refs["work_id"])] = ev
    verdicts = [ev for ev in events if ev.get("topic") in WC_VERDICT_TOPICS]
    closed: set[str] = set()
    for wid, owed_ev in latest.items():
        if not _is_writing_critic((owed_ev.get("refs") or {}).get("owner")):
            continue
        if any(wc_verdict_closes(owed_ev, v) for v in verdicts):
            closed.add(wid)
    return closed


def load_report_suppressions(root: Path | None = None) -> list[dict]:
    """Entries from catalog/report-suppressions.json, or [] when absent or unreadable."""
    path = (root or bus_root()) / "catalog" / SUPPRESSIONS_FILE
    try:
        data = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError):
        return []
    rows = data.get("suppress") if isinstance(data, dict) else data
    return [r for r in (rows or []) if isinstance(r, dict)]


def stall_suppressed(topic, actor, key, day, suppressions: list[dict]) -> bool:
    """True when a stall row is on the reversible suppression list.

    An entry matches on topic and actor, plus either its listed keys or its month
    (YYYY-MM, compared with the event day). Removing the entry brings the rows back.
    """
    t = str(topic or "")
    a = str(actor or "").strip().casefold()
    k = str(key or "")
    d = str(day or "")
    for row in suppressions or []:
        if str(row.get("topic") or "") != t:
            continue
        if str(row.get("actor") or "").strip().casefold() != a:
            continue
        keys = [str(x) for x in (row.get("keys") or [])]
        if keys and k in keys:
            return True
        month = str(row.get("month") or "")
        if month and d.startswith(month):
            return True
    return False


_WC_CLOSED_CACHE: dict = {}


def _all_wc_verdicts() -> list[dict]:
    """Writing Critic verdicts from the full event log (stall scans only load a lookback window)."""
    events_dir = bus_root() / "events"
    try:
        stamp = tuple(sorted((p.name, p.stat().st_mtime_ns, p.stat().st_size) for p in events_dir.glob("*.jsonl")))
    except OSError:
        return []
    hit = _WC_CLOSED_CACHE.get("verdicts")
    if hit and hit[0] == stamp:
        return hit[1]
    rows = [ev for ev in load_all_event_rows(events_dir) if ev.get("topic") in WC_VERDICT_TOPICS]
    _WC_CLOSED_CACHE["verdicts"] = (stamp, rows)
    return rows


def _wc_closed_for(events: list[dict]) -> set[str]:
    """work_ids closed by a Writing Critic verdict, from `events` plus the full verdict log."""
    pool = list(events)
    seen = {(ev.get("ts"), ev.get("topic"), ev.get("idempotency_key")) for ev in pool}
    for ev in _all_wc_verdicts():
        k = (ev.get("ts"), ev.get("topic"), ev.get("idempotency_key"))
        if k not in seen:
            seen.add(k)
            pool.append(ev)
    # The latest work.owed per work_id must also come from the full log.
    events_dir = bus_root() / "events"
    for ev in load_all_event_rows(events_dir):
        if ev.get("topic") != "work.owed":
            continue
        k = (ev.get("ts"), ev.get("topic"), ev.get("idempotency_key"))
        if k not in seen:
            seen.add(k)
            pool.append(ev)
    return wc_verdict_closed_ids(pool)


def _trigger_cleared(trigger: dict, events: list[dict], chase: dict) -> bool:
    expect = set(split_expect(chase.get("expect"), None))
    match_keys = list(chase.get("match") or [])
    clear_refs = chase.get("clear_refs") or {}
    trigger_refs = trigger.get("refs") or {}
    for ev in events:
        if not event_is_after(ev, trigger):
            continue
        if ev.get("topic") in expect and chase_refs_match(trigger_refs, ev.get("refs") or {}, match_keys):
            return True
        if (
            clear_refs
            and ev.get("topic") == trigger.get("topic")
            and chase_refs_match(trigger_refs, ev.get("refs") or {}, match_keys)
            and refs_satisfy(ev.get("refs") or {}, clear_refs)
        ):
            return True
    return False


def _chase_owner(chase: dict, refs: dict) -> str:
    """Who owes the next step. "refs.<key>" names the owner in the trigger event (work.owed)."""
    owner = chase.get("owner") or ""
    if isinstance(owner, str) and owner.startswith("refs."):
        val = refs.get(owner[5:])
        owner = canonical_name(str(val).strip()) if val not in (None, "") else ""
    return owner


def open_expect_triggers(topic: str, chase: dict, events: list[dict]) -> dict[str, dict]:
    """Return {ident: latest_uncleared_trigger_event} for one expect-style chase rule.

    Shared by _expect_stalls (busctl stall) and bin/graphq.py (stalls) so exclusion
    and clearing policy lives in one place.
    """
    if chase.get("while"):
        return {}
    match_keys = list(chase.get("match") or [])
    expect = split_expect(chase.get("expect"), None)
    if not expect:
        return {}
    open_by_id: dict[str, dict] = {}
    for ev in events:
        if ev.get("topic") != topic:
            continue
        refs = ev.get("refs") or {}
        when_refs = chase.get("when_refs") or {}
        if when_refs and not refs_satisfy(refs, when_refs):
            continue
        # Master CV often lands with lane=fte; still not an application.
        if topic == "critic.pass" and is_master_cv_pass(refs):
            continue
        # 2026-12-17: Jim self-submits and interview folios owe no agent submit.
        if topic == "critic.pass" and non_agent_submit_pass_reason(ev):
            continue
        if _trigger_cleared(ev, events, chase):
            continue
        if (
            topic == "work.owed"
            and _is_writing_critic(refs.get("owner"))
            and str(refs.get("work_id") or "") in _wc_closed_for(events)
        ):
            continue
        ident = ":".join([topic] + [norm(refs.get(key)) for key in match_keys]) if match_keys else f"{topic}:{ev.get('idempotency_key') or ev.get('ts')}"
        prev = open_by_id.get(ident)
        if prev is None or ts_sort_key(ev.get("ts")) >= ts_sort_key(prev.get("ts")):
            open_by_id[ident] = ev
    return open_by_id


def _expect_stalls(topic: str, chase: dict, events: list[dict], follow: dict, now: datetime, owed: dict) -> list[dict]:
    match_keys = list(chase.get("match") or [])
    expect = split_expect(chase.get("expect"), None)
    if not expect:
        return []
    open_by_id = open_expect_triggers(topic, chase, events)
    rows = []
    for ident, ev in open_by_id.items():
        refs = ev.get("refs") or {}
        match = {key: refs.get(key) for key in match_keys if key in refs}
        detail = {key: refs.get(key) for key in ("lane", "packet_path", "company", "role", "asset", "item_id") if refs.get(key) not in (None, "")}
        rows.append(
            _stall_row(
                stall_id=ident,
                kind="expect",
                source_topic=topic,
                owner=_chase_owner(chase, refs),
                expect=expect,
                since=ev.get("ts"),
                chase=chase,
                follow=follow,
                now=now,
                owed=owed,
                events=events,
                match=match,
                detail=detail,
            )
        )
    return rows


def _manual_owed_stalls(owed: dict, events: list[dict], stalls: list[dict], follow: dict, now: datetime) -> list[dict]:
    seen = {row["stall_id"] for row in stalls}
    extra = []
    for stall_id, row in (owed.get("owed") or {}).items():
        if not owed_row_active(row):
            continue
        if stall_id in seen:
            continue
        expect = split_expect(row.get("expect"), row.get("owed_topic"))
        extra.append(
            _stall_row(
                stall_id=str(stall_id),
                kind="owed",
                source_topic="chase.owed",
                owner=row.get("owner") or "",
                expect=expect,
                since=row.get("since") or row.get("updated_at"),
                chase={"debounce_minutes": follow.get("debounce_minutes", 30)},
                follow=follow,
                now=now,
                owed=owed,
                events=events,
                match=row.get("match") or {},
                detail={"owed_topic": row.get("owed_topic")},
            )
        )
    return extra


def _open_parks(parks: dict) -> dict:
    parks_map = parks.get("parks") if isinstance(parks.get("parks"), dict) else {}
    items = []
    for row in parks_map.values():
        if not isinstance(row, dict) or row.get("status") != "open":
            continue
        items.append(
            {
                "company": row.get("company"),
                "role": row.get("role"),
                "source_id": row.get("source_id", row.get("item_id")),
                "reason": row.get("reason"),
                "do_not_reprompt": row.get("do_not_reprompt"),
                "since": row.get("updated_at"),
            }
        )
    items.sort(key=lambda row: str(row.get("since") or ""))
    if parks_map:
        count = len(items)
    else:
        count = int_or_none(parks.get("open_count")) or 0
    return {"count": count, "items": items[:50]}


def detect_stalls(catalog: dict, events: list[dict], states: dict, now: datetime) -> dict:
    follow = catalog.get("follow_through") or {}
    owed = states.get("owed") or {}
    ordered = order_events(events)
    stalls: list[dict] = []
    for topic, meta in (catalog.get("topics") or {}).items():
        chase = meta.get("chase") if isinstance(meta, dict) else None
        if not isinstance(chase, dict):
            continue
        if chase.get("while") == "submitted_below_target":
            row = _short_stall(topic, meta, chase, ordered, states, follow, now, owed)
            if row:
                stalls.append(row)
            continue
        stalls.extend(_expect_stalls(topic, chase, ordered, follow, now, owed))
    stalls.extend(_manual_owed_stalls(owed, ordered, stalls, follow, now))
    suppressions = load_report_suppressions()
    if suppressions:
        stalls = [
            row for row in stalls
            if not stall_suppressed(
                row.get("source_topic"),
                row.get("owner"),
                row.get("stall_id"),
                str(row.get("since") or "")[:10],
                suppressions,
            )
        ]
    stalls.sort(key=lambda row: (not row["nudge_due"], -(row["age_minutes"] or 0), row["stall_id"]))
    debounce = int_or_none(follow.get("debounce_minutes"))
    return {
        "primary": follow.get("primary") or catalog.get("owner") or "Admin",
        "proof": follow.get("proof") or "next bus event",
        "date": now.date().isoformat(),
        "debounce_minutes": debounce if debounce is not None else 30,
        "lookback_days": int_or_none(follow.get("lookback_days")) or 2,
        "nudge_due_count": sum(1 for row in stalls if row["nudge_due"]),
        "stalls": stalls,
        "open_parks": _open_parks(states.get("parks") or {}),
    }


def load_all_event_rows(events_dir: Path) -> list[dict]:
    rows: list[dict] = []
    if not events_dir.exists():
        return rows
    for path in sorted(events_dir.glob("*.jsonl")):
        rows.extend(read_jsonl(path))
    return rows


def merge_work_owed_history(recent: list[dict], events_dir: Path) -> list[dict]:
    """Keep the lookback window for most stalls, but fold work.owed/work.done
    from the full log so open items older than lookback_days still chase.
    """
    seen = {
        (ev.get("ts"), ev.get("topic"), ev.get("idempotency_key"))
        for ev in recent
    }
    merged = list(recent)
    for ev in load_all_event_rows(events_dir):
        if ev.get("topic") not in ("work.owed", "work.done"):
            continue
        key = (ev.get("ts"), ev.get("topic"), ev.get("idempotency_key"))
        if key in seen:
            continue
        seen.add(key)
        merged.append(ev)
    return merged


def sweep_proven_owed(root: Path, events: list[dict] | None = None) -> list[str]:
    """Clear stuck owed.json rows (including nudged) whose proof is already on the bus."""
    path = root / "state" / "owed.json"
    if not path.exists():
        return []
    owed = _read_json(path)
    owed_map = owed.get("owed") if isinstance(owed.get("owed"), dict) else {}
    if not owed_map:
        return []
    if events is None:
        events = order_events(load_all_event_rows(root / "events"))
    else:
        events = order_events(events) if events and "_seq" not in events[0] else events
    cleared: list[str] = []
    for stall_id, row in list(owed_map.items()):
        if not owed_row_active(row):
            owed_map.pop(stall_id, None)
            cleared.append(str(stall_id))
            continue
        for ev in events:
            if proof_clears_owed(row, ev):
                owed_map.pop(stall_id, None)
                cleared.append(str(stall_id))
                break
    if cleared:
        owed["owed"] = owed_map
        owed["open_count"] = sum(1 for row in owed_map.values() if owed_row_active(row))
        owed["updated_at"] = bus_now().isoformat(timespec="seconds")
        path.write_text(json.dumps(owed, indent=2, ensure_ascii=False) + "\n")
    return cleared


def build_stall_report(root: Path | None = None, now: datetime | None = None) -> dict:
    root = root or bus_root()
    now = now or bus_now()
    catalog_path = root / "catalog" / "topics.json"
    catalog = json.loads(catalog_path.read_text()) if catalog_path.exists() else {"topics": {}}
    follow = catalog.get("follow_through") or {}
    lookback = int_or_none(follow.get("lookback_days")) or 2
    events_dir = root / "events"
    events = merge_work_owed_history(load_recent_events(events_dir, now, lookback), events_dir)
    sweep_proven_owed(root, events)
    state_dir = root / "state"
    states = {
        "ws": _read_json(state_dir / "ws.json"),
        "parks": _read_json(state_dir / "parks.json"),
        "owed": _read_json(state_dir / "owed.json"),
    }
    return detect_stalls(catalog, events, states, now)


def is_master_cv_pass(refs: dict) -> bool:
    """Master CV / template critic.pass — not an employment application owed submit."""
    refs = refs or {}
    if norm(str(refs.get("company") or "")) in ("master", "masters"):
        return True
    sid = refs.get("source_id")
    if sid not in (None, "") and "master" in norm(str(sid)):
        return True
    return False


NON_AGENT_SUBMIT_KINDS = ("self_submit", "jim_self_submit", "interview_folio", "interview_prep", "folio")


def non_agent_submit_pass_reason(ev: dict) -> str:
    """Why a lane=fte critic.pass is NOT an agent submit owed fte.submit/fte.park, or ''.

    Jim 2026-12-17 ('Let's do it'). Markers, first match wins:
      1. refs.packet_kind (or refs.pass_kind) in NON_AGENT_SUBMIT_KINDS  <- preferred explicit marker
      2. refs.self_submit true, or refs.submit_by / refs.submitted_by = 'jim'
      3. history patterns (events published before the marker existed):
         - interview folio: 'interview-folio', 'interview folio', 'interview-prep' or 'folio'
           in packet_path, idempotency_key or role
         - Jim self-submit: 'self-submit' / 'self submit' in the note
    """
    refs = ev.get("refs") or {}
    kind = norm(refs.get("packet_kind") or refs.get("pass_kind") or "")
    if kind in NON_AGENT_SUBMIT_KINDS:
        return f"packet_kind={kind}"
    if refs.get("self_submit") in (True, "true", "yes", "True"):
        return "self_submit=true"
    if norm(refs.get("submit_by") or refs.get("submitted_by") or "") in ("jim", "jim coleman"):
        return "submit_by=jim"
    blob = " ".join(str(x) for x in (refs.get("packet_path"), ev.get("idempotency_key"), refs.get("role")) if x).casefold()
    if re.search(r"interview[- _]folio|interview[- _]prep|\bfolio\b", blob):
        return "interview folio (path/key/role pattern)"
    if re.search(r"self[- ]submit", str(ev.get("note") or "").casefold()):
        return "Jim self-submit (note says self-submit)"
    return ""


def is_submit_ready_pass(refs: dict) -> bool:
    """Day-ledger / FTE Apply: employment PASS that may owe fte.submit or fte.park.

    Excludes non-fte lanes and master CV (company=master or source_id containing master).
    """
    refs = refs or {}
    if not values_match(refs.get("lane"), "fte"):
        return False
    if is_master_cv_pass(refs):
        return False
    return True


def short_republish_warning(prior_events: list[dict], refs: dict, delta: dict, debounce_minutes: int, now: datetime) -> dict | None:
    """Block signal when ws.short_of_target repeats inside debounce with same counts.

    publish.py hard-blocks when this returns a dict. One exception: first
    inventory=empty after a non-empty short may publish (clears the stall).
    """
    last = None
    for ev in prior_events:
        if ev.get("topic") == "ws.short_of_target":
            last = ev
    if not last:
        return None
    age = _age_minutes(now, last.get("ts"))
    if age is None or age >= debounce_minutes:
        return None
    last_refs = last.get("refs") or {}
    last_delta = last.get("state_delta") or {}

    def _pick(bag_a, bag_b, field):
        if field in bag_a:
            return bag_a.get(field)
        return bag_b.get(field)

    same_submitted = values_match(
        _pick(delta, refs, "submitted"),
        _pick(last_delta, last_refs, "submitted"),
    )
    same_target = values_match(
        _pick(delta, refs, "target"),
        _pick(last_delta, last_refs, "target"),
    )
    if not (same_submitted and same_target):
        return None
    new_inv = _pick(delta, refs, "inventory")
    if new_inv is None:
        new_inv = refs.get("inventory")
    last_inv = _pick(last_delta, last_refs, "inventory")
    if last_inv is None:
        last_inv = last_refs.get("inventory")
    # Honest empty inventory is chase-clearing progress; allow once through debounce.
    if values_match(new_inv, "empty") and not values_match(last_inv, "empty"):
        return None
    return {
        "debounce": True,
        "blocked": True,
        "debounce_minutes": debounce_minutes,
        "age_minutes": age,
        "last_key": last.get("idempotency_key"),
        "last_ts": last.get("ts"),
        "message": (
            "ws.short_of_target already published inside the debounce window with the same "
            "submitted/target. Hard-blocked. Prefer busctl stall. One publisher for short "
            "(catalog: Admin/day-ledger); do not republish as follow-through."
        ),
    }


def _norm_park_id(raw) -> str:
    s = str(raw or "").strip().lower()
    if ":" in s:
        s = s.split(":")[-1].strip()
    return s


def _same_company(a, b) -> bool:
    a = str(a or "").strip().lower()
    b = str(b or "").strip().lower()
    if not a or not b:
        return False
    return a == b or a.startswith(b) or b.startswith(a)


def autoclose_parks_for_submit(cur: dict, refs: dict, event: dict, key: str, actor: str) -> list[str]:
    """Close open/parked parks that a fresh fte.submit resolves (added 2026-10-20 optimize).

    Match = same company (case-insensitive, prefix ok) AND same source_id after
    stripping an 'ats:' prefix, or one id a prefix of the other (>=8 chars).
    Returns the park ids closed. Never raises on odd rows.
    """
    sid = _norm_park_id(refs.get("source_id"))
    if len(sid) < 4:
        return []
    closed: list[str] = []
    parks_map = cur.get("parks") or {}
    for pid, row in parks_map.items():
        if not isinstance(row, dict) or row.get("status") not in ("open", "parked"):
            continue
        if not _same_company(row.get("company"), refs.get("company")):
            continue
        rid = _norm_park_id(row.get("source_id") if row.get("source_id") not in (None, "") else pid)
        short, long_ = sorted((rid, sid), key=len)
        if rid == sid or (len(short) >= 8 and long_.startswith(short)):
            row.update({
                "status": "closed",
                "reason": "submitted",
                "do_not_reprompt": True,
                "until": None,
                "updated_at": event.get("ts"),
                "key": f"{key}-park-autoclose",
                "actor": f"{actor} (fte.submit autoclose)",
            })
            closed.append(str(pid))
    if closed:
        cur["open_count"] = sum(1 for r in parks_map.values() if isinstance(r, dict) and r.get("status") == "open")
    return closed
