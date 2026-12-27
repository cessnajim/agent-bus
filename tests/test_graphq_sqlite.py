"""Deterministic unit and integration tests for the in-memory SQLite agent graph."""
from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
BIN_DIR = REPO_ROOT / "bin"
for p in (str(BIN_DIR), str(REPO_ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)

import buscov  # noqa: E402
import chase  # noqa: E402
import graphq  # noqa: E402
from graph import load_bus  # noqa: E402

# Fixed reference clock: 2026-12-27T17:00:00Z (9:00 AM PST)
NOW_EPOCH = 1798390800.0


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n")


@pytest.fixture()
def sample_bus(tmp_path: Path):
    """Build a self-contained mini bus + catalog + asks snapshot covering all 20 queries."""
    catalog = {
        "version": 8,
        "agents": {
            "Admin": "fa50d9b1-127a-404a-81d2-7bf61b49e1fe",
            "Job Search": "a8926586-fbf3-4d6c-8f0a-790e65ead1bd",
            "Writing Critic": "80f6148a-faf0-4d35-96b5-d9047389209a",
            "Consulting": "dd0ab463-c048-4751-87c7-68b6f041d6d9",
            "Books": "books-id",
            "Markets": "markets-id",
            "Travel & Personal": "travel-id",
        },
        "external_actors": {
            "actors": {
                "claude-code": {
                    "seat": "Claude Code",
                    "aliases": ["claude", "cc"],
                    "silent_exempt": True,
                    "pull_only": True,
                    "never_dm": True,
                }
            }
        },
        "coverage": {
            "actor_aliases": {
                "FTE Apply": "Job Search",
                "Sales": "OAWJ Shop",
            },
            "system_actors": ["bus-watchdog"],
            "agents": {
                "Admin": {"silent_days": 7},
                "Job Search": {"silent_days": 2, "weekdays_only": True},
                "Writing Critic": {"silent_days": 3},
                "Consulting": {"silent_days": 5, "opportunity_driven": True, "quiet_ok": "Deal events are not liveness"},
                "Books": {"silent_days": 3},
                "Markets": {"silent_days": 3, "exempt": True, "quiet_ok": "Research only"},
                "Travel & Personal": {"silent_days": 14, "on_request": True},
            },
        },
        "topics": {
            "critic.pass": {
                "description": "Writing Critic PASS",
                "publishers": ["Writing Critic"],
                "subscribers": ["Job Search", "Admin"],
                "must_act": ["Job Search"],
                "chase": {
                    "owner": "Job Search",
                    "expect": ["fte.submit", "fte.park"],
                    "match": ["company", "role"],
                    "when_refs": {"lane": "fte"},
                },
            },
            "critic.pass.outbound": {
                "description": "Outbound Critic PASS",
                "publishers": ["Writing Critic"],
                "subscribers": ["Admin"],
            },
            "fte.submit": {
                "description": "FTE submit",
                "publishers": ["Job Search", "Admin"],
                "subscribers": ["Admin"],
            },
            "fte.reject": {
                "description": "FTE reject",
                "publishers": ["Admin", "Job Search"],
                "subscribers": ["Job Search"],
            },
            "fte.park": {
                "description": "FTE park",
                "publishers": ["Job Search"],
                "subscribers": ["Admin"],
            },
            "expense.logged": {
                "description": "Business expense",
                "publishers": ["Admin"],
                "subscribers": ["Admin"],
            },
            "books.draft_ready": {
                "description": "Unused topic for publisher_gaps",
                "publishers": ["Books"],
                "subscribers": ["Admin"],
            },
            "bus.test": {
                "description": "Test topic",
                "publishers": ["Admin"],
                "subscribers": ["Admin"],
            },
        },
    }
    (tmp_path / "catalog").mkdir(parents=True)
    (tmp_path / "catalog" / "topics.json").write_text(json.dumps(catalog, indent=2))

    # Events spanning Dec 10 - Dec 27, 2026
    events_dec10 = [
        # 1. Submitted & rejected VP AI role at Acme (two critic passes -> critic_rework)
        {
            "topic": "critic.pass",
            "ts": "2026-12-10T10:00:00-08:00",
            "idempotency_key": "acme-vp-r0",
            "actor": "Writing Critic",
            "refs": {"company": "Acme Corp", "role": "VP of AI Engineering", "source_id": "gh-123456", "lane": "fte"},
            "note": "r0 PASS",
        },
        {
            "topic": "critic.pass",
            "ts": "2026-12-10T12:00:00-08:00",
            "idempotency_key": "acme-vp-r1",
            "actor": "Writing Critic",
            "refs": {"company": "Acme Corp", "role": "VP of AI Engineering", "source_id": "123456", "lane": "fte"},
            "note": "r1 PASS",
        },
        {
            "topic": "fte.submit",
            "ts": "2026-12-10T15:00:00-08:00",
            "idempotency_key": "acme-vp-sub",
            "actor": "FTE Apply",  # old alias -> Job Search
            "refs": {
                "company": "Acme Corp",
                "role": "VP of AI Engineering",
                "source_id": "li-123456",
                "ats": "Greenhouse",
                "cv_variant": "ai_exec_v2",
                "submitted_on": "2026-12-10",
            },
        },
        # 2. Parked then submitted Director Cloud role at Beta
        {
            "topic": "fte.park",
            "ts": "2026-12-10T16:00:00-08:00",
            "idempotency_key": "beta-park",
            "actor": "Job Search",
            "refs": {"company": "Beta Cloud", "role": "Director of Platform Engineering", "source_id": "998877", "status": "open", "reason": "workday_create_account"},
        },
        # 3. Unsubmitted FTE critic.pass (stalled > 48h, should appear in stalls & critic_pass_not_submitted)
        {
            "topic": "critic.pass",
            "ts": "2026-12-10T17:00:00-08:00",
            "idempotency_key": "gamma-pass",
            "actor": "Writing Critic",
            "refs": {"company": "Gamma Tech", "role": "Senior Director Engineering", "source_id": "554433", "lane": "fte"},
            "note": "PASS r0",
        },
        # 4. Jim self-submit critic.pass (must be EXCLUDED by chase.non_agent_submit_pass_reason)
        {
            "topic": "critic.pass",
            "ts": "2026-12-10T18:00:00-08:00",
            "idempotency_key": "delta-self",
            "actor": "Writing Critic",
            "refs": {"company": "Delta Inc", "role": "Head of Data", "source_id": "667788", "lane": "fte"},
            "note": "r0 PASS; Jim self-submit on portal",
        },
        # 5. Interview folio critic.pass (must be EXCLUDED by chase.non_agent_submit_pass_reason)
        {
            "topic": "critic.pass",
            "ts": "2026-12-10T19:00:00-08:00",
            "idempotency_key": "eps-folio",
            "actor": "Writing Critic",
            "refs": {"company": "Epsilon", "role": "Interview Folio R123", "source_id": "778899", "lane": "fte"},
            "note": "PASS folio",
        },
        # 6. Master CV pass (must be EXCLUDED by chase.is_master_cv_pass)
        {
            "topic": "critic.pass",
            "ts": "2026-12-10T20:00:00-08:00",
            "idempotency_key": "master-cv",
            "actor": "Writing Critic",
            "refs": {"company": "master", "role": "Master CV", "lane": "fte"},
        },
        # 7. Test event (must be excluded from real counts)
        {
            "topic": "bus.test",
            "ts": "2026-12-10T21:00:00-08:00",
            "idempotency_key": "test-1",
            "actor": "Admin",
            "refs": {"test": True},
        },
    ]

    events_dec20 = [
        # Reject Acme after 10 days
        {
            "topic": "fte.reject",
            "ts": "2026-12-20T15:00:00-08:00",
            "idempotency_key": "acme-vp-rej",
            "actor": "Admin",
            "refs": {"company": "Acme Corp", "role": "VP of AI Engineering", "source_id": "123456", "reject_type": "generic_form_letter"},
        },
        # Submit Beta after park
        {
            "topic": "fte.submit",
            "ts": "2026-12-20T16:00:00-08:00",
            "idempotency_key": "beta-sub",
            "actor": "Job Search",
            "refs": {"company": "Beta Cloud", "role": "Director of Platform Engineering", "source_id": "998877", "ats": "workday"},
        },
        # Open park (stalled > 48h)
        {
            "topic": "fte.park",
            "ts": "2026-12-20T17:00:00-08:00",
            "idempotency_key": "zeta-park",
            "actor": "Job Search",
            "refs": {"company": "Zeta Systems", "role": "Engineering Manager", "source_id": "112233", "status": "open", "reason": "posting_closed"},
        },
        # Expense logged
        {
            "topic": "expense.logged",
            "ts": "2026-12-20T18:00:00-08:00",
            "idempotency_key": "exp-aws-1",
            "actor": "Admin",
            "refs": {"amount": "42.50", "vendor": "AWS", "entity": "North Idaho Labs", "status": "paid", "occurred_at": "2026-12-20"},
        },
        # Consulting old event (>5d ago, opportunity_driven -> NOT flagged)
        {
            "topic": "critic.pass.outbound",
            "ts": "2026-12-20T19:00:00-08:00",
            "idempotency_key": "cons-out",
            "actor": "Consulting",
            "refs": {"asset": "catalant-pitch-1", "lane": "catalant"},
        },
    ]

    events_dec26 = [
        # Recent Admin & Job Search & Writing Critic events so they are not silent
        {
            "topic": "fte.submit",
            "ts": "2026-12-26T10:00:00-08:00",
            "idempotency_key": "omega-sub",
            "actor": "Job Search",
            "refs": {"company": "Omega AI", "role": "CTO", "source_id": "a1b2c3d4-e5f6-4789-abcd-0123456789ab", "ats": "WORKDAY"},
        },
        {
            "topic": "expense.logged",
            "ts": "2026-12-26T11:00:00-08:00",
            "idempotency_key": "exp-aws-2",
            "actor": "Admin",
            "refs": {"amount": "17.50", "vendor": "AWS", "entity": "North Idaho Labs", "status": "paid", "occurred_at": "2026-12-26"},
        },
        {
            "topic": "critic.pass.outbound",
            "ts": "2026-12-26T12:00:00-08:00",
            "idempotency_key": "wc-out",
            "actor": "Writing Critic",
            "refs": {"asset": "newsletter-1", "lane": "social"},
        },
    ]

    _write_jsonl(tmp_path / "events" / "2026-12-10.jsonl", events_dec10)
    _write_jsonl(tmp_path / "events" / "2026-12-20.jsonl", events_dec20)
    _write_jsonl(tmp_path / "events" / "2026-12-26.jsonl", events_dec26)

    asks_path = tmp_path / "jim-asks-queue.jsonl"
    _write_jsonl(
        asks_path,
        [
            {"id": "ask-1", "ts": "2026-12-24T09:00:00-08:00", "agent": "Admin", "status": "open", "urgent": True, "ask": "Merge PR #42?"},
            {"id": "ask-2", "ts": "2026-12-25T09:00:00-08:00", "from": "FTE Apply", "status": "closed", "ask": "Already answered"},
        ],
    )
    return tmp_path, asks_path


def test_normalization_helpers():
    aliases = {"FTE Apply": "Job Search"}
    catalog = {"external_actors": {"actors": {"claude-code": {"seat": "Claude Code", "aliases": ["cc"]}}}}
    assert load_bus.canon_actor(aliases, "fte-apply", catalog) == "Job Search"
    assert load_bus.canon_actor(aliases, "cc", catalog) == "Claude Code"
    assert load_bus.canon_actor(aliases, "claude-code", catalog) == "Claude Code"

    assert load_bus.norm_sid("gh-5465434008") == "5465434008"
    assert load_bus.norm_sid("li-5465434008") == "5465434008"
    assert load_bus.norm_sid("ashby:a1b2c3d4-e5f6-4789-abcd-0123456789ab") == "a1b2c3d4-e5f6-4789-abcd-0123456789ab"
    assert load_bus.norm_sid("jazzhr-Az20LeguBK") == "jazzhr-az20legubk"

    assert load_bus.is_master({"company": "master"}) is True
    assert load_bus.is_master({"company": "Acme", "source_id": "master-cv"}) is True
    assert load_bus.is_master({"company": "Acme", "lane": "fte"}) is False

    assert load_bus.clean_agents(["Admin (day-ledger)", "refs.owner", "Job Search"]) == ["Admin", "Job Search"]


def test_all_20_named_queries(sample_bus):
    root, asks_path = sample_bus
    qs = graphq.parse_queries()
    assert len(qs) == 20

    def run(name, params=None):
        return graphq.execute_query(name, params=params, bus_root=root, asks_path=asks_path, now_epoch=NOW_EPOCH)

    # 1. conversion_by_role
    roles = {r["level"]: r for r in run("conversion_by_role")}
    assert roles["VP"] == {"level": "VP", "applied": 1, "rejected": 1, "open_no_answer": 0, "reject_pct": 100.0}
    assert roles["Director"]["applied"] == 1
    assert roles["C-level"]["applied"] == 1

    # 2. conversion_by_focus
    focus = {r["focus"]: r for r in run("conversion_by_focus")}
    assert focus["AI/ML"]["applied"] == 1
    assert focus["Platform/Cloud"]["applied"] == 1
    assert focus["General engineering"]["applied"] == 1

    # 3. conversion_by_company
    cos = run("conversion_by_company", {"limit": 2})
    assert len(cos) == 2
    assert {r["company"] for r in run("conversion_by_company")} == {"Acme Corp", "Beta Cloud", "Omega AI"}

    # 4. conversion_by_cv
    cvs = {r["cv_variant"]: r for r in run("conversion_by_cv")}
    assert cvs["ai_exec_v2"]["applied"] == 1
    assert cvs["(not logged)"]["applied"] == 2

    # 5. conversion_by_ats (case-insensitive grouping: workday + WORKDAY -> 2)
    ats = {r["ats"]: r for r in run("conversion_by_ats")}
    assert ats["workday"]["applied"] == 2
    assert ats["greenhouse"] == {"ats": "greenhouse", "applied": 1, "rejected": 1}

    # 6. reject_reasons
    rej = run("reject_reasons")
    assert rej == [{"reject_type": "generic_form_letter", "n": 1, "avg_days_to_reject": 10.0}]

    # 7. park_reasons
    pr = {r["reason"]: r for r in run("park_reasons")}
    assert pr["workday_create_account"] == {"reason": "workday_create_account", "applications": 1, "later_submitted": 1}
    assert pr["posting_closed"] == {"reason": "posting_closed", "applications": 1, "later_submitted": 0}

    # 8. critic_by_lane
    cbl = run("critic_by_lane")
    assert any(r["lane"] == "fte" and r["passes"] >= 1 for r in cbl)
    assert all(isinstance(r["iso_week"], int) for r in cbl)

    # 9. critic_rework (Acme Corp had 2 critic passes)
    cr = run("critic_rework")
    assert len(cr) == 1
    assert cr[0]["company"] == "Acme Corp" and cr[0]["passes"] == 2

    # 10. critic_pass_not_submitted (dedup with chase.py: Gamma Tech only; excludes master, self-submit, folio)
    cpns = run("critic_pass_not_submitted")
    assert len(cpns) == 1
    assert cpns[0]["company"] == "Gamma Tech"
    assert cpns[0]["days_since_pass"] == 16

    # 11. critic_to_submit_hours (Acme: 12:00 -> 15:00 = 3.0 hours)
    ctsh = run("critic_to_submit_hours")
    assert ctsh == [{"company": "Acme Corp", "hours_pass_to_submit": 3.0}]

    # 12. stalls (dedup with chase.py: Gamma Tech critic.pass + Zeta Systems open fte.park; excludes self-submit & folio)
    st = run("stalls", {"hours": 48, "limit": 10})
    st_subjects = {(r["topic"], r["subject"]) for r in st}
    assert ("critic.pass", "Gamma Tech") in st_subjects
    assert ("fte.park", "Zeta Systems") in st_subjects
    assert ("critic.pass", "Delta Inc") not in st_subjects
    assert ("critic.pass", "Epsilon") not in st_subjects
    assert ("critic.pass", "master") not in st_subjects

    # 13. asks_waiting_on_jim
    asks = run("asks_waiting_on_jim")
    assert len(asks) == 1
    assert asks[0]["agent"] == "Admin" and asks[0]["urgent"] is True and asks[0]["days_waiting"] == 3

    # 14. agents_silent (dedup with buscov.py: Books flagged NEVER; Consulting opportunity_driven NOT flagged; Markets exempt NOT flagged)
    silent = {r["agent"]: r for r in run("agents_silent")}
    assert silent["Books"]["flagged"] is True
    assert silent["Consulting"]["flagged"] is False and silent["Consulting"]["opportunity_driven"] is True
    assert silent["Markets"]["flagged"] is False
    assert silent["Travel & Personal"]["flagged"] is False
    assert silent["Admin"]["flagged"] is False
    # Override --param days=1
    silent_1 = {r["agent"]: r for r in run("agents_silent", {"days": 1})}
    assert silent_1["Admin"]["allowed_days"] == 1

    # 15. topic_coverage
    tc = {r["topic"]: r for r in run("topic_coverage")}
    assert tc["bus.test"]["events"] == 0  # test events excluded
    assert tc["bus.test"]["in_catalog"] is True
    assert isinstance(tc["fte.submit"]["publishers"], list)
    assert "Job Search" in tc["fte.submit"]["publishers"]

    # 16. publisher_gaps (Books never published books.draft_ready; Admin excluded)
    pg = {r["agent"]: r["never_published"] for r in run("publisher_gaps")}
    assert "Admin" not in pg
    assert pg["Books"] == ["books.draft_ready"]

    # 17. handoffs (Writing Critic -> Job Search on Acme; Job Search -> Admin on Acme)
    ho = run("handoffs")
    pairs = {(r["from_agent"], r["from_topic"], r["to_agent"], r["to_topic"]): r for r in ho}
    assert pairs[("Writing Critic", "critic.pass", "Job Search", "fte.submit")]["avg_hours"] == 3.0
    assert pairs[("Job Search", "fte.submit", "Admin", "fte.reject")]["avg_hours"] == 240.0

    # 18. daily_submits
    ds = run("daily_submits", {"days": 14})
    assert [r["day"] for r in ds] == ["2026-12-26", "2026-12-20"]

    # 19. expenses_by_vendor
    exp = run("expenses_by_vendor")
    assert exp == [{"entity": "North Idaho Labs", "vendor": "AWS", "receipts": 2, "total": 60.0}]

    # 20. graph_counts
    gc = {r["label"]: r["n"] for r in run("graph_counts")}
    assert gc["Event"] == 17
    assert gc["Application"] == 4
    assert gc["Expense"] == 2
    assert gc["Ask"] == 2


def test_cli_list_sql_readonly_and_cypher_error(sample_bus):
    root, asks_path = sample_bus
    script = str(REPO_ROOT / "bin" / "graphq.py")

    # list
    p = subprocess.run([script, "list"], capture_output=True, text=True, check=True)
    assert len([l for l in p.stdout.splitlines() if l.strip()]) == 20

    # ad-hoc --sql
    p = subprocess.run(
        [script, "--sql", "SELECT count(*) AS jobs FROM subjects WHERE label='Job'", "--json", "--bus-root", str(root), "--asks", str(asks_path)],
        capture_output=True, text=True, check=True,
    )
    assert json.loads(p.stdout)[0]["jobs"] >= 5

    # read-only enforcement on --sql
    with pytest.raises(sqlite3.DatabaseError):
        graphq.execute_query(sql="DELETE FROM events", bus_root=root, asks_path=asks_path)

    # --cypher returns clear retirement error
    p = subprocess.run([script, "--cypher", "MATCH (n) RETURN n"], capture_output=True, text=True)
    assert p.returncode != 0
    assert "retired" in p.stderr.lower() and "--sql" in p.stderr

    # unknown query returns non-zero
    p = subprocess.run([script, "does_not_exist"], capture_output=True, text=True)
    assert p.returncode != 0
    assert "unknown query" in p.stderr.lower()


def test_critic_r1_regressions_and_policy_parity(sample_bus):
    """Regression tests for P1 findings + direct policy parity with buscov.py and chase.py."""
    import datetime as dt

    root, asks_path = sample_bus

    cat_p = root / "catalog" / "topics.json"
    cat = json.loads(cat_p.read_text())
    cat["topics"]["ws.short_of_target"] = {
        "description": "WS short",
        "publishers": ["Admin"],
        "subscribers": ["Job Search"],
        "chase": {
            "owner": "Job Search",
            "expect": ["fte.submit"],
            "while": "submitted_below_target",
        },
    }
    cat["topics"]["work.owed"] = {
        "description": "Work owed",
        "publishers": ["Admin"],
        "subscribers": ["Admin"],
        "chase": {
            "owner": "refs.owner",
            "expect": ["work.done"],
            "match": ["work_id"],
        },
    }
    cat_p.write_text(json.dumps(cat, indent=2))

    extra_events = [
        {
            "topic": "ws.short_of_target",
            "ts": "2026-12-10T22:00:00-08:00",
            "idempotency_key": "ws-short-1",
            "actor": "Admin",
            "refs": {"submitted": 1, "target": 5},
        },
        {
            "topic": "critic.pass",
            "ts": "2026-12-11T10:00:00-08:00",
            "idempotency_key": "gamma-pass-r1",
            "actor": "Writing Critic",
            "refs": {"company": "Gamma Tech", "role": "Senior Director Engineering", "source_id": "554433", "lane": "fte"},
            "note": "PASS r1",
        },
        {
            "topic": "work.owed",
            "ts": "2026-12-11T11:00:00-08:00",
            "idempotency_key": "owed-1-a",
            "actor": "Admin",
            "refs": {"work_id": "deploy-foo", "owner": "Admin", "path": "foo.md"},
        },
        {
            "topic": "work.owed",
            "ts": "2026-12-12T11:00:00-08:00",
            "idempotency_key": "owed-1-b",
            "actor": "Admin",
            "refs": {"work_id": "deploy-foo", "owner": "Admin", "path": "foo.md"},
        },
        {
            "topic": "fte.submit",
            "ts": "2026-12-11T12:00:00-08:00",
            "idempotency_key": "acme-vp-sub-2",
            "actor": "Job Search",
            "refs": {"company": "Acme Corp", "role": "VP of AI Engineering", "source_id": "123456", "ats": "Greenhouse", "cv_variant": "ai_exec_v3"},
        },
        {
            "topic": "critic.pass.outbound",
            "ts": "2026-12-25T10:00:00-08:00",
            "idempotency_key": "cons-recent",
            "actor": "Consulting",
            "refs": {"asset": "catalant-pitch-2", "lane": "catalant"},
        },
    ]
    _write_jsonl(root / "events" / "2026-12-11.jsonl", extra_events)

    # 1. stalls: no ws.short_of_target, Gamma Tech collapsed to 1 row, work.owed deploy-foo collapsed to 1 row
    st = graphq.execute_query("stalls", params={"hours": 48, "limit": 25}, bus_root=root, asks_path=asks_path, now_epoch=NOW_EPOCH)
    assert all(r["topic"] != "ws.short_of_target" for r in st)
    gamma_rows = [r for r in st if r["topic"] == "critic.pass" and r["subject"] == "Gamma Tech"]
    assert len(gamma_rows) == 1
    owed_rows = [r for r in st if r["topic"] == "work.owed" and r["subject"] == "deploy-foo"]
    assert len(owed_rows) == 1

    # 2. Direct parity with chase.detect_stalls for expect-style topics
    now_dt = dt.datetime.fromtimestamp(NOW_EPOCH, tz=chase.BUS_TZ)
    all_raw = chase.load_all_event_rows(root / "events")
    chase_rep = chase.detect_stalls(cat, all_raw, {"ws": {}, "parks": {}, "owed": {}}, now_dt)
    chase_expect_subjects = {
        (row["source_topic"], str((row.get("match") or {}).get("company") or (row.get("match") or {}).get("work_id") or ""))
        for row in chase_rep["stalls"]
        if row["kind"] == "expect"
    }
    graphq_expect_subjects = {
        (r["topic"], r["subject"])
        for r in st
        if r["topic"] in ("critic.pass", "work.owed")
    }
    assert graphq_expect_subjects == chase_expect_subjects

    # 3. agents_silent --param days=1 must NEVER flag opportunity_driven Consulting even when Consulting is OK at catalog threshold
    silent_1 = {r["agent"]: r for r in graphq.execute_query("agents_silent", params={"days": 1}, bus_root=root, asks_path=asks_path, now_epoch=NOW_EPOCH)}
    assert silent_1["Consulting"]["flagged"] is False
    assert silent_1["Consulting"]["opportunity_driven"] is True

    # 4. Direct parity with buscov.agent_rows at default threshold (days=0)
    silent_0 = graphq.execute_query("agents_silent", bus_root=root, asks_path=asks_path, now_epoch=NOW_EPOCH)
    cov_rows = buscov.agent_rows(cat, all_raw, now_dt, days=3, liveness=buscov.context_log_liveness(cat, root))
    assert {r["agent"] for r in silent_0 if r["flagged"]} == {r["agent"] for r in cov_rows if r["status"] in ("SILENT", "NEVER")}

    # 5. conversion_by_cv groups by cv.name (both variants shown separately)
    cvs = {r["cv_variant"]: r for r in graphq.execute_query("conversion_by_cv", bus_root=root, asks_path=asks_path, now_epoch=NOW_EPOCH)}
    assert cvs["ai_exec_v2"]["applied"] == 1
    assert cvs["ai_exec_v3"]["applied"] == 1

    # 6. Read-only --sql blocks ATTACH as well as DELETE
    with pytest.raises(sqlite3.DatabaseError):
        graphq.execute_query(sql="ATTACH DATABASE ':memory:' AS aux", bus_root=root, asks_path=asks_path)
