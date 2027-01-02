#!/usr/bin/env python3
"""Derived close of Writing Critic work.owed items, and reversible stall suppressions.

Jim 2027-01-01 4:12 PM PT, "Yes, all three" (ask-admin-three-simplifications-20270101):
auto-close Writing Critic owed items when its verdict lands; hide Social Media's November
stall entries from the silent, stalled and owed reports. Nothing rewrites event history.
"""
from __future__ import annotations
import json, os, sys, tempfile, unittest
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import chase  # noqa: E402
import inbox  # noqa: E402

CAT = json.loads((ROOT / "catalog" / "topics.json").read_text())


def setUpModule():
    """The stall scan also reads Writing Critic verdicts from the full event log under
    AGENT_BUS_ROOT. Point it at an empty folder so the live bus cannot close a test item."""
    global _PREV_ROOT
    _PREV_ROOT = os.environ.get("AGENT_BUS_ROOT")
    os.environ["AGENT_BUS_ROOT"] = tempfile.mkdtemp(prefix="wc-verdict-test-")


def tearDownModule():
    if _PREV_ROOT is None:
        os.environ.pop("AGENT_BUS_ROOT", None)
    else:
        os.environ["AGENT_BUS_ROOT"] = _PREV_ROOT
NOW = datetime(2027, 1, 1, 16, 0, tzinfo=chase.BUS_TZ)
PR = "https://github.com/cessnajim/northidaholabs/pull/542"


def ev(topic, hours_ago, key, actor="Antigravity", **refs):
    ts = (NOW - timedelta(hours=hours_ago)).isoformat(timespec="seconds")
    return {"topic": topic, "ts": ts, "idempotency_key": key, "actor": actor, "refs": refs, "state_delta": {}}


def wc_owed(hours_ago, wid, **more):
    return ev("work.owed", hours_ago, wid, work_id=wid, owner="Writing Critic", repo="cessnajim/northidaholabs",
              done="file_committed", **more)


def verdict(topic, hours_ago, key, **refs):
    return ev(topic, hours_ago, key, actor="Writing Critic", lane="nil", **refs)


def stalled_ids(events):
    report = chase.detect_stalls(CAT, events, {"ws": {}, "parks": {}, "owed": {}}, NOW)
    return {s["stall_id"] for s in report["stalls"] if s["source_topic"] == "work.owed"}


def inbox_ids(events, actor="Writing Critic"):
    return {r["work_id"] for r in inbox.open_work_owed(chase.order_events(events), actor, CAT)}


class VerdictClose(unittest.TestCase):
    def test_pass_with_same_key_closes_without_work_done(self):
        events = [wc_owed(30, "nil-pr542-wc-r0", pr=PR), verdict("critic.pass.outbound", 29, "nil-pr542-wc-r0", asset=PR)]
        self.assertNotIn("work.owed:nil-pr542-wc-r0", stalled_ids(events))
        self.assertNotIn("nil-pr542-wc-r0", inbox_ids(events))

    def test_revise_and_fail_close_too(self):
        for extra in ({}, {"verdict": "FAIL"}):
            events = [wc_owed(30, "nil-pr542-wc-r0", pr=PR),
                      verdict("critic.revise", 29, "nil-pr542-wc-r0", owner="Antigravity", packet_path="p", fail_tags="voice", **extra)]
            self.assertNotIn("nil-pr542-wc-r0", inbox_ids(events), extra)

    def test_verdict_key_with_suffix_closes(self):
        events = [wc_owed(30, "nil-pr515-wc-r1", pr=PR), verdict("critic.pass.outbound", 29, "nil-pr515-wc-r1-pass", asset=PR)]
        self.assertNotIn("nil-pr515-wc-r1", inbox_ids(events))

    def test_same_pr_and_same_head_closes_when_keys_differ(self):
        events = [wc_owed(30, "pcc-pr120-wc-r2", pr=PR, head_sha="ef5d288b"),
                  verdict("critic.pass.outbound", 29, "pcc-pr120-wc-r1", asset=PR, head_sha="ef5d288b")]
        self.assertNotIn("pcc-pr120-wc-r2", inbox_ids(events))

    def test_same_pr_other_head_stays_open(self):
        events = [wc_owed(30, "nil-pr542-wc-r1", pr=PR, head_sha="e83a2014"),
                  verdict("critic.revise", 29, "nil-pr542-wc-r0", asset=PR, head_sha="d8664027", owner="Antigravity", packet_path="p", fail_tags="x")]
        self.assertIn("nil-pr542-wc-r1", inbox_ids(events))
        self.assertIn("work.owed:nil-pr542-wc-r1", stalled_ids(events))

    def test_verdict_before_the_request_does_not_close(self):
        events = [verdict("critic.pass.outbound", 31, "nil-pr542-wc-r0", asset=PR),
                  wc_owed(30, "nil-pr542-wc-r0", pr=PR)]
        self.assertIn("nil-pr542-wc-r0", inbox_ids(events))

    def test_other_owners_are_not_closed_by_a_verdict(self):
        owed = ev("work.owed", 30, "nil-build", work_id="nil-build", owner="North Idaho Labs", repo="o/r", done="pr_merged", pr=PR)
        events = [owed, verdict("critic.pass.outbound", 29, "nil-build", asset=PR)]
        self.assertIn("nil-build", inbox_ids(events, "North Idaho Labs"))

    def test_no_verdict_stays_open(self):
        self.assertIn("nil-pr542-wc-r0", inbox_ids([wc_owed(30, "nil-pr542-wc-r0", pr=PR)]))

    def test_events_are_not_modified(self):
        events = [wc_owed(30, "nil-pr542-wc-r0", pr=PR), verdict("critic.pass.outbound", 29, "nil-pr542-wc-r0", asset=PR)]
        before = json.dumps(events, sort_keys=True)
        inbox_ids(events)
        stalled_ids(events)
        self.assertEqual(before, json.dumps(events, sort_keys=True))


class Suppressions(unittest.TestCase):
    ROWS = [{"topic": "social.post", "actor": "Social Media", "keys": ["reel-nov"]}]

    def test_listed_key_is_suppressed(self):
        self.assertTrue(chase.stall_suppressed("social.post", "Social Media", "reel-nov", "2026-11-07", self.ROWS))

    def test_other_key_month_or_actor_is_not(self):
        self.assertFalse(chase.stall_suppressed("social.post", "Social Media", "reel-oct", "2026-10-25", self.ROWS))
        self.assertFalse(chase.stall_suppressed("social.post", "Content Studio", "reel-nov", "2026-11-07", self.ROWS))
        self.assertFalse(chase.stall_suppressed("work.owed", "Social Media", "reel-nov", "2026-11-07", self.ROWS))

    def test_month_entry_matches_that_month_only(self):
        rows = [{"topic": "social.post", "actor": "Social Media", "month": "2026-11"}]
        self.assertTrue(chase.stall_suppressed("social.post", "Social Media", "x", "2026-11-30", rows))
        self.assertFalse(chase.stall_suppressed("social.post", "Social Media", "x", "2026-12-01", rows))

    def test_repo_list_covers_november_social_stalls_and_cites_jim(self):
        rows = chase.load_report_suppressions(ROOT)
        entry = [r for r in rows if r.get("topic") == "social.post" and r.get("actor") == "Social Media"]
        self.assertEqual(len(entry), 1)
        self.assertEqual(entry[0]["jim_quote"], "Yes, all three")
        self.assertEqual(entry[0]["date"], "2027-01-01")
        self.assertEqual(len(entry[0]["keys"]), 13)
        self.assertTrue(all("2026-11" in k for k in entry[0]["keys"]))
        self.assertNotIn("month", entry[0])

    def test_missing_file_means_no_suppressions(self):
        self.assertEqual(chase.load_report_suppressions(Path("/nonexistent-bus-root")), [])


if __name__ == "__main__":
    unittest.main()
