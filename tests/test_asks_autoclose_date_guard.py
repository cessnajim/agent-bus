#!/usr/bin/env python3
"""Regression: an outcome earlier than an ask's filing time must not close that ask."""
from __future__ import annotations
import copy
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import asks_autoclose as ac  # noqa: E402


def ev(ts, refs, key="k", topic="work.done"):
    return {"topic": topic, "ts": ts, "idempotency_key": key, "actor": "t", "refs": refs, "note": ""}


class AsksAutocloseDateGuard(unittest.TestCase):
    def setUp(self):
        self.ask = {
            "id": "ask-pcc-v142-release-20270101",
            "ts": "2027-01-01T13:44:27-08:00",
            "created": "2027-01-01T13:44:27-08:00",
            "status": "open",
            "context": "https://github.com/northidaholabs/pointcloudcraft/pull/126",
        }
        self.pr = {"outcome": "done", "repo": "northidaholabs/pointcloudcraft", "pr": "https://github.com/northidaholabs/pointcloudcraft/pull/126"}

    def keys(self, rows, events):
        return [p["bus_key"] for p in ac.plan(rows, events)]

    def test_earlier_outcome_does_not_close_pr_match(self):
        old = ev("2027-01-01T13:42:48-08:00", {"outcome": "done", "pr": "https://github.com/northidaholabs/pointcloudcraft/pull/126"})
        self.assertEqual(ac.plan([self.ask], [old]), [])

    def test_earlier_outcome_does_not_close_linked_ask(self):
        old = ev("2027-01-01T13:42:48-08:00", {"outcome": "done", "ask_id": self.ask["id"]})
        self.assertEqual(ac.plan([self.ask], [old]), [])

    def test_equal_and_later_outcomes_close(self):
        for ts in ("2027-01-01T13:44:27-08:00", "2027-01-01T14:00:00-08:00"):
            with self.subTest(ts=ts):
                self.assertEqual(self.keys([self.ask], [ev(ts, self.pr, "current")]), ["current"])

    def test_skips_earlier_outcome_and_uses_later_one(self):
        old = ev("2027-01-01T13:42:48-08:00", self.pr, "old")
        new = ev("2027-01-01T14:00:00-08:00", self.pr, "new", topic="site.deployed")
        self.assertEqual(self.keys([self.ask], [old, new]), ["new"])

    def test_created_takes_precedence_and_ts_is_fallback(self):
        reopened = {"id": self.ask["id"], "ts": "2027-01-01T17:28:32-08:00", "status": "open"}
        middle = ev("2027-01-01T14:00:00-08:00", self.pr, "middle")
        old = ev("2027-01-01T13:42:48-08:00", self.pr, "old")
        self.assertEqual(self.keys([self.ask, reopened], [old]), [])
        self.assertEqual(self.keys([self.ask, reopened], [middle]), ["middle"])
        no_created = copy.deepcopy(self.ask)
        del no_created["created"]
        self.assertEqual(self.keys([no_created], [old]), [])
        self.assertEqual(self.keys([no_created], [middle]), ["middle"])

    def test_compares_across_timezones(self):
        old = ev("2027-01-01T21:42:48Z", self.pr, "old")
        new = ev("2027-01-01T21:45:00Z", self.pr, "new")
        self.assertEqual(self.keys([self.ask], [old]), [])
        self.assertEqual(self.keys([self.ask], [new]), ["new"])

    def test_missing_timestamps_keep_previous_behavior(self):
        no_time = copy.deepcopy(self.ask)
        del no_time["created"]
        del no_time["ts"]
        self.assertEqual(self.keys([no_time], [ev("2027-01-01T13:42:48-08:00", self.pr)]), ["k"])
        self.assertEqual(self.keys([self.ask], [ev("", self.pr)]), ["k"])


if __name__ == "__main__":
    unittest.main()
