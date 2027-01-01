#!/usr/bin/env python3
"""Grok CLI seat: external CLI actor, pull-only, no Grok Bot agent id, never must_act."""
from __future__ import annotations
import json, sys, unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import buscov  # noqa: E402
import chase  # noqa: E402

CAT = json.loads((ROOT / "catalog" / "topics.json").read_text())
T = CAT["topics"]
NAME = "Grok CLI"


class GrokCliSeat(unittest.TestCase):
    def test_registered(self):
        self.assertIn(NAME, CAT["agents"])
        self.assertIn(NAME, CAT["coverage"]["agents"])
        self.assertEqual(CAT["external_actors"]["actors"]["grok-cli"]["seat"], NAME)

    def test_publishes_and_pulls_site_and_work_topics(self):
        for topic in ("site.deployed", "site.pr_opened", "work.owed", "work.done"):
            self.assertIn(NAME, T[topic]["publishers"], topic)
            self.assertIn(NAME, T[topic]["subscribers"], topic)

    def test_publishes_nothing_else(self):
        allowed = {"site.deployed", "site.pr_opened", "work.owed", "work.done", "agent.assist", "jim.answer"}
        for topic, meta in T.items():
            if topic not in allowed:
                self.assertNotIn(NAME, meta.get("publishers", []), topic)

    def test_never_must_act(self):
        for topic, meta in T.items():
            self.assertNotIn(NAME, meta.get("must_act", []), topic)
            for rule in meta.get("must_act_rules", []) or []:
                self.assertNotIn(NAME, rule.get("must_act", []), topic)
                if NAME in json.dumps(rule.get("when_refs", {})):
                    self.assertEqual(rule.get("must_act"), [], topic)

    def test_on_request_so_never_flagged_silent(self):
        self.assertTrue(CAT["coverage"]["agents"][NAME].get("on_request"))

    def test_aliases_resolve(self):
        for alias in ("grok-cli", "grok cli", "Grok CLI"):
            self.assertEqual(buscov.canonical_actor(alias, CAT), NAME, alias)
            self.assertEqual(chase.canonical_name(alias, CAT), NAME, alias)

    def test_not_confused_with_grok_bot(self):
        self.assertEqual(chase.canonical_name("Grok Bot", CAT), "Grok Bot")
        self.assertEqual(chase.canonical_name("larry", CAT), "Grok Bot")
        self.assertNotEqual(CAT["agents"]["Grok Bot"], CAT["agents"][NAME])
        self.assertTrue(str(CAT["agents"]["Grok Bot"]).count("-") == 4)

    def test_existing_cli_seats_unchanged(self):
        for seat in ("Claude Code", "Antigravity"):
            for topic in ("site.deployed", "site.pr_opened", "work.owed", "work.done"):
                self.assertIn(seat, T[topic]["publishers"], (seat, topic))


if __name__ == "__main__":
    unittest.main()
