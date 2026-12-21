#!/usr/bin/env python3
"""External-actor schema: claude-code, antigravity, grok-cli."""
from __future__ import annotations
import json, sys, unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import catalog_check  # noqa: E402
import chase  # noqa: E402
import buscov  # noqa: E402

CAT = json.loads((ROOT / "catalog" / "topics.json").read_text())
SCHEMA = json.loads((ROOT / "schema" / "external-actors.schema.json").read_text())
SLUGS = ("claude-code", "antigravity", "grok-cli")


class ExternalActorSchema(unittest.TestCase):
    def test_schema_file_requires_pull_only_fields(self):
        props = SCHEMA["properties"]["actors"]["additionalProperties"]
        for key in ("seat", "kind", "pull_only", "never_dm", "grok_bot_agent_id", "silent_exempt", "aliases"):
            self.assertIn(key, props["required"], key)
        self.assertEqual(props["properties"]["grok_bot_agent_id"]["type"], "null")
        self.assertEqual(props["properties"]["pull_only"]["const"], True)

    def test_live_catalog_passes_validator(self):
        self.assertEqual(catalog_check.findings(CAT), [])

    def test_three_cli_actors_present(self):
        actors = CAT["external_actors"]["actors"]
        for slug in SLUGS:
            self.assertIn(slug, actors)
            meta = actors[slug]
            self.assertEqual(meta["kind"], "cli")
            self.assertTrue(meta["pull_only"])
            self.assertTrue(meta["never_dm"])
            self.assertTrue(meta["silent_exempt"])
            self.assertIsNone(meta["grok_bot_agent_id"])

    def test_aliases_do_not_split_seats(self):
        self.assertEqual(chase.canonical_name("claude-code", CAT), "Claude Code")
        self.assertEqual(chase.canonical_name("Claude Code", CAT), "Claude Code")
        self.assertEqual(chase.canonical_name("antigravity", CAT), "Antigravity")
        self.assertEqual(chase.canonical_name("grok-cli", CAT), "Grok CLI")
        self.assertEqual(buscov.canonical_actor("claude-code", CAT), "Claude Code")

    def test_no_uuid_agent_id(self):
        for slug, meta in CAT["external_actors"]["actors"].items():
            aid = CAT["agents"][meta["seat"]]
            self.assertFalse(catalog_check.UUID_RE.match(str(aid)), slug)

    def test_coverage_on_request(self):
        for meta in CAT["external_actors"]["actors"].values():
            cfg = CAT["coverage"]["agents"][meta["seat"]]
            self.assertTrue(cfg.get("on_request"), meta["seat"])

    def test_chase_owed_does_not_dm_cli_owner(self):
        meta = CAT["topics"]["chase.owed"]
        for owner in ("Claude Code", "claude-code", "Antigravity", "Grok CLI", "grok-cli"):
            told = chase.resolve_must_act(meta, {"owner": owner}, "Admin", CAT)
            self.assertNotIn("Claude Code", told, owner)
            self.assertNotIn("Antigravity", told, owner)
            self.assertNotIn("Grok CLI", told, owner)
            self.assertIn("Job Search", told, owner)

    def test_silent_flags_skip_cli_seats(self):
        from datetime import datetime
        now = datetime(2026, 12, 21, 12, 0, tzinfo=chase.BUS_TZ)
        rows = {r["agent"]: r for r in buscov.agent_rows(CAT, [], now, 3)}
        for seat in ("Claude Code", "Antigravity", "Grok CLI"):
            self.assertEqual(rows[seat]["status"], "ON_REQUEST", seat)

    def test_validator_catches_a_dm_id(self):
        bad = json.loads(json.dumps(CAT))
        bad["external_actors"]["actors"]["claude-code"]["grok_bot_agent_id"] = "bedb13fb-aecb-4e5a-840d-523a921d977a"
        found = catalog_check.findings(bad)
        self.assertTrue(any("grok_bot_agent_id" in f for f in found), found)


if __name__ == "__main__":
    unittest.main()
