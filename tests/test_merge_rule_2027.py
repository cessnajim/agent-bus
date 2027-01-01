import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class MergeRule2027(unittest.TestCase):
    def setUp(self):
        self.catalog = json.loads((ROOT / "catalog/topics.json").read_text())

    def test_new_rule_and_source(self):
        rule = self.catalog["rules"]["admin_merge"]
        for text in ("2027-01-01", "Yes, with those exceptions",
                     "jim-answer-2027-01-01-merge-approval-dropped",
                     "tests and CI pass", "Writing Critic", "exact head SHA",
                     "--match-head-commit", "merged-then-deploy", "daily digest",
                     "releases and package publishes", "price or license changes",
                     "public posts", "data deletion", "AWS or secrets changes"):
            self.assertIn(text, rule)
        old = self.catalog["rules"]["admin_merge_superseded"]
        self.assertIn("2026-11-25", old)
        self.assertIn("superseded", old)

    def test_catalog_has_no_per_pr_approval(self):
        text = json.dumps(self.catalog).lower()
        for phrase in ("jim merges", "awaiting jim's merge decision", "queued to jim through larry"):
            self.assertNotIn(phrase, text)

    def test_recorded_decision_matches(self):
        events = ROOT / "events" / "2027-01-01.jsonl"
        if not events.exists():
            self.skipTest("live events unavailable")
        hits = [json.loads(l) for l in events.read_text().splitlines() if l.strip()
                and "jim-answer-2027-01-01-merge-approval-dropped" in l]
        self.assertTrue(hits)
        self.assertEqual(hits[0]["topic"], "jim.answer")
        self.assertEqual(hits[0]["refs"]["quote"], "Yes, with those exceptions")
