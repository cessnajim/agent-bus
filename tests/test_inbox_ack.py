#!/usr/bin/env python3
"""busctl inbox / ack: per-actor cursor, unseen subscribed events, owed matching."""
from __future__ import annotations
import json, os, shutil, subprocess, sys, tempfile, unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import inbox  # noqa: E402
import chase  # noqa: E402

CAT = json.loads((ROOT / "catalog" / "topics.json").read_text())


class InboxAck(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        shutil.copytree(ROOT / "catalog", self.root / "catalog")
        (self.root / "events").mkdir()
        (self.root / "state").mkdir()
        self.env = {**os.environ, "AGENT_BUS_ROOT": str(self.root), "AGENT_BUS_SKIP_HOOKS": "1"}

    def tearDown(self):
        self.tmp.cleanup()

    def publish(self, *args):
        p = subprocess.run(
            [sys.executable, str(ROOT / "bin" / "publish.py"), *args],
            capture_output=True, text=True, env=self.env, cwd=self.root,
        )
        self.assertEqual(p.returncode, 0, p.stderr + p.stdout)
        return json.loads(p.stdout)

    def busctl(self, *args, check=True):
        p = subprocess.run(
            [sys.executable, str(ROOT / "bin" / "busctl.py"), *args],
            capture_output=True, text=True, env=self.env, cwd=self.root,
        )
        if check:
            self.assertEqual(p.returncode, 0, p.stderr + p.stdout)
            return json.loads(p.stdout)
        return p

    def ack_shown(self, actor):
        got = self.busctl("inbox", "--actor", actor, "--json")
        return self.busctl("ack", "--actor", actor, "--watermark", got["watermark"], "--json")

    def test_inbox_without_cursor_returns_subscribed_events(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "w-1",
                     "--ref", "work_id=w-1", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=file_committed", "--ref", "path=reviews/x.md")
        self.publish("--topic", "fte.submit", "--actor", "Job Search", "--key", "s-1",
                     "--ref", "company=Acme", "--ref", "role=Eng", "--ref", "source_id=1",
                     "--ref", "packet_path=/tmp/p")
        got = self.busctl("inbox", "--actor", "claude-code", "--json")
        self.assertEqual(got["actor"], "Claude Code")
        self.assertIsNone(got["cursor"])
        topics = {e["topic"] for e in got["events"]}
        self.assertIn("work.owed", topics)
        self.assertNotIn("fte.submit", topics)
        self.assertEqual([w["work_id"] for w in got["work_owed"]], ["w-1"])
        self.assertTrue(got["watermark"])
        self.assertNotEqual(got["watermark"], "empty")

    def test_ack_creates_cursor_and_hides_seen_events(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "w-2",
                     "--ref", "work_id=w-2", "--ref", "owner=claude-code", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged", "--ref", "pr=https://github.com/o/r/pull/2")
        first = self.busctl("inbox", "--actor", "Claude Code")
        self.assertEqual(first["counts"]["events"], 1)
        acked = self.busctl("ack", "--actor", "claude-code", "--watermark", first["watermark"], "--json")
        self.assertEqual(acked["status"], "acked")
        self.assertTrue(acked["created"])
        path = self.root / "state" / "cursors" / "claude-code.json"
        self.assertTrue(path.exists())
        stored = json.loads(path.read_text())
        self.assertEqual(stored["actor"], "Claude Code")
        self.assertEqual(stored["last_key"], "w-2")
        second = self.busctl("inbox", "--actor", "claude-code")
        self.assertEqual(second["counts"]["events"], 0)
        # Open owed work stays visible after ack: ack is the event cursor, not a close.
        self.assertEqual([w["work_id"] for w in second["work_owed"]], ["w-2"])

    def test_ack_without_prior_cursor_on_empty_bus(self):
        first = self.busctl("inbox", "--actor", "antigravity")
        self.assertEqual(first["watermark"], "empty")
        acked = self.busctl("ack", "--actor", "antigravity", "--watermark", first["watermark"])
        self.assertEqual(acked["actor"], "Antigravity")
        self.assertTrue((self.root / "state" / "cursors" / "antigravity.json").exists())
        self.assertIsNone(acked["cursor"]["last_key"])

    def test_alias_shares_cursor_with_seat(self):
        self.publish("--topic", "site.pr_opened", "--actor", "Claude Code", "--key", "pr-1",
                     "--ref", "site=example.com", "--ref", "pr=https://github.com/o/r/pull/1")
        self.ack_shown("Claude Code")
        got = self.busctl("inbox", "--actor", "claude-code")
        self.assertEqual(got["counts"]["events"], 0)
        self.assertEqual(got["cursor"]["slug"], "claude-code")

    def test_new_event_after_ack_is_unseen(self):
        self.publish("--topic", "work.done", "--actor", "Claude Code", "--key", "d-1",
                     "--ref", "work_id=old", "--ref", "owner=Claude Code", "--ref", "outcome=done")
        self.ack_shown("claude-code")
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "w-3",
                     "--ref", "work_id=w-3", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=file_committed", "--ref", "path=a.md")
        got = self.busctl("inbox", "--actor", "claude-code")
        self.assertEqual([e["idempotency_key"] for e in got["events"]], ["w-3"])

    def test_work_done_clears_owed_for_that_id_only(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "a",
                     "--ref", "work_id=a", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=file_committed", "--ref", "path=a.md")
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "b",
                     "--ref", "work_id=b", "--ref", "owner=claude-code", "--ref", "repo=o/r",
                     "--ref", "done=file_committed", "--ref", "path=b.md")
        self.publish("--topic", "work.done", "--actor", "Claude Code", "--key", "a-done",
                     "--ref", "work_id=a", "--ref", "owner=Claude Code", "--ref", "outcome=done")
        got = inbox.build_inbox("claude-code", root=self.root)
        self.assertEqual([w["work_id"] for w in got["work_owed"]], ["b"])

    def test_republish_moves_work_off_this_inbox(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "m1",
                     "--ref", "work_id=move", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "m2",
                     "--ref", "work_id=move", "--ref", "owner=North Idaho Labs", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        got = inbox.build_inbox("Claude Code", root=self.root)
        self.assertEqual(got["work_owed"], [])
        other = inbox.build_inbox("North Idaho Labs", root=self.root)
        self.assertEqual([w["work_id"] for w in other["work_owed"]], ["move"])

    def test_other_owners_work_is_not_listed(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "n-1",
                     "--ref", "work_id=n-1", "--ref", "owner=NatureNet", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        got = inbox.build_inbox("claude-code", root=self.root)
        self.assertEqual(got["work_owed"], [])

    def test_chase_owed_from_state_matches_owner_alias(self):
        self.publish("--topic", "chase.owed", "--actor", "Admin", "--key", "c-1",
                     "--ref", "stall_id=s1", "--ref", "owed_topic=work.done",
                     "--ref", "owner=claude-code", "--ref", "status=open")
        got = inbox.build_inbox("Claude Code", root=self.root)
        self.assertEqual([r["stall_id"] for r in got["chase_owed"]], ["s1"])
        self.assertEqual(got["chase_owed"][0]["owner"], "Claude Code")
        other = inbox.build_inbox("Job Search", root=self.root)
        self.assertEqual(other["chase_owed"], [])

    def test_chase_owed_cleared_row_is_omitted(self):
        self.publish("--topic", "chase.owed", "--actor", "Admin", "--key", "c-2",
                     "--ref", "stall_id=s2", "--ref", "owed_topic=work.done",
                     "--ref", "owner=Grok CLI", "--ref", "status=open")
        self.publish("--topic", "chase.owed", "--actor", "Admin", "--key", "c-2-clear",
                     "--ref", "stall_id=s2", "--ref", "owed_topic=work.done",
                     "--ref", "owner=Grok CLI", "--ref", "status=cleared")
        got = inbox.build_inbox("grok-cli", root=self.root)
        self.assertEqual(got["chase_owed"], [])

    def test_ack_explicit_key(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "k1",
                     "--ref", "work_id=k1", "--ref", "owner=Antigravity", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "k2",
                     "--ref", "work_id=k2", "--ref", "owner=Antigravity", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        self.busctl("ack", "--actor", "agy", "--key", "k1", "--topic", "work.owed")
        got = self.busctl("inbox", "--actor", "antigravity")
        self.assertEqual([e["idempotency_key"] for e in got["events"]], ["k2"])

    def test_ack_is_atomic_replace(self):
        first_inbox = self.busctl("inbox", "--actor", "grok-cli")
        self.busctl("ack", "--actor", "grok-cli", "--watermark", first_inbox["watermark"])
        path = self.root / "state" / "cursors" / "grok-cli.json"
        first = path.read_text()
        self.publish("--topic", "work.owed", "--actor", "Grok CLI", "--key", "g1",
                     "--ref", "work_id=g1", "--ref", "owner=Grok CLI", "--ref", "repo=o/r",
                     "--ref", "done=file_committed", "--ref", "path=g.md")
        shown = self.busctl("inbox", "--actor", "Grok CLI")
        self.busctl("ack", "--actor", "Grok CLI", "--watermark", shown["watermark"])
        second = json.loads(path.read_text())
        self.assertEqual(second["last_key"], "g1")
        self.assertNotEqual(first, path.read_text())
        leftovers = list((self.root / "state" / "cursors").glob("*.tmp"))
        self.assertEqual(leftovers, [])

    def test_gitignore_covers_cursors(self):
        gi = (ROOT / ".gitignore").read_text()
        self.assertIn("state/", gi)

    def test_grok_cli_inbox_sees_own_subscription_not_grok_bot_only_topics(self):
        self.publish("--topic", "jim.ask", "--actor", "Grok Bot", "--key", "ask-1",
                     "--ref", "ask_id=a1", "--ref", "owner=Admin", "--ref", "deadline=2026-12-22")
        got = inbox.build_inbox("grok-cli", root=self.root)
        self.assertNotIn("jim.ask", got["subscribed_topics"])
        self.assertEqual(got["events"], [])


if __name__ == "__main__":
    unittest.main()
