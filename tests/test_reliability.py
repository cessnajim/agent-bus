#!/usr/bin/env python3
"""Post-PR #10 reliability: watermarked ack, owed snapshot, chase window, catalog refs."""
from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import chase  # noqa: E402
import inbox  # noqa: E402

CAT = json.loads((ROOT / "catalog" / "topics.json").read_text())
SHA = "a" * 40


class Reliability(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        shutil.copytree(ROOT / "catalog", self.root / "catalog")
        (self.root / "events").mkdir()
        (self.root / "state").mkdir()
        self.env = {**os.environ, "AGENT_BUS_ROOT": str(self.root), "AGENT_BUS_SKIP_HOOKS": "1"}

    def tearDown(self):
        self.tmp.cleanup()

    def publish(self, *args, check=True):
        p = subprocess.run(
            [sys.executable, str(ROOT / "bin" / "publish.py"), *args],
            capture_output=True, text=True, env=self.env, cwd=self.root,
        )
        if check:
            self.assertEqual(p.returncode, 0, p.stderr + p.stdout)
            return json.loads(p.stdout)
        return p

    def busctl(self, *args, check=True):
        p = subprocess.run(
            [sys.executable, str(ROOT / "bin" / "busctl.py"), *args],
            capture_output=True, text=True, env=self.env, cwd=self.root,
        )
        if check:
            self.assertEqual(p.returncode, 0, p.stderr + p.stdout)
            return json.loads(p.stdout)
        return p

    def write_event(self, day: str, event: dict) -> None:
        path = self.root / "events" / f"{day}.jsonl"
        with path.open("a") as fh:
            fh.write(json.dumps(event) + "\n")

    def test_bare_ack_is_refused(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "w-bare",
                     "--ref", "work_id=w-bare", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        p = self.busctl("ack", "--actor", "claude-code", check=False)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("watermark", p.stderr)
        self.assertFalse((self.root / "state" / "cursors" / "claude-code.json").exists())

    def test_ack_watermark_does_not_skip_later_event(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "seen",
                     "--ref", "work_id=seen", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        shown = self.busctl("inbox", "--actor", "claude-code")
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "later",
                     "--ref", "work_id=later", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        self.busctl("ack", "--actor", "claude-code", "--watermark", shown["watermark"])
        after = self.busctl("inbox", "--actor", "claude-code")
        self.assertEqual([e["idempotency_key"] for e in after["events"]], ["later"])

    def test_inbox_ack_reads_and_acks_shown_watermark(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "ia-1",
                     "--ref", "work_id=ia-1", "--ref", "owner=Grok CLI", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        got = self.busctl("inbox", "--actor", "grok-cli", "--ack")
        self.assertEqual(got["acked"]["status"], "acked")
        self.assertEqual(got["acked"]["cursor"]["last_key"], "ia-1")
        again = self.busctl("inbox", "--actor", "grok-cli")
        self.assertEqual(again["counts"]["events"], 0)

    def test_monotonic_cursor_refuses_backwards_move(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "m1",
                     "--ref", "work_id=m1", "--ref", "owner=Antigravity", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        first = self.busctl("inbox", "--actor", "antigravity")
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "m2",
                     "--ref", "work_id=m2", "--ref", "owner=Antigravity", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        second = self.busctl("inbox", "--actor", "antigravity")
        self.busctl("ack", "--actor", "antigravity", "--watermark", second["watermark"])
        p = self.busctl("ack", "--actor", "antigravity", "--watermark", first["watermark"], check=False)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("backwards", p.stderr)
        stored = json.loads((self.root / "state" / "cursors" / "antigravity.json").read_text())
        self.assertEqual(stored["last_key"], "m2")
        forced = self.busctl("ack", "--actor", "antigravity", "--watermark", first["watermark"], "--force")
        self.assertEqual(forced["cursor"]["last_key"], "m1")

    def test_cursor_permissions_are_0755_and_0644(self):
        shown = self.busctl("inbox", "--actor", "claude-code")
        self.busctl("ack", "--actor", "claude-code", "--watermark", shown["watermark"])
        directory = self.root / "state" / "cursors"
        path = directory / "claude-code.json"
        self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o755)
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o644)

    def test_first_run_bounds_old_history(self):
        old = chase.bus_now() - timedelta(days=10)
        self.write_event(old.date().isoformat(), {
            "topic": "work.owed",
            "ts": old.isoformat(timespec="seconds"),
            "idempotency_key": "old-w",
            "actor": "Grok Bot",
            "refs": {"work_id": "old-w", "owner": "Claude Code", "repo": "o/r", "done": "pr_merged"},
            "state_delta": {},
        })
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "new-w",
                     "--ref", "work_id=new-w", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        got = self.busctl("inbox", "--actor", "claude-code")
        keys = [e["idempotency_key"] for e in got["events"]]
        self.assertIn("new-w", keys)
        self.assertNotIn("old-w", keys)
        self.assertGreaterEqual(got["window"]["skipped_before_window"], 1)
        full = self.busctl("inbox", "--actor", "claude-code", "--all")
        self.assertIn("old-w", [e["idempotency_key"] for e in full["events"]])

    def test_json_key_order_puts_owed_before_events(self):
        self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "ord-1",
                     "--ref", "work_id=ord-1", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                     "--ref", "done=pr_merged")
        raw = subprocess.run(
            [sys.executable, str(ROOT / "bin" / "busctl.py"), "inbox", "--actor", "claude-code", "--json"],
            capture_output=True, text=True, env=self.env, cwd=self.root, check=True,
        ).stdout
        events_at = raw.index('"events": [')
        self.assertLess(raw.index('"counts"'), events_at)
        self.assertLess(raw.index('"work_owed"'), events_at)
        self.assertLess(raw.index('"chase_owed"'), events_at)

    def test_nudged_rows_are_owed_and_proof_clears_them(self):
        self.publish("--topic", "chase.owed", "--actor", "Admin", "--key", "nudge-1",
                     "--ref", "stall_id=n1", "--ref", "owed_topic=work.done",
                     "--ref", "owner=Claude Code", "--ref", "status=nudged",
                     "--ref", "work_id=n1")
        got = inbox.build_inbox("Claude Code", root=self.root, catalog=CAT)
        self.assertEqual([r["stall_id"] for r in got["chase_owed"]], ["n1"])
        self.assertEqual(got["chase_owed"][0]["status"], "nudged")
        proof = self.publish("--topic", "work.done", "--actor", "Claude Code", "--key", "n1-done",
                             "--ref", "work_id=n1", "--ref", "owner=Claude Code", "--ref", "outcome=done")
        self.assertEqual(proof.get("chase_cleared"), ["n1"])
        owed = json.loads((self.root / "state" / "owed.json").read_text())
        self.assertNotIn("n1", owed.get("owed") or {})
        after = inbox.build_inbox("Claude Code", root=self.root, catalog=CAT)
        self.assertEqual(after["chase_owed"], [])

    def test_empty_owed_map_does_not_resurrect_cleared_rows(self):
        self.publish("--topic", "chase.owed", "--actor", "Admin", "--key", "c-open",
                     "--ref", "stall_id=gone", "--ref", "owed_topic=work.done",
                     "--ref", "owner=Grok CLI", "--ref", "status=open")
        (self.root / "state" / "owed.json").write_text("{}\n")
        got = inbox.build_inbox("grok-cli", root=self.root, catalog=CAT)
        self.assertEqual(got["chase_owed"], [])
        (self.root / "state" / "owed.json").unlink()
        folded = inbox.build_inbox("grok-cli", root=self.root, catalog=CAT)
        self.assertEqual([r["stall_id"] for r in folded["chase_owed"]], ["gone"])

    def test_unknown_actor_exits_nonzero(self):
        p = self.busctl("inbox", "--actor", "not-a-seat", check=False)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("unknown actor", p.stderr)
        self.assertFalse((self.root / "state" / "cursors" / "not-a-seat.json").exists())
        ack = self.busctl("ack", "--actor", "not-a-seat", "--watermark", "empty", check=False)
        self.assertNotEqual(ack.returncode, 0)
        self.assertFalse((self.root / "state" / "cursors" / "not-a-seat.json").exists())

    def test_publish_stamps_ts_inside_lock(self):
        src = (ROOT / "bin" / "publish.py").read_text()
        lock_at = src.index("fcntl.LOCK_EX")
        stamp_at = src.index('event["ts"] = now.isoformat')
        self.assertGreater(stamp_at, lock_at)
        first = self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "ts-1",
                             "--ref", "work_id=ts-1", "--ref", "owner=Admin", "--ref", "repo=o/r",
                             "--ref", "done=pr_merged")
        second = self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", "ts-2",
                              "--ref", "work_id=ts-2", "--ref", "owner=Admin", "--ref", "repo=o/r",
                              "--ref", "done=pr_merged")
        self.assertLessEqual(first["event"]["ts"], second["event"]["ts"])

    def test_stall_keeps_old_open_work_owed(self):
        old = datetime.now(chase.BUS_TZ) - timedelta(days=5)
        self.write_event(old.date().isoformat(), {
            "topic": "work.owed",
            "ts": old.isoformat(timespec="seconds"),
            "idempotency_key": "aged-w",
            "actor": "Grok Bot",
            "refs": {"work_id": "aged-w", "owner": "North Idaho Labs", "repo": "o/r", "done": "pr_merged"},
            "state_delta": {},
        })
        report = chase.build_stall_report(self.root)
        ids = [row["match"].get("work_id") for row in report["stalls"] if row.get("source_topic") == "work.owed"]
        self.assertIn("aged-w", ids)

    def test_work_done_outcome_must_be_done_or_dropped(self):
        bad = self.publish("--topic", "work.done", "--actor", "Claude Code", "--key", "bad-out",
                           "--ref", "work_id=x", "--ref", "owner=Claude Code", "--ref", "outcome=finished",
                           check=False)
        self.assertNotEqual(bad.returncode, 0)
        self.assertIn("invalid outcome", bad.stderr)
        ok = self.publish("--topic", "work.done", "--actor", "Claude Code", "--key", "ok-out",
                          "--ref", "work_id=x", "--ref", "owner=Claude Code", "--ref", "outcome=dropped",
                          "--ref", "reason=no longer needed")
        self.assertEqual(ok["event"]["refs"]["outcome"], "dropped")

    def test_optional_ask_id_is_accepted(self):
        deployed = self.publish(
            "--topic", "site.deployed", "--actor", "North Idaho Labs", "--key", "dep-ask",
            "--ref", "site=example.com", "--ref", "repo=o/r", f"--ref", f"commit={SHA}",
            "--ref", "pr=https://github.com/o/r/pull/1", "--ref", "live_url=https://example.com/",
            "--ref", "ask_id=latah-dispatch-pr13-merge-2026-12-15",
        )
        self.assertEqual(deployed["event"]["refs"]["ask_id"], "latah-dispatch-pr13-merge-2026-12-15")
        done = self.publish(
            "--topic", "work.done", "--actor", "Claude Code", "--key", "done-ask",
            "--ref", "work_id=ask-w", "--ref", "owner=Claude Code", "--ref", "outcome=done",
            "--ref", "ask_id=thumb-bandit-reconsent-2026-12-14",
        )
        self.assertEqual(done["event"]["refs"]["ask_id"], "thumb-bandit-reconsent-2026-12-14")
        self.assertIn("ask_id", CAT["topics"]["site.deployed"]["optional_refs"])
        self.assertEqual(CAT["topics"]["work.done"]["ref_enums"]["outcome"], ["done", "dropped"])

    def test_limit_and_compact(self):
        for i in range(3):
            self.publish("--topic", "work.owed", "--actor", "Grok Bot", "--key", f"lim-{i}",
                         "--ref", f"work_id=lim-{i}", "--ref", "owner=Claude Code", "--ref", "repo=o/r",
                         "--ref", "done=pr_merged")
        got = self.busctl("inbox", "--actor", "claude-code", "--limit", "1", "--compact")
        self.assertEqual(got["counts"]["events"], 1)
        self.assertEqual(got["window"]["truncated"], 2)
        self.assertNotIn("refs", got["events"][0])
        self.busctl("ack", "--actor", "claude-code", "--watermark", got["watermark"])
        rest = self.busctl("inbox", "--actor", "claude-code")
        self.assertEqual(rest["counts"]["events"], 2)


if __name__ == "__main__":
    unittest.main()
