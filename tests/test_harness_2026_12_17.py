#!/usr/bin/env python3
"""Jim 2026-12-17 ('Let's do it'): stall matcher, opportunity-driven liveness, jim-asks auto-close."""
from __future__ import annotations
import json, sys, tempfile, unittest
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import chase, buscov, asks_autoclose as ac  # noqa: E402

CAT = json.loads((ROOT / "catalog" / "topics.json").read_text())


def ev(topic, ts, refs, key="k", note=""):
    return {"topic": topic, "ts": ts, "idempotency_key": key, "actor": "t", "refs": refs, "note": note}


def critic_stalls(events):
    now = datetime(2026, 12, 17, 3, 0, tzinfo=chase.BUS_TZ)
    rep = chase.detect_stalls(CAT, events, {}, now)
    return [s["stall_id"] for s in rep["stalls"] if s["source_topic"] == "critic.pass"]


class StallMatcher(unittest.TestCase):
    def test_canonical_source_id(self):
        c = chase.canonical_source_id
        self.assertEqual(c("zoho-403102000053608395"), c(403102000053608395))
        self.assertEqual(c("gh-8981993002"), c(8981993002))
        self.assertEqual(c("workday-4040154"), c(4040154))
        self.assertEqual(c("ukg-VPAID001615"), c("VPAID001615"))
        self.assertEqual(c("jazzhr-Az20LeguBK"), c("az20legubk"))
        self.assertEqual(c("R0006075"), "r0006075")
        self.assertNotEqual(c("gh-111111"), c("gh-222222"))

    def test_ziply_prefix_and_box_vs_fedora_path(self):
        self.assertEqual(critic_stalls([
            ev("critic.pass", "2026-12-14T11:02:37-08:00", {"lane": "fte", "company": "Ziply", "role": "Director, Platforms",
               "source_id": 403102000053608395, "packet_path": "/workspace/ws-apply-2026-12-14/packets/ziply-dir-platforms-403102000053608395/"}),
            ev("fte.submit", "2026-12-14T11:07:47-08:00", {"company": "Ziply Fiber", "role": "Director, Platforms",
               "source_id": "zoho-403102000053608395", "packet_path": "/home/jim/Projects/GeneralEmployment/applications/ws-apply-2026-12-14/packets/ziply-dir-platforms-403102000053608395/"}),
        ]), [])

    def test_agilent_park_with_prefix_and_role_punctuation(self):
        self.assertEqual(critic_stalls([
            ev("critic.pass", "2026-12-14T11:02:37-08:00", {"lane": "fte", "company": "Agilent", "role": "Director SW R&D Modernization", "source_id": 4040154}),
            ev("fte.park", "2026-12-15T10:15:26-08:00", {"company": "Agilent", "role": "Director, Software R&D & Modernization", "source_id": "workday-4040154", "status": "closed"}),
        ]), [])

    def test_disco_role_trailing_us(self):
        self.assertEqual(critic_stalls([
            ev("critic.pass", "2026-12-14T11:11:33-08:00", {"lane": "fte", "company": "DISCO", "role": "Head of AI Engineering", "source_id": 8981993002}),
            ev("fte.submit", "2026-12-14T16:10:52-08:00", {"company": "DISCO", "role": "Head of AI Engineering - US", "source_id": "gh-8981993002"}),
        ]), [])

    def test_different_job_still_stalls(self):
        self.assertEqual(len(critic_stalls([
            ev("critic.pass", "2026-12-14T11:02:37-08:00", {"lane": "fte", "company": "Acme", "role": "Director A", "source_id": 111111,
               "packet_path": "/workspace/ws-apply-2026-12-14/packets/acme-a-111111/"}),
            ev("fte.submit", "2026-12-14T12:00:00-08:00", {"company": "Acme", "role": "Director B", "source_id": "gh-222222",
               "packet_path": "/home/jim/Projects/GeneralEmployment/applications/ws-apply-2026-12-14/packets/acme-b-222222/"}),
        ])), 1)

    def test_workwave_self_submit_and_cerence_folio_ignored(self):
        self.assertEqual(critic_stalls([
            ev("critic.pass", "2026-12-16T16:37:23-08:00", {"lane": "fte", "company": "WorkWave", "role": "VP Engineering, Innovation Portfolio", "source_id": "lever-566ccba0"},
               note="apply cleared by Jim's own word (self-submit on Lever)"),
            ev("critic.pass", "2026-12-13T11:34:55-08:00", {"lane": "fte", "company": "Cerence", "role": "interview folio R0006075", "source_id": "R0006075",
               "packet_path": "/workspace/interview-prep/cerence-R0006075/FOLIO-sabo-1213.diff"}),
            ev("critic.pass", "2026-12-16T10:00:00-08:00", {"lane": "fte", "company": "Foo", "role": "VP", "packet_kind": "self_submit"}),
        ]), [])


class OpportunityDriven(unittest.TestCase):
    def rows(self, logdir=None):
        import os
        now = datetime(2026, 12, 17, 3, 0, tzinfo=chase.BUS_TZ)
        old = os.environ.get("AGENT_BUS_LIVENESS_DIR")
        os.environ["AGENT_BUS_LIVENESS_DIR"] = str(logdir) if logdir else "/nonexistent-liveness"
        try:
            with tempfile.TemporaryDirectory() as bus_dir:
                bus_root = Path(bus_dir)
                (bus_root / "catalog").mkdir()
                (bus_root / "catalog" / "topics.json").write_text(
                    (ROOT / "catalog" / "topics.json").read_text(encoding="utf-8"),
                    encoding="utf-8",
                )
                (bus_root / "events").mkdir()
                rep = buscov.build_report(bus_root, now=now)
        finally:
            if old is None:
                os.environ.pop("AGENT_BUS_LIVENESS_DIR", None)
            else:
                os.environ["AGENT_BUS_LIVENESS_DIR"] = old
        return {r["agent"]: r for r in rep["agents"]}, rep

    def test_consulting_not_flagged_without_logs(self):
        rows, rep = self.rows()
        self.assertEqual(rows["Consulting"]["status"], "OPPORTUNITY_QUIET")
        self.assertNotIn("Consulting", [r["agent"] for r in rep["silent"]])

    def test_consulting_live_from_context_log(self):
        with tempfile.TemporaryDirectory() as d:
            Path(d, "2026-12-16.md").write_text("- 7:11 PM PT, Consulting: consulting inbox watch ran; nothing new.\n- 7:12 PM PT, Larry: Consulting silent on bus.\n")
            rows, _ = self.rows(d)
        self.assertEqual(rows["Consulting"]["status"], "LIVE_NO_DEALS")
        self.assertEqual(rows["Consulting"]["liveness_date"], "2026-12-16")

    def test_existing_exemptions_kept(self):
        rows, rep = self.rows()
        for a in ("Travel & Personal", "North Idaho Labs", "NatureNet"):
            self.assertEqual(rows[a]["status"], "ON_REQUEST", a)
        for a in ("Markets", "moms health"):
            self.assertEqual(rows[a]["status"], "EXEMPT", a)


class AsksAutoclose(unittest.TestCase):
    LATAH_OPEN = {"id": "latah-dispatch-pr13-merge-2026-12-15", "status": "open",
                  "ask": "Merge Latah Dispatch PR #13 (search descriptions)?",
                  "context": "https://github.com/cessnajim/latah-dispatch/pull/13 head e970"}
    DEPLOY = ev("site.deployed", "2026-12-15T13:27:24-08:00", {"repo": "cessnajim/latah-dispatch", "pr": "https://github.com/cessnajim/latah-dispatch/pull/13"},
                key="latah-dispatch-pr13-4456cbd-2026-12-15")

    def test_latah_13_matches(self):
        plans = ac.plan([self.LATAH_OPEN], [self.DEPLOY])
        self.assertEqual([p["id"] for p in plans], ["latah-dispatch-pr13-merge-2026-12-15"])

    def test_key_rows_and_linked_ask_id(self):
        row = {"key": "thumb-bandit-reconsent-2026-12-14", "status": "open", "ask": "Re-consent"}
        e = ev("work.done", "2026-12-16T10:00:00-08:00", {"ask_id": "thumb-bandit-reconsent-2026-12-14", "outcome": "done"})
        plans = ac.plan([row], [e])
        self.assertEqual(plans[0]["idfield"], "key")

    def test_no_outcome_no_close_and_other_repo_same_number(self):
        other = ev("site.deployed", "2026-12-15T13:27:24-08:00", {"repo": "cessnajim/northidaholabs", "pr": "https://github.com/cessnajim/northidaholabs/pull/13"})
        opened = ev("site.pr_opened", "2026-12-15T13:00:00-08:00", {"repo": "cessnajim/latah-dispatch", "pr": 13})
        self.assertEqual(ac.plan([self.LATAH_OPEN], [other, opened]), [])

    def test_closed_rows_stay_and_append_only(self):
        with tempfile.TemporaryDirectory() as d:
            q = Path(d, "queue.jsonl")
            closed = {"id": self.LATAH_OPEN["id"], "status": "closed: merged", "closed_by": "Larry"}
            q.write_text(json.dumps(self.LATAH_OPEN) + "\n" + json.dumps(closed) + "\n")
            before = q.read_text()
            self.assertEqual(ac.plan(ac.read_queue(q), [self.DEPLOY]), [])
            self.assertEqual(q.read_text(), before)
            q.write_text(json.dumps(self.LATAH_OPEN) + "\n")
            plans = ac.plan(ac.read_queue(q), [self.DEPLOY])
            ac.append_rows(q, [ac.closing_row(plans[0], datetime(2026, 12, 17, 3, 0, tzinfo=chase.BUS_TZ))])
            lines = q.read_text().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(json.loads(lines[0]), self.LATAH_OPEN)
            self.assertTrue(json.loads(lines[1])["status"].startswith("closed"))


if __name__ == "__main__":
    unittest.main()
