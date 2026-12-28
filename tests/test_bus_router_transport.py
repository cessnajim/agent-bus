
"""Tests for router fallback chains, Herdr dispatch, retries, and specialist relays."""
from __future__ import annotations

import contextlib
import io
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))
import bus_router as br

SPECIALISTS = {
    "Admin": "fa50d9b1-127a-404a-81d2-7bf61b49e1fe",
    "North Idaho Labs": "cd904b26-f530-418d-bffc-39c46a0451e5",
    "NatureNet": "cea6bba3-83ef-460d-98b4-b81f565c2026",
    "Content Studio": "5d55b9e2-f9a6-45b0-8371-5254e17eb025",
    "OAWJ Shop": "9c5fcb12-9a8e-42f3-b619-c7ccb804e3fd",
    "Consulting": "dd0ab463-c048-4751-87c7-68b6f041d6d9",
    "Job Search": "a8926586-fbf3-4d6c-8f0a-790e65ead1bd",
    "Books": "c8c41a30-3468-484b-8e16-ed184224e00d",
    "Unemployment": "b31aa760-294c-437c-82fe-9be43ebeff0c",
    "Social Media": "0b44ceee-7329-4bd0-9c7f-2288abdd0782",
    "Travel & Personal": "34ff498e-f62a-48ec-bda8-8b8ea4a62ae4",
    "Markets": "bc706fe2-1f93-40f5-83a5-81659f154d1d",
    "Writing Critic": "80f6148a-faf0-4d35-96b5-d9047389209a",
    "Outcome Critic": "bae28d39-cde9-4038-94e1-b3ade4b591aa",
}


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.posts = []
        self.calls = []
        self.alerts = []
        self.http_status = 200
        self.cli_rc = 0
        self.agents = []
        self.foreground = None
        self.prompt_result = (0, '{"result":{"type":"agent_prompted"}}')
        self.herdr_down = False
        self.config = {
            "max_wakes_per_window": 100,
            "repo_roots": {"cessnajim/agent-bus": str(self.root)},
            "topic_routes": {"alert.*": ["Grok Bot"]},
            "seats": {
                "Grok Bot": {
                    "adapter": "webhook",
                    "agent_id": br.LARRY_ID,
                    "url_env": "GROK_BOT_WEBHOOK_URL",
                    "bearer_env": "GROK_BOT_WEBHOOK_SECRET",
                    "signature_env": "GROK_BOT_WEBHOOK_SECRET",
                    "signature_mode": "github",
                    "signature_header": "X-Hub-Signature-256",
                },
                "Antigravity": {"adapter": "agy_http"},
                "Claude Code": {"adapters": ["herdr_pane", "cli_oneshot"], "command": ["claude", "-p", "{prompt}"]},
                "Grok CLI": {"adapters": ["herdr_pane", "cli_oneshot"], "command": ["grok", "-p", "{prompt}"]},
            },
        }
        for name, aid in SPECIALISTS.items():
            self.config["seats"][name] = {
                "adapter": "webhook", "agent_id": aid, "relay_via": "Grok Bot", "topics": ["work.owed"]
            }
        self.env = mock.patch.dict("os.environ", {
            "GROK_BOT_WEBHOOK_URL": "http://127.0.0.1:1/test-hook",
            "GROK_BOT_WEBHOOK_SECRET": "test-secret-value",
            "ANTIGRAVITY_LS_ADDRESS": "",
            "ANTIGRAVITY_CSRF_TOKEN": "",
        })
        self.env.start()
        self.stderr = contextlib.redirect_stderr(io.StringIO())
        self.logs = self.stderr.__enter__()

    def tearDown(self):
        self.stderr.__exit__(None, None, None)
        self.env.stop()
        self.tmp.cleanup()

    def event(self, key="e1", owner="Claude Code", actor="Jim", topic="work.owed", **refs):
        r = {"owner": owner, "work_id": key}
        r.update(refs)
        return {"topic": topic, "actor": actor, "idempotency_key": key, "refs": r, "note": "Do the work"}

    def add(self, ev):
        d = self.root / "events"
        d.mkdir(exist_ok=True)
        with (d / "2026-12-26.jsonl").open("a") as f:
            f.write(json.dumps(ev) + "\n")

    def post(self, url, headers, payload, timeout):
        self.posts.append((url, headers, payload))
        if self.http_status == "raise":
            raise OSError("connection failed")
        return self.http_status, "response"

    def cmd(self, cmd, cwd, stdin, timeout):
        self.calls.append(list(cmd))
        if Path(cmd[0]).name != "herdr":
            return self.cli_rc, "cli output"
        if self.herdr_down:
            return 127, "not found"
        args = cmd[1:]
        if args[:2] == ["--session", "default"]:
            args = args[2:]
        def out(x):
            return 0, json.dumps(x)
        if args == ["session", "list", "--json"]:
            return out({"sessions": [
                {"name": "stopped", "running": False},
                {"name": "default", "running": True},
            ]})
        if args == ["agent", "list"]:
            return out({"result": {"agents": self.agents}})
        if args[:2] == ["agent", "get"]:
            a = next(a for a in self.agents if a["pane_id"] == args[2])
            return out({"result": {"type": "agent_info", "agent": a}})
        if args[:2] == ["pane", "process-info"]:
            a = next(a for a in self.agents if a["pane_id"] == args[3])
            name = self.foreground or a["agent"]
            return out({"result": {"process_info": {"foreground_processes": [{"name": name, "argv": [name]}]}}})
        if args[:2] == ["agent", "prompt"]:
            return self.prompt_result
        raise AssertionError(f"unexpected command: {cmd}")

    def agent(self, kind="claude", status="idle", pane="w1:p2", cwd=None):
        return {"agent": kind, "agent_status": status, "pane_id": pane, "terminal_id": "term-" + pane,
                "cwd": str(cwd or self.root), "interactive_ready": True}

    def run_router(self, now=1000, dry=False, **kw):
        return br.route_pending(
            self.root, self.config, dry_run=dry, now_epoch=now,
            http_post=self.post, run_cmd=self.cmd,
            publish_alert=kw.pop("publish_alert", lambda root, alert: self.alerts.append(alert)),
            **kw,
        )

    def failed(self):
        p = self.root / "state/router/failed.json"
        return json.loads(p.read_text())["entries"] if p.exists() else {}

    def cli_calls(self):
        return [c for c in self.calls if c[0] in ("claude", "grok")]

    def prompts(self):
        return [c for c in self.calls if "prompt" in c[1:5] and Path(c[0]).name == "herdr"]

    def test_ordered_fallback_and_trace(self):
        self.config["seats"]["Claude Code"]["adapters"] = [
            "herdr_pane",
            {"adapter": "webhook", "url": "http://127.0.0.1:1/fail"},
            "cli_oneshot",
            {"adapter": "command", "command": ["never-run"]},
        ]
        self.http_status = 503
        self.add(self.event())
        res = self.run_router()[0]
        self.assertEqual(res.status, "delivered")
        self.assertEqual(res.adapter, "cli_oneshot")
        self.assertEqual([(t["adapter"], t["status"]) for t in res.adapter_trace],
                         [("herdr_pane", "unavailable"), ("webhook", "failed"), ("cli_oneshot", "delivered")])
        self.assertFalse(any(c[0] == "never-run" for c in self.calls))
        self.assertEqual(self.failed(), {})

    def test_single_adapter_backward_compatible(self):
        self.config["seats"]["Claude Code"] = {"adapter": "cli_oneshot", "command": ["claude", "-p", "{prompt}"]}
        self.add(self.event())
        res = self.run_router()[0]
        self.assertEqual((res.status, res.adapter), ("delivered", "cli_oneshot"))
        self.assertEqual(len(self.calls), 1)

    def test_skipped_adapter_continues(self):
        original = br._deliver_one
        def fake(event, seat, cfg, **kw):
            if cfg["adapter"] == "herdr_pane":
                return br.DeliveryResult(seat, event["idempotency_key"], "herdr_pane", "skipped")
            return original(event, seat, cfg, **kw)
        self.add(self.event())
        with mock.patch.object(br, "_deliver_one", side_effect=fake):
            res = self.run_router()[0]
        self.assertEqual(res.status, "delivered")
        self.assertEqual(res.adapter_trace[0]["status"], "skipped")

    def test_herdr_dispatches_to_matching_idle_agents(self):
        self.agents = [self.agent("grok", pane="w1:p1"), self.agent("claude", pane="w1:p2")]
        self.add(self.event("c1", "Claude Code", repo="cessnajim/agent-bus"))
        self.add(self.event("g1", "Grok CLI", repo="cessnajim/agent-bus"))
        res = self.run_router()
        self.assertEqual([(r.status, r.adapter) for r in res],
                         [("delivered", "herdr_pane"), ("delivered", "herdr_pane")])
        prompts = self.prompts()
        self.assertEqual([p[1:6] for p in prompts], [
            ["--session", "default", "agent", "prompt", "w1:p2"],
            ["--session", "default", "agent", "prompt", "w1:p1"],
        ])
        self.assertIn("[agent-bus push -> Claude Code]", prompts[0][6])
        self.assertEqual(self.cli_calls(), [])

    def test_herdr_unavailable_falls_back(self):
        cases = [
            ("missing", [], False, None),
            ("working", [self.agent(status="working")], False, None),
            ("blocked", [self.agent(status="blocked")], False, None),
            ("unknown", [self.agent(status="unknown")], False, None),
            ("wrong agent", [self.agent("grok")], False, None),
            ("wrong repo", [self.agent(cwd="/elsewhere")], False, None),
            ("shell foreground", [self.agent()], False, "bash"),
            ("down", [self.agent()], True, None),
        ]
        for i, (label, agents, down, foreground) in enumerate(cases):
            with self.subTest(label=label):
                self.agents, self.herdr_down, self.foreground = agents, down, foreground
                self.add(self.event(f"case-{i}", repo="cessnajim/agent-bus"))
                res = self.run_router()[0]
                self.assertEqual((res.status, res.adapter), ("delivered", "cli_oneshot"))
                self.assertEqual(res.adapter_trace[0]["status"], "unavailable")
        self.assertEqual(self.prompts(), [])
        self.assertEqual(len(self.cli_calls()), len(cases))

    def test_herdr_rejection_falls_back_but_uncertain_send_is_not_duplicated(self):
        self.agents = [self.agent(status="done")]
        self.prompt_result = (1, '{"error":{"code":"agent_blocked","message":"blocked"}}')
        self.add(self.event("reject"))
        self.assertEqual(self.run_router()[0].adapter, "cli_oneshot")
        self.prompt_result = (124, "herdr command timed out")
        self.add(self.event("timeout"))
        res = self.run_router()[0]
        self.assertEqual(res.status, "error")
        self.assertTrue(res.uncertain)
        self.assertEqual(len(self.cli_calls()), 1)
        self.assertEqual(self.failed()["timeout::Claude Code"]["status"], "dead_letter")
        self.run_router(now=10000)
        self.assertEqual(len(self.prompts()), 2)

    def test_herdr_default_runner_reads_full_json(self):
        payload = json.dumps({"sessions": [], "padding": "x" * 1000})
        completed = mock.Mock(returncode=0, stdout=payload, stderr="")
        with mock.patch.object(br.subprocess, "run", return_value=completed):
            rc, out = br._herdr_run_cmd(["herdr", "session", "list", "--json"], None, None, 10)
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out)["padding"], "x" * 1000)

    def test_failure_backoff_recovery_and_deduped_alert(self):
        self.cli_rc = 1
        self.add(self.event())
        self.assertEqual(self.run_router()[0].status, "error")
        e = self.failed()["e1::Claude Code"]
        self.assertEqual(e["status"], "retrying")
        self.assertEqual((e["attempts"], e["max_attempts"]), (1, 4))
        self.assertEqual(br._epoch(e["next_retry_at"]), 1060)
        self.assertIn("cli output", e["last_error"])
        self.assertEqual(e["event"]["work_id"], "e1")
        self.assertEqual(len(e["adapter_trace"]), 2)
        self.assertEqual(len(self.alerts), 1)

        self.assertEqual(self.run_router(now=1059), [])
        self.run_router(now=1060)
        e = self.failed()["e1::Claude Code"]
        self.assertEqual(e["attempts"], 2)
        self.assertEqual(br._epoch(e["next_retry_at"]), 1180)

        # Replaying the same event must not create a parallel delivery.
        import router_store
        router_store.RouterStore(self.root / "state/router").commit_cursor_only({"file": "", "line": 0})
        self.assertEqual(self.run_router(now=1061)[0].status, "skipped_dupe")

        self.cli_rc = 0
        self.assertEqual(self.run_router(now=1180, retry_only=True)[0].status, "delivered")
        e = self.failed()["e1::Claude Code"]
        self.assertEqual(e["status"], "resolved")
        self.assertIsNone(e["next_retry_at"])
        self.assertEqual(len(self.alerts), 1)
        self.assertEqual(self.run_router(now=5000), [])

    def test_dead_letter_after_max_attempts(self):
        self.add(self.event(owner="Antigravity"))
        for now in (1000, 1060, 1180, 1420):
            self.run_router(now=now)
        e = self.failed()["e1::Antigravity"]
        self.assertEqual(e["status"], "dead_letter")
        self.assertEqual(e["attempts"], 4)
        self.assertIsNone(e["next_retry_at"])
        self.assertEqual(self.run_router(now=99999), [])
        self.assertEqual(len(self.alerts), 1)

    def test_failed_state_is_bounded(self):
        self.config["retry"] = {"max_entries": 3}
        self.cli_rc = 1
        for i in range(5):
            self.add(self.event(f"e{i}"))
        self.run_router()
        self.assertEqual(list(self.failed()), [f"e{i}::Claude Code" for i in (2, 3, 4)])
        self.cli_rc = 0
        self.run_router(now=1060)
        self.cli_rc = 1
        self.add(self.event("new"))
        self.run_router(now=1061)
        self.assertEqual(len(self.failed()), 3)
        self.assertIn("new::Claude Code", self.failed())

    def test_larry_and_specialist_webhook_failures_never_alert(self):
        for i, status in enumerate((401, 500, "raise")):
            self.http_status = status
            self.add(self.event(f"l{i}", owner="Grok Bot"))
            self.add(self.event(f"s{i}", owner="Admin"))
            self.run_router(now=1000 + i)
        self.assertEqual(len(self.failed()), 6)
        self.assertEqual(self.alerts, [])
        self.assertTrue(all(e["alert_status"] == "suppressed" for e in self.failed().values()))
        self.assertIn("delivery failed seat=Grok Bot", self.logs.getvalue())

    def test_failed_alert_delivery_does_not_create_another_alert(self):
        self.config["topic_routes"]["alert.*"] = ["Claude Code"]
        self.cli_rc = 1
        self.add(self.event("a1", owner="", topic=br.ALERT_TOPIC, actor="bus-router"))
        self.run_router()
        self.assertEqual(self.alerts, [])
        self.assertEqual(len(self.failed()), 1)

    def test_real_alert_publisher_and_single_delivery_to_larry(self):
        (self.root / "catalog").mkdir()
        shutil.copy(REPO / "catalog/topics.json", self.root / "catalog/topics.json")
        self.cli_rc = 1
        self.add(self.event())
        self.run_router(publish_alert=br._default_publish_alert)
        self.run_router(now=1001, publish_alert=br._default_publish_alert)
        self.run_router(now=1060, publish_alert=br._default_publish_alert)
        events = [json.loads(l) for p in (self.root / "events").glob("*.jsonl") for l in p.read_text().splitlines()]
        alerts = [e for e in events if e["topic"] == br.ALERT_TOPIC]
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["refs"]["seat"], "Claude Code")
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.posts[0][2]["seat"], "Grok Bot")

    def test_alert_publish_failure_is_retried(self):
        self.cli_rc = 1
        self.add(self.event())
        def broken(root, alert):
            raise RuntimeError("publish failed")
        self.run_router(publish_alert=broken)
        self.assertEqual(self.failed()["e1::Claude Code"]["alert_status"], "pending")
        self.run_router(now=1001)
        self.run_router(now=1002)
        self.assertEqual(len(self.alerts), 1)

    def test_all_specialists_relay_with_preserved_payload(self):
        for i, name in enumerate(SPECIALISTS):
            self.add(self.event(f"s{i}", owner=name, actor="Grok Bot"))
        res = self.run_router()
        self.assertEqual(len(res), 14)
        self.assertTrue(all(r.status == "delivered" for r in res))
        for (name, aid), (url, headers, payload) in zip(SPECIALISTS.items(), self.posts):
            self.assertEqual(url, "http://127.0.0.1:1/test-hook")
            self.assertEqual(headers["Authorization"], "Bearer test-secret-value")
            raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
            self.assertEqual(headers["X-Hub-Signature-256"], br.sign_github_style("test-secret-value", raw))
            self.assertEqual(payload["seat"], name)
            self.assertEqual(payload["target_agent_id"], aid)
            self.assertEqual(payload["agent_id"], aid)
            self.assertEqual(payload["relay_via"], "Grok Bot")
            self.assertEqual(payload["refs"]["owner"], name)
            self.assertEqual(payload["event"]["refs"], payload["refs"])

    def test_larry_direct_and_self_loops_and_excluded_seats(self):
        self.add(self.event("direct", owner="Grok Bot"))
        for i, (name, aid) in enumerate(SPECIALISTS.items()):
            self.add(self.event(f"self{i}", owner=name, actor=name))
            self.add(self.event(f"selfid{i}", owner=name, actor=aid))
        for i, name in enumerate(("Ops", "moms health", "dads health")):
            self.config["seats"][name] = {"adapter": "webhook", "relay_via": "Grok Bot", "agent_id": "excluded"}
            self.add(self.event(f"excluded{i}", owner=name))
        self.add(self.event("larry-self", owner="Grok Bot", actor="Larry"))
        self.config["topic_routes"]["site.deployed"] = ["Admin"]
        self.add(self.event("other", owner="Admin", topic="site.deployed"))
        self.run_router()
        self.assertEqual(len(self.posts), 1)
        payload = self.posts[0][2]
        self.assertEqual(payload["seat"], "Grok Bot")
        self.assertIsNone(payload.get("relay_via"))
        self.assertNotIn("target_agent_id", payload)

    def test_dry_run_does_not_write_or_deliver_retries(self):
        self.cli_rc = 1
        self.add(self.event())
        self.run_router(dry=True)
        self.assertEqual(self.failed(), {})
        self.assertEqual(self.calls, [])
        self.run_router()
        before = (self.root / "state/router/failed.json").read_text()
        calls = len(self.calls)
        res = self.run_router(now=2000, dry=True)
        self.assertEqual([r.status for r in res], ["dry_run"])
        self.assertEqual(len(self.calls), calls)
        self.assertEqual((self.root / "state/router/failed.json").read_text(), before)

    def test_retry_respects_rate_limit_and_completed_work(self):
        self.config["max_wakes_per_window"] = 1
        self.cli_rc = 1
        self.add(self.event("fail1"))
        self.add(self.event("fail2"))
        self.run_router()
        self.cli_rc = 0
        res = self.run_router(now=1060)
        self.assertEqual([r.status for r in res], ["delivered", "skipped_rate"])
        self.assertEqual(self.failed()["fail2::Claude Code"]["attempts"], 1)
        self.add({"topic": "work.done", "actor": "Claude Code", "idempotency_key": "done2",
                  "refs": {"work_id": "fail2", "owner": "Claude Code", "outcome": "done"}})
        self.run_router(now=1400)
        self.assertEqual(self.failed()["fail2::Claude Code"]["resolution"], "work.done")

    def test_secrets_redacted_from_failure_state_and_logs(self):
        self.http_status = 401
        self.add(self.event(owner="Grok Bot"))
        with mock.patch.object(self, "post", return_value=(401, "bad test-secret-value http://127.0.0.1:1/test-hook")):
            self.run_router()
        # run_router binds self.post at call time.
        stored = (self.root / "state/router/failed.json").read_text()
        self.assertNotIn("test-secret-value", stored + self.logs.getvalue())
        self.assertNotIn("http://127.0.0.1:1/test-hook", stored + self.logs.getvalue())

    def test_corrupt_failure_state_is_quarantined_and_routing_continues(self):
        d = self.root / "state/router"
        d.mkdir(parents=True)
        (d / "failed.json").write_text("{broken")
        self.add(self.event())
        res = self.run_router()
        self.assertEqual([r.status for r in res], ["delivered"])
        self.assertTrue((d / "cursor.json").exists())
        quarantined = list(d.glob("failed.json.corrupt-*"))
        self.assertEqual(len(quarantined), 1)
        self.assertEqual(len(self.alerts), 1)
        self.assertEqual(self.alerts[0]["refs"]["status"], "corrupt_state_quarantined")


if __name__ == "__main__":
    unittest.main()
