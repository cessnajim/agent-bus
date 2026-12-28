"""Unit tests for bin/bus_router.py (zero-polling pub/sub push router)."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))

import bus_router  # noqa: E402


def _append_event(root: Path, day: str, event: dict) -> None:
    ev_dir = root / "events"
    ev_dir.mkdir(parents=True, exist_ok=True)
    with (ev_dir / f"{day}.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(event) + "\n")


class BusRouterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.config = {
            "max_hops": 3,
            "rate_window_seconds": 300,
            "max_wakes_per_window": 2,
            "repo_roots": {"cessnajim/northidaholabs": str(self.root)},
            "topic_routes": {"alert.*": ["Grok Bot"]},
            "seats": {
                "Grok Bot": {
                    "adapter": "webhook",
                    "agent_id": "bedb13fb-aecb-4e5a-840d-523a921d977a",
                    "url": "http://127.0.0.1:9999/hooks/agent",
                    "bearer_env": "TEST_ROUTER_BEARER",
                },
                "Antigravity": {
                    "adapter": "agy_http",
                    "address_env": "TEST_AGY_ADDR",
                    "csrf_env": "TEST_AGY_CSRF",
                    "model": "flash",
                },
                "Claude Code": {
                    "adapter": "cli_oneshot",
                    "command": ["claude", "-p", "{prompt}", "--max-turns", "4"],
                },
            },
        }

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_work_owed_routes_to_owner_and_dedupes(self) -> None:
        _append_event(
            self.root,
            "2026-12-26",
            {
                "topic": "work.owed",
                "actor": "Antigravity",
                "idempotency_key": "k-1",
                "refs": {"work_id": "k-1", "owner": "Grok Bot", "repo": "cessnajim/northidaholabs"},
                "note": "Verify launch post",
            },
        )
        calls: list[tuple] = []

        def fake_post(url, headers, payload, timeout):
            calls.append((url, headers, payload))
            return 200, '{"ok": true}'

        # Dry run delivers nothing and does not advance cursor
        dry = bus_router.route_pending(self.root, self.config, dry_run=True, http_post=fake_post)
        self.assertEqual([r.status for r in dry], ["dry_run"])
        self.assertEqual(calls, [])

        # Live run delivers once with bearer header
        with mock.patch.dict("os.environ", {"TEST_ROUTER_BEARER": "secret-tok"}):
            live = bus_router.route_pending(self.root, self.config, dry_run=False, now_epoch=1000.0, http_post=fake_post)
        self.assertEqual([r.status for r in live], ["delivered"])
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][1]["Authorization"], "Bearer secret-tok")
        self.assertEqual(calls[0][2]["agent_id"], "bedb13fb-aecb-4e5a-840d-523a921d977a")

        # Second run sees no new events (cursor advanced)
        again = bus_router.route_pending(self.root, self.config, dry_run=False, now_epoch=1005.0, http_post=fake_post)
        self.assertEqual(again, [])

        # Even if cursor is reset, router store deduplicates (k-1, Grok Bot)
        import router_store
        router_store.RouterStore(self.root / "state" / "router").commit_cursor_only({"file": "", "line": 0})
        replay = bus_router.route_pending(self.root, self.config, dry_run=False, now_epoch=1010.0, http_post=fake_post)
        self.assertEqual([r.status for r in replay], ["skipped_dupe"])
        self.assertEqual(len(calls), 1)

    def test_self_loop_and_passive_topic_ignored(self) -> None:
        _append_event(
            self.root,
            "2026-12-26",
            {
                "topic": "work.owed",
                "actor": "Grok Bot",
                "idempotency_key": "self-1",
                "refs": {"owner": "Grok Bot"},
                "note": "Self assigned",
            },
        )
        _append_event(
            self.root,
            "2026-12-26",
            {
                "topic": "site.deployed",
                "actor": "Antigravity",
                "idempotency_key": "dep-1",
                "refs": {"site": "northidaholabs.com"},
                "note": "Passive FYI",
            },
        )
        res = bus_router.route_pending(self.root, self.config, dry_run=False)
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0].status, "skipped_self")
        self.assertEqual(res[0].seat, "Grok Bot")

    def test_hop_cap_and_rate_limit(self) -> None:
        for i in range(3):
            _append_event(
                self.root,
                "2026-12-26",
                {
                    "topic": "alert.drift",
                    "actor": "Antigravity",
                    "idempotency_key": f"alert-{i}",
                    "refs": {},
                    "note": f"Alert {i}",
                },
            )
        _append_event(
            self.root,
            "2026-12-26",
            {
                "topic": "work.owed",
                "actor": "Antigravity",
                "idempotency_key": "hop-max",
                "refs": {"owner": "Grok Bot", "hop": 3},
                "note": "Too deep",
            },
        )
        res = bus_router.route_pending(
            self.root,
            self.config,
            dry_run=False,
            now_epoch=2000.0,
            http_post=lambda *a: (200, "ok"),
        )
        self.assertEqual([r.status for r in res], ["delivered", "delivered", "skipped_rate", "skipped_hop"])

    def test_agy_http_and_cli_oneshot_adapters(self) -> None:
        _append_event(
            self.root,
            "2026-12-26",
            {
                "topic": "work.owed",
                "actor": "Grok Bot",
                "idempotency_key": "agy-1",
                "refs": {"work_id": "agy-1", "owner": "Antigravity"},
                "note": "Check PR",
            },
        )
        _append_event(
            self.root,
            "2026-12-26",
            {
                "topic": "work.owed",
                "actor": "Grok Bot",
                "idempotency_key": "cc-1",
                "refs": {"work_id": "cc-1", "owner": "Claude Code", "repo": "cessnajim/northidaholabs"},
                "note": "Run tests",
            },
        )
        http_calls: list[tuple] = []
        cmd_calls: list[tuple] = []

        def fake_post(url, headers, payload, timeout):
            http_calls.append((url, headers, payload))
            return 200, '{"conversation": {"id": "c1"}}'

        def fake_cmd(cmd, cwd, stdin_text, timeout):
            cmd_calls.append((cmd, cwd))
            return 0, "done"

        with mock.patch.dict("os.environ", {"TEST_AGY_ADDR": "127.0.0.1:41234", "TEST_AGY_CSRF": "tok123"}):
            res = bus_router.route_pending(
                self.root,
                self.config,
                dry_run=False,
                now_epoch=3000.0,
                http_post=fake_post,
                run_cmd=fake_cmd,
            )
        self.assertEqual([r.status for r in res], ["delivered", "delivered"])
        self.assertEqual(http_calls[0][0], "http://127.0.0.1:41234/product.v1.ConversationService/CreateConversation")
        self.assertEqual(http_calls[0][1]["x-antigravity-csrf-token"], "tok123")
        self.assertEqual(cmd_calls[0][0][0], "claude")
        self.assertEqual(cmd_calls[0][1], str(self.root))

    def test_init_sets_cursor_to_eof(self) -> None:
        _append_event(self.root, "2026-12-26", {"topic": "work.owed", "actor": "Admin", "idempotency_key": "old-1", "refs": {"owner": "Grok Bot"}})
        rc = bus_router.main(["--bus-root", str(self.root), "--init"])
        self.assertEqual(rc, 0)
        res = bus_router.route_pending(self.root, self.config, dry_run=False)
        self.assertEqual(res, [])

    def test_webhook_stripe_style_hmac_signature(self) -> None:
        self.config["seats"]["Grok Bot"]["signature_env"] = "TEST_HMAC_SECRET"
        self.config["seats"]["Grok Bot"]["signature_header"] = "X-Webhook-Signature"
        _append_event(
            self.root,
            "2026-12-26",
            {
                "topic": "work.owed",
                "actor": "Antigravity",
                "idempotency_key": "sig-1",
                "refs": {"work_id": "sig-1", "owner": "Grok Bot"},
                "note": "Signed push",
            },
        )
        seen: list[tuple] = []

        def fake_post(url, headers, payload, timeout):
            seen.append((headers, payload))
            return 200, "ok"

        with mock.patch.dict("os.environ", {"TEST_HMAC_SECRET": "whsec_test123"}):
            res = bus_router.route_pending(self.root, self.config, dry_run=False, now_epoch=4000.0, http_post=fake_post)
        self.assertEqual([r.status for r in res], ["delivered"])
        sig_val = seen[0][0]["X-Webhook-Signature"]
        self.assertRegex(sig_val, r"^t=\d+,v1=[0-9a-f]{64}$")
        ts = int(sig_val.split(",")[0].split("=")[1])
        raw = json.dumps(seen[0][1], separators=(",", ":"), sort_keys=True).encode("utf-8")
        self.assertEqual(sig_val, bus_router.sign_stripe_style("whsec_test123", raw, timestamp=ts))

    def test_webhook_github_style_hmac_signature(self) -> None:
        self.config["seats"]["Grok Bot"]["signature_env"] = "TEST_HMAC_SECRET"
        self.config["seats"]["Grok Bot"]["signature_mode"] = "github"
        self.config["seats"]["Grok Bot"]["signature_header"] = "X-Hub-Signature-256"
        _append_event(
            self.root,
            "2026-12-26",
            {
                "topic": "work.owed",
                "actor": "Antigravity",
                "idempotency_key": "sig-gh-1",
                "refs": {"work_id": "sig-gh-1", "owner": "Grok Bot"},
                "note": "Signed GitHub-style push",
            },
        )
        seen: list[tuple] = []

        def fake_post(url, headers, payload, timeout):
            seen.append((headers, payload))
            return 200, "ok"

        with mock.patch.dict("os.environ", {"TEST_HMAC_SECRET": "whsec_gh123"}):
            res = bus_router.route_pending(self.root, self.config, dry_run=False, now_epoch=5000.0, http_post=fake_post)
        self.assertEqual([r.status for r in res], ["delivered"])
        sig_val = seen[0][0]["X-Hub-Signature-256"]
        self.assertRegex(sig_val, r"^sha256=[0-9a-f]{64}$")
        raw = json.dumps(seen[0][1], separators=(",", ":"), sort_keys=True).encode("utf-8")
        self.assertEqual(sig_val, bus_router.sign_github_style("whsec_gh123", raw))


if __name__ == "__main__":
    unittest.main()
