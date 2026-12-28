"""Regression tests for harness P0/P1 audit fixes."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "bin"))

import bus_router  # noqa: E402


def _write_event(root: Path, day: str, event: dict, newline: bool = True) -> Path:
    ev_dir = root / "events"
    ev_dir.mkdir(parents=True, exist_ok=True)
    p = ev_dir / f"{day}.jsonl"
    with p.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(event) + ("\n" if newline else ""))
    return p


class HarnessGuardrailTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        (self.root / "events").mkdir(parents=True)
        (self.root / "state" / "router").mkdir(parents=True)
        (self.root / "catalog").mkdir(parents=True)
        shutil.copy2(ROOT / "catalog" / "topics.json", self.root / "catalog" / "topics.json")
        self.catalog = json.loads((self.root / "catalog" / "topics.json").read_text(encoding="utf-8"))
        self.config = {
            "max_hops": 3,
            "rate_window_seconds": 300,
            "max_wakes_per_window": 3,
            "seats": {
                "Grok Bot": {
                    "adapter": "webhook",
                    "url": "https://example.invalid/webhook",
                    "agent_id": "bedb13fb-aecb-4e5a-840d-523a921d977a",
                },
                "North Idaho Labs": {
                    "adapter": "webhook",
                    "agent_id": "cd904b26-f530-418d-bffc-39c46a0451e5",
                    "relay_via": "Grok Bot",
                    "topics": ["work.owed"],
                    "aliases": ["north-idaho-labs"],
                },
                "Claude Code": {
                    "adapter": "cli_oneshot",
                    "command": ["/bin/echo", "{prompt}"],
                    "timeout": 30,
                },
                "Grok CLI": {
                    "adapter": "cli_oneshot",
                    "command": ["/bin/echo", "{prompt}"],
                    "timeout": 30,
                },
                "Antigravity": {
                    "adapter": "cli_oneshot",
                    "command": ["/bin/echo", "{prompt}"],
                    "timeout": 30,
                },
            },
        }

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_p0_1_release_sweep_self_wake_deduped_and_fixed_actor(self) -> None:
        bad_ev = {
            "topic": "work.owed",
            "actor": "Antigravity",
            "idempotency_key": "site-release-drift-2026-12-26-3698f51777",
            "refs": {"work_id": "site-release-drift-2026-12-26-3698f51777", "owner": "Antigravity"},
            "note": "live drift",
        }
        cfg_with_topic_route = dict(self.config, topic_routes={"work.owed": ["Antigravity"]})
        targets, diags = bus_router.resolve_targets_detailed(bad_ev, cfg_with_topic_route, catalog=self.catalog)
        self.assertEqual(targets, [])
        self.assertEqual([d.status for d in diags], ["skipped_self"])
        self.assertEqual(diags[0].seat, "Antigravity")

        fixed_ev = dict(bad_ev, actor="release-sweep")
        targets2, diags2 = bus_router.resolve_targets_detailed(fixed_ev, self.config, catalog=self.catalog)
        self.assertEqual(targets2, ["Antigravity"])
        self.assertEqual(diags2, [])
        self.assertIn("release-sweep", self.catalog["topics"]["work.owed"]["publishers"])
        self.assertIn("release-sweep", self.catalog["coverage"]["system_actors"])

    def test_p0_2_and_p1_8_lint_config_cli_and_hygiene(self) -> None:
        cfg = {
            "seats": {
                "Antigravity": {
                    "adapter": "agy_http",
                    "address_env": "ANTIGRAVITY_LS_ADDRESS",
                    "csrf_env": "ANTIGRAVITY_CSRF_TOKEN",
                },
                "Grok Bot": {
                    "adapter": "webhook",
                    "url_env": "GROK_BOT_WEBHOOK_URL",
                    "bearer_env": "SHARED_SECRET",
                    "signature_env": "SHARED_SECRET",
                },
                "SameVal": {
                    "adapter": "webhook",
                    "url_env": "GROK_BOT_WEBHOOK_URL",
                    "bearer_env": "BEARER_A",
                    "signature_env": "SIG_B",
                },
                "BadAdapter": {
                    "adapter": "bogus_transport",
                },
                "EmptyAdapter": {},
            }
        }
        env = {
            "GROK_BOT_WEBHOOK_URL": "https://x.invalid",
            "SHARED_SECRET": "s1",
            "BEARER_A": "identical-secret",
            "SIG_B": "identical-secret",
        }
        issues = bus_router.lint_config(cfg, environ=env)
        joined = "\n".join(issues)
        self.assertIn("ANTIGRAVITY_LS_ADDRESS", joined)
        self.assertIn("ANTIGRAVITY_CSRF_TOKEN", joined)
        self.assertIn("bearer_env and signature_env share SHARED_SECRET", joined)
        self.assertIn("hold the same secret value", joined)
        self.assertIn("unknown or empty adapter 'bogus_transport'", joined)
        self.assertIn("no adapters configured", joined)

        cfg_file = self.root / "router.json"
        env_file = self.root / "router.env"
        good_cfg = {
            "seats": {
                "Grok Bot": {
                    "adapter": "webhook",
                    "url_env": "TEST_HOOK_URL",
                    "bearer_env": "TEST_BEARER",
                    "signature_env": "TEST_SIG",
                }
            }
        }
        cfg_file.write_text(json.dumps(good_cfg), encoding="utf-8")
        # Missing env vars are warnings under --check-config (exit 0) and fatal under --strict-config (exit 1)
        self.assertEqual(bus_router.main(["--bus-root", str(self.root), "--config", str(cfg_file), "--check-config"]), 0)
        self.assertEqual(
            bus_router.main(["--bus-root", str(self.root), "--config", str(cfg_file), "--check-config", "--strict-config"]),
            1,
        )
        # Missing --env-file returns exit 2
        self.assertEqual(
            bus_router.main(["--bus-root", str(self.root), "--config", str(cfg_file), "--check-config", "--env-file", str(self.root / "nope.env")]),
            2,
        )
        env_file.write_text("TEST_HOOK_URL=https://x.invalid\nTEST_BEARER=b1\nTEST_SIG=s2\n", encoding="utf-8")
        self.assertEqual(
            bus_router.main(["--bus-root", str(self.root), "--config", str(cfg_file), "--check-config", "--strict-config", "--env-file", str(env_file)]),
            0,
        )
        # examples/router.example.json passes non-strict --check-config
        self.assertEqual(
            bus_router.main(["--bus-root", str(self.root), "--config", str(ROOT / "examples" / "router.example.json"), "--check-config"]),
            0,
        )
        unit_text = (ROOT / "docs" / "systemd" / "agent-bus-router.service").read_text(encoding="utf-8")
        self.assertIn("ExecStartPre=-", unit_text)
        self.assertIn("--check-config", unit_text)

    def test_p0_3_rate_limited_happy_retry_and_failure_alert_and_ineligible_dead_letter(self) -> None:
        for i in range(4):
            _write_event(
                self.root,
                "2026-12-27",
                {
                    "topic": "work.owed",
                    "actor": "release-sweep",
                    "idempotency_key": f"rate-k-{i}",
                    "refs": {"work_id": f"w-{i}", "owner": "Claude Code"},
                },
            )
        calls = []

        def ok_cmd(cmd, cwd, stdin_text, timeout):
            calls.append(cmd)
            return 0, "ok"

        t0 = 1_800_000_000.0
        res1 = bus_router.route_pending(self.root, self.config, dry_run=False, now_epoch=t0, run_cmd=ok_cmd)
        self.assertEqual([r.status for r in res1], ["delivered", "delivered", "delivered", "skipped_rate"])

        res2 = bus_router.route_pending(
            self.root, self.config, dry_run=False, now_epoch=t0 + 301.0, run_cmd=ok_cmd, retry_only=True
        )
        self.assertEqual([r.status for r in res2], ["delivered"])
        failed2 = json.loads((self.root / "state" / "router" / "failed.json").read_text(encoding="utf-8"))
        self.assertEqual(failed2["entries"]["rate-k-3::Claude Code"]["status"], "resolved")
        self.assertEqual(failed2["entries"]["rate-k-3::Claude Code"]["alert_status"], "suppressed")

        for i in range(4):
            _write_event(
                self.root,
                "2026-12-27",
                {
                    "topic": "work.owed",
                    "actor": "release-sweep",
                    "idempotency_key": f"rate-fail-{i}",
                    "refs": {"work_id": f"wf-{i}", "owner": "Grok CLI"},
                },
            )
        alerts = []
        t1 = t0 + 1000.0
        bus_router.route_pending(self.root, self.config, dry_run=False, now_epoch=t1, run_cmd=ok_cmd)
        res_fail = bus_router.route_pending(
            self.root, self.config, dry_run=False, now_epoch=t1 + 301.0,
            run_cmd=lambda *a: (1, "boom"),
            publish_alert=lambda r, a: alerts.append(a),
            retry_only=True,
        )
        self.assertEqual([r.status for r in res_fail], ["error"])
        failed3 = json.loads((self.root / "state" / "router" / "failed.json").read_text(encoding="utf-8"))
        e3 = failed3["entries"]["rate-fail-3::Grok CLI"]
        self.assertEqual(e3["attempts"], 1)
        self.assertEqual(e3["alert_status"], "sent")
        self.assertEqual(len(alerts), 1)

        for i in range(4):
            _write_event(
                self.root,
                "2026-12-27",
                {
                    "topic": "work.owed",
                    "actor": "release-sweep",
                    "idempotency_key": f"rate-rm-{i}",
                    "refs": {"work_id": f"wr-{i}", "owner": "Antigravity"},
                },
            )
        t2 = t1 + 1000.0
        bus_router.route_pending(self.root, self.config, dry_run=False, now_epoch=t2, run_cmd=ok_cmd)
        cfg_no_agy = dict(self.config, seats={k: v for k, v in self.config["seats"].items() if k != "Antigravity"})
        alerts_rm = []
        bus_router.route_pending(
            self.root, cfg_no_agy, dry_run=False, now_epoch=t2 + 301.0,
            publish_alert=lambda r, a: alerts_rm.append(a),
            retry_only=True,
        )
        failed4 = json.loads((self.root / "state" / "router" / "failed.json").read_text(encoding="utf-8"))
        e4 = failed4["entries"]["rate-rm-3::Antigravity"]
        self.assertEqual(e4["status"], "dead_letter")
        self.assertEqual(e4["alert_status"], "sent")
        self.assertEqual(len(alerts_rm), 1)

    def test_p0_4_all_catalog_aliases_and_unknown_vs_non_seat_owner(self) -> None:
        all_aliases: list[tuple[str, str]] = []
        for alias, canon in (self.catalog.get("coverage") or {}).get("actor_aliases", {}).items():
            all_aliases.append((alias, canon))
        for slug, meta in ((self.catalog.get("external_actors") or {}).get("actors") or {}).items():
            seat = meta.get("seat") or slug
            all_aliases.append((slug, seat))
            for alias in meta.get("aliases") or []:
                all_aliases.append((alias, seat))

        self.assertTrue(len(all_aliases) >= 10)
        for alias, expected_canon in all_aliases:
            with self.subTest(alias=alias, expected_canon=expected_canon):
                ev = {
                    "topic": "work.owed",
                    "actor": "release-sweep",
                    "idempotency_key": f"alias-{alias}",
                    "refs": {"work_id": "w1", "owner": alias},
                }
                targets, diags = bus_router.resolve_targets_detailed(ev, self.config, catalog=self.catalog)
                if expected_canon in self.config["seats"]:
                    self.assertEqual(targets, [expected_canon])
                    self.assertEqual(diags, [])
                else:
                    self.assertEqual(targets, [])
                    if bus_router._norm_seat(alias) not in bus_router.EXCLUDED_SEATS and bus_router._norm_seat(expected_canon) not in bus_router.EXCLUDED_SEATS:
                        self.assertEqual([d.status for d in diags], ["no_push_seat"])

        unknown_ev = {
            "topic": "work.owed",
            "actor": "release-sweep",
            "idempotency_key": "alias-unknown",
            "refs": {"work_id": "w2", "owner": "totally-nonexistent-agent"},
        }
        targets, diags = bus_router.resolve_targets_detailed(unknown_ev, self.config, catalog=self.catalog)
        self.assertEqual(targets, [])
        self.assertEqual([d.status for d in diags], ["unroutable_owner"])

    def test_p1_1_hop_env_real_cli_ping_pong_and_no_lowering(self) -> None:
        env = dict(os.environ, AGENT_BUS_ROOT=str(self.root), AGENT_BUS_PARENT_HOP="1")
        p = subprocess.run(
            [
                sys.executable, str(ROOT / "bin" / "publish.py"),
                "--topic", "work.owed",
                "--actor", "release-sweep",
                "--key", "hop-nolower",
                "--ref", "work_id=hop-w0",
                "--ref", "owner=Claude Code",
                "--ref", "repo=cessnajim/agent-bus",
                "--ref", "done=pr_merged",
                "--ref", "hop=0",
            ],
            capture_output=True, text=True, env=env, check=True,
        )
        self.assertEqual(json.loads(p.stdout)["event"]["refs"]["hop"], 2)

        env_bad = dict(os.environ, AGENT_BUS_ROOT=str(self.root), AGENT_BUS_PARENT_HOP="notanint")
        p_bad = subprocess.run(
            [
                sys.executable, str(ROOT / "bin" / "publish.py"),
                "--topic", "work.owed",
                "--actor", "release-sweep",
                "--key", "hop-badenv",
                "--ref", "work_id=hop-wbad",
                "--ref", "owner=Claude Code",
                "--ref", "repo=cessnajim/agent-bus",
                "--ref", "done=pr_merged",
            ],
            capture_output=True, text=True, env=env_bad, check=True,
        )
        self.assertNotIn("hop", json.loads(p_bad.stdout)["event"]["refs"])

        root2 = self.root / "pingpong"
        (root2 / "events").mkdir(parents=True)
        (root2 / "state" / "router").mkdir(parents=True)
        (root2 / "catalog").mkdir(parents=True)
        shutil.copy2(ROOT / "catalog" / "topics.json", root2 / "catalog" / "topics.json")

        helper = root2 / "bounce.py"
        helper.write_text(
            "import os, subprocess, sys\n"
            "actor, target, key = sys.argv[1], sys.argv[2], sys.argv[3]\n"
            "env = dict(os.environ, AGENT_BUS_ROOT=sys.argv[4])\n"
            "subprocess.run([sys.executable, sys.argv[5], '--topic', 'work.owed', '--actor', actor, '--key', key, "
            "'--ref', 'work_id=' + key, '--ref', 'owner=' + target, '--ref', 'repo=cessnajim/agent-bus', '--ref', 'done=pr_merged'], "
            "env=env, check=True)\n",
            encoding="utf-8",
        )
        pub_script = str(ROOT / "bin" / "publish.py")
        pp_cfg = {
            "max_hops": 3,
            "rate_window_seconds": 300,
            "max_wakes_per_window": 10,
            "seats": {
                "Claude Code": {
                    "adapter": "cli_oneshot",
                    "command": [sys.executable, str(helper), "Claude Code", "Grok CLI", "pp-{key}-next", str(root2), pub_script],
                    "timeout": 30,
                },
                "Grok CLI": {
                    "adapter": "cli_oneshot",
                    "command": [sys.executable, str(helper), "Grok CLI", "Claude Code", "pp-{key}-next", str(root2), pub_script],
                    "timeout": 30,
                },
            },
        }
        _write_event(
            root2, "2026-12-27",
            {
                "topic": "work.owed",
                "actor": "release-sweep",
                "idempotency_key": "seed",
                "refs": {"work_id": "seed", "owner": "Claude Code", "repo": "cessnajim/agent-bus", "done": "pr_merged"},
            },
        )
        statuses = []
        for _ in range(5):
            r = bus_router.route_pending(root2, pp_cfg, dry_run=False)
            statuses.extend(x.status for x in r)
        self.assertEqual(statuses, ["delivered", "delivered", "delivered", "skipped_hop"])

    def test_p1_2_timer_unit_and_full_pass_delivery(self) -> None:
        unit_text = (ROOT / "docs" / "systemd" / "agent-bus-router-retry.service").read_text(encoding="utf-8")
        self.assertNotIn("--retry-failed", unit_text)
        bus_router.route_pending(self.root, self.config, dry_run=False, run_cmd=lambda *a: (0, "ok"))
        _write_event(
            self.root, "2026-12-27",
            {
                "topic": "work.owed",
                "actor": "release-sweep",
                "idempotency_key": "timer-new-1",
                "refs": {"work_id": "wt-1", "owner": "Claude Code"},
            },
        )
        res = bus_router.route_pending(self.root, self.config, dry_run=False, retry_only=False, run_cmd=lambda *a: (0, "ok"))
        self.assertEqual([r.status for r in res], ["delivered"])

    def test_p1_3_cli_oneshot_timeout_is_uncertain_and_stops_chain(self) -> None:
        rc, detail = bus_router._default_run_cmd([sys.executable, "-c", "import time; time.sleep(2)"], None, None, timeout=1)
        self.assertEqual(rc, 124)
        self.assertIn("timed out", detail)

        chain_cfg = dict(
            self.config,
            seats={
                "Claude Code": {
                    "adapters": [
                        {"adapter": "cli_oneshot", "command": ["/bin/echo", "{prompt}"], "timeout": 10},
                        {"adapter": "webhook", "url": "https://example.invalid/fallback"},
                    ]
                }
            },
        )
        _write_event(
            self.root, "2026-12-27",
            {
                "topic": "work.owed",
                "actor": "release-sweep",
                "idempotency_key": "timeout-chain-1",
                "refs": {"work_id": "w-to", "owner": "Claude Code"},
            },
        )
        http_calls = []
        alerts = []
        res = bus_router.route_pending(
            self.root, chain_cfg, dry_run=False,
            run_cmd=lambda *a: (124, "command timed out after 10s"),
            http_post=lambda *a: (http_calls.append(a) or (200, "ok")),
            publish_alert=lambda r, a: alerts.append(a),
        )
        self.assertEqual(len(res), 1)
        self.assertTrue(res[0].uncertain)
        self.assertEqual(http_calls, [])
        failed = json.loads((self.root / "state" / "router" / "failed.json").read_text(encoding="utf-8"))
        entry = failed["entries"]["timeout-chain-1::Claude Code"]
        self.assertEqual(entry["status"], "dead_letter")
        self.assertEqual(entry["attempts"], 1)
        self.assertEqual(len(alerts), 1)

    def test_p1_7_dry_run_does_not_quarantine_corrupt_failed_json(self) -> None:
        failed_path = self.root / "state" / "router" / "failed.json"
        failed_path.write_text("{corrupt", encoding="utf-8")
        _write_event(
            self.root, "2026-12-27",
            {
                "topic": "work.owed",
                "actor": "release-sweep",
                "idempotency_key": "dry-corrupt-1",
                "refs": {"work_id": "wd-1", "owner": "Claude Code"},
            },
        )
        alerts = []
        bus_router.route_pending(
            self.root, self.config, dry_run=True,
            publish_alert=lambda r, a: alerts.append(a),
        )
        self.assertTrue(failed_path.exists())
        self.assertEqual(list((self.root / "state" / "router").glob("failed.json.corrupt-*")), [])
        self.assertEqual(alerts, [])

        res = bus_router.route_pending(
            self.root, self.config, dry_run=False,
            run_cmd=lambda *a: (0, "ok"),
            publish_alert=lambda r, a: alerts.append(a),
        )
        self.assertEqual([r.status for r in res], ["delivered"])
        self.assertEqual(len(list((self.root / "state" / "router").glob("failed.json.corrupt-*"))), 1)
        self.assertEqual(len(alerts), 1)
        self.assertIn("recovered from last exported snapshots", alerts[0]["note"])

    def test_p1_8_partial_trailing_line_edge_cases(self) -> None:
        ev_file = self.root / "events" / "2026-12-27.jsonl"
        ev_file.write_text('{"topic":"work.owed","actor":"release-sweep"', encoding="utf-8")
        res1 = bus_router.route_pending(self.root, self.config, dry_run=False, run_cmd=lambda *a: (0, "ok"))
        self.assertEqual(res1, [])
        cur1 = json.loads((self.root / "state" / "router" / "cursor.json").read_text(encoding="utf-8"))
        self.assertEqual(cur1["line"], 0)

        with ev_file.open("a", encoding="utf-8") as fh:
            fh.write(',"idempotency_key":"part-1","refs":{"owner":"Claude Code"}}\n')
            fh.write('{"topic":"work.owed","actor":"release-sweep"')
        res2 = bus_router.route_pending(self.root, self.config, dry_run=False, run_cmd=lambda *a: (0, "ok"))
        self.assertEqual([r.event_key for r in res2], ["part-1"])
        cur2 = json.loads((self.root / "state" / "router" / "cursor.json").read_text(encoding="utf-8"))
        self.assertEqual(cur2["line"], 1)

        with ev_file.open("a", encoding="utf-8") as fh:
            fh.write(',"idempotency_key":"part-2","refs":{"owner":"Claude Code"}}\n')
        res3 = bus_router.route_pending(self.root, self.config, dry_run=False, run_cmd=lambda *a: (0, "ok"))
        self.assertEqual([r.event_key for r in res3], ["part-2"])
        cur3 = json.loads((self.root / "state" / "router" / "cursor.json").read_text(encoding="utf-8"))
        self.assertEqual(cur3["line"], 2)


    def test_p1_7_invalid_utf8_quarantines_and_oserror_does_not_rename(self) -> None:
        from unittest import mock

        failed_path = self.root / "state" / "router" / "failed.json"
        failed_path.write_bytes(b"\xff\xfe\x00bad")
        data, q = bus_router._load_failed(failed_path, now_ts=1700000000.0, dry_run=False)
        self.assertEqual(data["entries"], {})
        self.assertIsNotNone(q)
        self.assertTrue(q.exists())

        failed_path2 = self.root / "state" / "router" / "failed.json"
        failed_path2.write_text('{"entries": {}}', encoding="utf-8")
        with mock.patch.object(Path, "read_bytes", side_effect=OSError("transient EIO")):
            with self.assertRaises(OSError):
                bus_router._load_failed(failed_path2, now_ts=1700000001.0, dry_run=False)
        self.assertTrue(failed_path2.exists())

    def test_p1_8_merged_malformed_line_logs_warning_and_advances(self) -> None:
        import io
        from contextlib import redirect_stderr

        ev_file = self.root / "events" / "2026-12-27.jsonl"
        ev_file.write_text('{"partial":1{"topic":"work.owed","idempotency_key":"m1"}\n', encoding="utf-8")
        buf = io.StringIO()
        with redirect_stderr(buf):
            events, cur = bus_router.read_new_events(self.root / "events", {"file": "", "line": 0})
        self.assertEqual(events, [])
        self.assertEqual(cur["line"], 1)
        self.assertIn("skipping malformed JSONL line", buf.getvalue())


if __name__ == "__main__":
    unittest.main()
