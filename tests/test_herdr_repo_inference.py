#!/usr/bin/env python3
"""Regression tests for Herdr and cli_oneshot repo inference in bus_router.py and routing.py."""
from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

import bus_router  # noqa: E402
import routing  # noqa: E402


def _router_config() -> dict[str, Any]:
    return {
        "max_hops": 3,
        "rate_window_seconds": 300,
        "max_wakes_per_window": 10,
        "repo_roots": {
            "cessnajim/northidaholabs": "/home/jim/Projects/northidaholabs",
            "cessnajim/latah-dispatch": "/home/jim/Projects/latah-dispatch",
            "cessnajim/naturenet-site": "/home/jim/Projects/naturenet-site",
            "cessnajim/weather-brief": "/home/jim/Projects/weather-brief",
            "northidaholabs/pointcloudcraft": "/home/jim/Projects/pointcloudcraft",
            "northidaholabs/laz-to-dxf-plugins": "/home/jim/Projects/laz-to-dxf-plugins",
            "cessnajim/agent-tools": "/home/jim/Projects/agent-tools",
        },
        "seats": {
            "Antigravity": {
                "adapter": "herdr_pane",
                "herdr_agents": ["agy"],
                "herdr_bin": "herdr",
            }
        },
    }


def _mock_herdr(panes: list[dict[str, Any]], prompted: list[tuple[str, str]]):
    def runner(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
        args = cmd[1:]
        if args[:3] == ["session", "list", "--json"]:
            return 0, json.dumps({"sessions": [{"name": "default", "running": True}]})
        if args[:4] == ["--session", "default", "agent", "list"]:
            return 0, json.dumps({"result": {"agents": panes}})
        if args[:4] == ["--session", "default", "agent", "get"]:
            pane_id = args[4]
            for p in panes:
                if p["pane_id"] == pane_id:
                    return 0, json.dumps({"result": {"agent": p}})
            return 1, "{}"
        if args[:5] == ["--session", "default", "pane", "process-info", "--pane"]:
            return 0, json.dumps({"result": {"process_info": {"foreground_processes": [{"name": "agy", "argv": ["agy"]}]}}})
        if args[:4] == ["--session", "default", "agent", "prompt"]:
            prompted.append((args[1], args[4]))
            return 0, json.dumps({"ok": True})
        return 1, f"unexpected cmd: {cmd}"

    return runner


class TestHerdrRepoInference(unittest.TestCase):
    def test_infer_event_repo_variants(self) -> None:
        cases = [
            (
                "explicit_wins",
                {"topic": "critic.pass.outbound", "refs": {"repo": "cessnajim/agent-tools", "lane": "nil", "site": "bim.northidaholabs.com"}},
                "cessnajim/agent-tools",
            ),
            (
                "critic_lane_nil",
                {"topic": "critic.pass.outbound", "refs": {"lane": "nil", "asset": "nil-pr506"}},
                "cessnajim/northidaholabs",
            ),
            (
                "critic_lane_latah",
                {"topic": "critic.pass.outbound", "refs": {"lane": "latah_dispatch"}},
                "cessnajim/latah-dispatch",
            ),
            (
                "agent_assist_site_nil_subdomain",
                {"topic": "agent.assist", "refs": {"site": "bim.northidaholabs.com", "action": "resolved"}},
                "cessnajim/northidaholabs",
            ),
            (
                "agent_assist_site_latah",
                {"topic": "agent.assist", "refs": {"site": "news.latah.northidaholabs.com", "action": "resolved"}},
                "cessnajim/latah-dispatch",
            ),
            (
                "agent_assist_site_naturenet",
                {"topic": "agent.assist", "refs": {"site": "atlas.naturenet.ai", "action": "resolved"}},
                "cessnajim/naturenet-site",
            ),
            (
                "pcc_bug_topic_default",
                {"topic": "pcc.bug_reported", "refs": {"bug_id": "pcc-1"}},
                "northidaholabs/pointcloudcraft",
            ),
            (
                "github_pr_url",
                {"topic": "work.done", "refs": {"pr": "https://github.com/cessnajim/weather-brief/pull/55"}},
                "cessnajim/weather-brief",
            ),
            (
                "product_laz_to_dxf",
                {"topic": "work.done", "refs": {"product": "laz-to-dxf"}},
                "northidaholabs/laz-to-dxf-plugins",
            ),
            (
                "product_corridor_pcc",
                {"topic": "work.done", "refs": {"product": "corridor/PCC"}},
                "northidaholabs/pointcloudcraft",
            ),
            (
                "no_hints",
                {"topic": "agent.assist", "refs": {"request_id": "r1", "action": "resolved"}},
                "",
            ),
        ]
        for label, ev, expected in cases:
            with self.subTest(label=label):
                self.assertEqual(bus_router._infer_event_repo(ev), expected)

    def test_herdr_routes_nil_lane_only_to_nil_pane(self) -> None:
        cfg = _router_config()
        seat_cfg = cfg["seats"]["Antigravity"]
        ev = {
            "topic": "critic.pass.outbound",
            "actor": "Writing Critic",
            "idempotency_key": "nil-pr506-site-cleanup-wc-r2",
            "refs": {"lane": "nil", "asset": "nil-pr506"},
        }
        panes = [
            {"pane_id": "w1:p2", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/pointcloudcraft"},
            {"pane_id": "w1:p3", "agent": "agy", "agent_status": "done", "interactive_ready": True, "cwd": "/home/jim/Projects/northidaholabs"},
            {"pane_id": "w1:pA", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/agent-tools"},
        ]
        prompted: list[tuple[str, str]] = []
        dr = bus_router._deliver_herdr(ev, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes, prompted))
        self.assertEqual(dr.status, "delivered")
        self.assertEqual(prompted, [("default", "w1:p3")])

        # When nil pane is busy, must return unavailable instead of spraying to pcc or agent-tools.
        panes_busy = [
            {"pane_id": "w1:p2", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/pointcloudcraft"},
            {"pane_id": "w1:p3", "agent": "agy", "agent_status": "working", "interactive_ready": True, "cwd": "/home/jim/Projects/northidaholabs"},
            {"pane_id": "w1:pA", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/agent-tools"},
        ]
        prompted_busy: list[tuple[str, str]] = []
        dr_busy = bus_router._deliver_herdr(ev, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes_busy, prompted_busy))
        self.assertEqual(dr_busy.status, "unavailable")
        self.assertEqual(prompted_busy, [])

    def test_herdr_routes_site_ref_only_to_matching_pane(self) -> None:
        cfg = _router_config()
        seat_cfg = cfg["seats"]["Antigravity"]
        ev = {
            "topic": "agent.assist",
            "actor": "Grok Bot",
            "idempotency_key": "agent-assist-bim-subdomain-resolved",
            "refs": {"request_id": "bim-1", "site": "bim.northidaholabs.com", "action": "resolved"},
        }
        panes = [
            {"pane_id": "w1:p3", "agent": "agy", "agent_status": "done", "interactive_ready": True, "cwd": "/home/jim/Projects/northidaholabs"},
            {"pane_id": "w1:pA", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/agent-tools"},
        ]
        prompted: list[tuple[str, str]] = []
        dr = bus_router._deliver_herdr(ev, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes, prompted))
        self.assertEqual(dr.status, "delivered")
        self.assertEqual(prompted, [("default", "w1:p3")])

    def test_cli_oneshot_uses_inferred_repo_cwd(self) -> None:
        cfg = _router_config()
        seen_cwds: list[str | None] = []

        def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            seen_cwds.append(cwd)
            return 0, "ok"

        ev = {
            "topic": "critic.pass.outbound",
            "actor": "Writing Critic",
            "idempotency_key": "k-cli-infer",
            "refs": {"lane": "nil", "asset": "nil-pr506"},
        }
        res = bus_router._deliver_one(
            ev,
            "Antigravity",
            {"adapter": "cli_oneshot", "command": ["/bin/echo", "{prompt}"], "timeout": 10},
            config=cfg,
            dry_run=False,
            run_cmd=fake_run,
        )
        self.assertEqual(res.status, "delivered")
        self.assertEqual(seen_cwds, ["/home/jim/Projects/northidaholabs"])

    def test_route_account_includes_repo_ref_only_when_provided(self) -> None:
        with_repo = routing.resolve_route(
            ROOT,
            kind="account",
            repo="cessnajim/northidaholabs",
            actor="antigravity",
        )
        self.assertIn("--ref repo=cessnajim/northidaholabs", with_repo["publish_template"])
        self.assertLess(
            with_repo["publish_template"].index("--ref repo=cessnajim/northidaholabs"),
            with_repo["publish_template"].index("--note "),
        )

        without_repo = routing.resolve_route(ROOT, kind="account", actor="antigravity")
        self.assertNotIn("--ref repo=", without_repo["publish_template"])


if __name__ == "__main__":
    unittest.main()
