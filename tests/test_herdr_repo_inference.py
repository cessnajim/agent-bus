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
            "cessnajim/naturenetdatahub": "/home/jim/Projects/naturenetdatahub",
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
                "github_pr_url_strips_git_suffix",
                {"topic": "work.done", "refs": {"pr": "https://github.com/cessnajim/weather-brief.git"}},
                "cessnajim/weather-brief",
            ),
            (
                "pr_beats_disagreeing_lane",
                {"topic": "work.done", "refs": {"pr": "https://github.com/cessnajim/weather-brief/pull/55", "lane": "nil"}},
                "cessnajim/weather-brief",
            ),
            (
                "proof_foreign_repo_does_not_override_lane",
                {"topic": "work.done", "refs": {"proof": "https://github.com/cessnajim/agent-bus/commit/abc123", "lane": "nil"}},
                "cessnajim/northidaholabs",
            ),
            (
                "proof_only_ignored",
                {"topic": "work.done", "refs": {"proof": "https://github.com/cessnajim/agent-bus/commit/abc123"}},
                "",
            ),
            (
                "ambiguous_product_naturenet_ml_model_not_misrouted",
                {"topic": "work.done", "refs": {"product": "naturenet", "category": "ml-model"}},
                "",
            ),
            (
                "ambiguous_product_cad_subdomain_not_misrouted",
                {"topic": "work.done", "refs": {"product": "cad.northidaholabs.com"}},
                "",
            ),
            (
                "ambiguous_site_cad_subdomain_not_misrouted",
                {"topic": "agent.assist", "refs": {"site": "cad.northidaholabs.com", "action": "resolved"}},
                "",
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
                "product_naturenet_datahub",
                {"topic": "work.done", "refs": {"product": "naturenetdatahub"}},
                "cessnajim/naturenetdatahub",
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

    def test_config_repo_maps_override_and_disable_defaults(self) -> None:
        cfg = {
            "lane_repos": {"nil": "", "custom_lane": "cessnajim/custom-repo"},
            "site_repos": {"cad.northidaholabs.com": "northidaholabs/pointcloudcraft"},
            "product_repos": {"cad.northidaholabs.com": "northidaholabs/pointcloudcraft"},
        }
        self.assertEqual(bus_router._infer_event_repo({"refs": {"lane": "nil"}}, config=cfg), "")
        self.assertEqual(
            bus_router._infer_event_repo({"refs": {"lane": "custom_lane"}}, config=cfg),
            "cessnajim/custom-repo",
        )
        self.assertEqual(
            bus_router._infer_event_repo({"refs": {"site": "cad.northidaholabs.com"}}, config=cfg),
            "northidaholabs/pointcloudcraft",
        )
        self.assertEqual(
            bus_router._infer_event_repo({"refs": {"product": "cad.northidaholabs.com"}}, config=cfg),
            "northidaholabs/pointcloudcraft",
        )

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

    def test_herdr_unmapped_inferred_repo_falls_back_to_any_idle_pane(self) -> None:
        cfg = _router_config()
        seat_cfg = cfg["seats"]["Antigravity"]
        panes = [
            {"pane_id": "w1:pA", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/agent-tools"},
        ]
        for label, pr_url in (
            ("unknown_pull", "https://github.com/x/unknown/pull/1"),
            ("unknown_dot_git", "https://github.com/x/unknown.git"),
        ):
            with self.subTest(label=label):
                ev = {
                    "topic": "work.done",
                    "actor": "Claude Code",
                    "idempotency_key": f"k-{label}",
                    "refs": {"pr": pr_url},
                }
                prompted: list[tuple[str, str]] = []
                dr = bus_router._deliver_herdr(ev, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes, prompted))
                self.assertEqual(dr.status, "delivered")
                self.assertEqual(prompted, [("default", "w1:pA")])

    def test_herdr_unmapped_explicit_repo_still_returns_unavailable(self) -> None:
        cfg = _router_config()
        seat_cfg = cfg["seats"]["Antigravity"]
        ev = {
            "topic": "work.owed",
            "actor": "Claude Code",
            "idempotency_key": "k-explicit-unmapped",
            "refs": {"repo": "x/unknown"},
        }
        panes = [
            {"pane_id": "w1:pA", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/agent-tools"},
        ]
        prompted: list[tuple[str, str]] = []
        dr = bus_router._deliver_herdr(ev, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes, prompted))
        self.assertEqual(dr.status, "unavailable")
        self.assertEqual(prompted, [])

    def test_cli_oneshot_uses_inferred_repo_cwd_and_falls_back_when_unmapped(self) -> None:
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
            {"adapter": "cli_oneshot", "command": ["/bin/echo", "{prompt}"], "timeout": 10, "cwd": "/tmp/fallback"},
            config=cfg,
            dry_run=False,
            run_cmd=fake_run,
        )
        self.assertEqual(res.status, "delivered")

        ev_unknown = {
            "topic": "work.done",
            "actor": "Claude Code",
            "idempotency_key": "k-cli-unknown",
            "refs": {"pr": "https://github.com/x/unknown/pull/1"},
        }
        res_unknown = bus_router._deliver_one(
            ev_unknown,
            "Antigravity",
            {"adapter": "cli_oneshot", "command": ["/bin/echo", "{prompt}"], "timeout": 10, "cwd": "/tmp/fallback"},
            config=cfg,
            dry_run=False,
            run_cmd=fake_run,
        )
        self.assertEqual(res_unknown.status, "delivered")
        self.assertEqual(seen_cwds, ["/home/jim/Projects/northidaholabs", "/tmp/fallback"])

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

    def test_inject_repo_ref_edge_cases(self) -> None:
        existing = "publish.py --topic agent.assist --ref repo=cessnajim/existing --note 'hi'"
        self.assertEqual(routing._inject_repo_ref(existing, "cessnajim/new"), existing)

        existing_eq = "publish.py --topic agent.assist --ref=repo=cessnajim/existing --note='hi'"
        self.assertEqual(routing._inject_repo_ref(existing_eq, "cessnajim/new"), existing_eq)

        note_eq = "publish.py --topic agent.assist --ref service=dns --note='check records'"
        self.assertEqual(
            routing._inject_repo_ref(note_eq, "cessnajim/northidaholabs"),
            "publish.py --topic agent.assist --ref service=dns --ref repo=cessnajim/northidaholabs --note='check records'",
        )

        quoted_note = "publish.py --topic agent.assist --ref detail='see --note below' --note 'real note'"
        self.assertEqual(
            routing._inject_repo_ref(quoted_note, "cessnajim/northidaholabs"),
            "publish.py --topic agent.assist --ref detail='see --note below' --ref repo=cessnajim/northidaholabs --note 'real note'",
        )


if __name__ == "__main__":
    unittest.main()
