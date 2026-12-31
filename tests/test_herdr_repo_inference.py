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
        "topic_repos": {
            "pcc.bug_reported": "northidaholabs/pointcloudcraft",
        },
        "lane_repos": {
            "nil": "cessnajim/northidaholabs",
            "north_idaho_labs": "cessnajim/northidaholabs",
            "nil_site": "cessnajim/northidaholabs",
            "latah": "cessnajim/latah-dispatch",
            "latah_dispatch": "cessnajim/latah-dispatch",
            "news_latah": "cessnajim/latah-dispatch",
            "naturenet_site": "cessnajim/naturenet-site",
            "weather_brief": "cessnajim/weather-brief",
            "pcc": "northidaholabs/pointcloudcraft",
            "pointcloudcraft": "northidaholabs/pointcloudcraft",
        },
        "site_repos": {
            "northidaholabs.com": "cessnajim/northidaholabs",
            "www.northidaholabs.com": "cessnajim/northidaholabs",
            "bim.northidaholabs.com": "cessnajim/northidaholabs",
            "news.latah.northidaholabs.com": "cessnajim/latah-dispatch",
            "naturenet.ai": "cessnajim/naturenet-site",
            "www.naturenet.ai": "cessnajim/naturenet-site",
            "atlas.naturenet.ai": "cessnajim/naturenet-site",
        },
        "product_repos": {
            "pointcloudcraft": "northidaholabs/pointcloudcraft",
            "corridor/pcc": "northidaholabs/pointcloudcraft",
            "laz-to-dxf": "northidaholabs/laz-to-dxf-plugins",
            "laz-to-dxf-plugins": "northidaholabs/laz-to-dxf-plugins",
            "northidaholabs.com": "cessnajim/northidaholabs",
            "naturenet-site": "cessnajim/naturenet-site",
            "naturenetdatahub": "cessnajim/naturenetdatahub",
            "weather-brief": "cessnajim/weather-brief",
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
    def test_empty_config_has_no_hidden_org_defaults(self) -> None:
        cases = [
            {"topic": "pcc.bug_reported", "refs": {"bug_id": "pcc-1"}},
            {"topic": "critic.pass.outbound", "refs": {"lane": "nil"}},
            {"topic": "agent.assist", "refs": {"site": "bim.northidaholabs.com"}},
            {"topic": "work.done", "refs": {"product": "pointcloudcraft"}},
        ]
        for ev in cases:
            with self.subTest(event=ev):
                self.assertEqual(bus_router._infer_event_repo(ev, config={}), "")

    def test_infer_event_repo_variants(self) -> None:
        cfg = _router_config()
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
                "pcc_bug_topic_default_from_config",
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
                "github_pr_url_query_terminator",
                {"topic": "work.done", "refs": {"pr": "https://github.com/cessnajim/weather-brief?tab=x"}},
                "cessnajim/weather-brief",
            ),
            (
                "github_pr_url_fragment_terminator",
                {"topic": "work.done", "refs": {"pr": "https://github.com/cessnajim/weather-brief#readme"}},
                "cessnajim/weather-brief",
            ),
            (
                "github_pr_url_www_host",
                {"topic": "work.done", "refs": {"pr": "https://www.github.com/cessnajim/weather-brief/pull/55"}},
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
                self.assertEqual(bus_router._infer_event_repo(ev, config=cfg), expected)

    def test_pcc_bug_with_foreign_pr_url_routes_to_pr_repo(self) -> None:
        cfg = _router_config()
        ev = {
            "topic": "pcc.bug_reported",
            "refs": {
                "bug_id": "pcc-99",
                "pr": "https://github.com/cessnajim/northidaholabs/pull/99",
            },
        }
        self.assertEqual(bus_router._infer_event_repo(ev, config=cfg), "cessnajim/northidaholabs")
        self.assertEqual(
            bus_router._infer_event_repo({"topic": "pcc.bug_reported", "refs": {"bug_id": "pcc-99"}}, config=cfg),
            "northidaholabs/pointcloudcraft",
        )

    def test_mixed_case_repo_lookup(self) -> None:
        cfg = _router_config()
        seat_cfg = cfg["seats"]["Antigravity"]
        panes = [
            {"pane_id": "w1:p3", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/northidaholabs"},
            {"pane_id": "w1:pA", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/agent-tools"},
        ]

        ev_explicit = {
            "topic": "work.owed",
            "actor": "Claude Code",
            "idempotency_key": "k-mixed-explicit",
            "refs": {"repo": "CessnaJim/NorthIdahoLabs"},
        }
        prompted: list[tuple[str, str]] = []
        dr = bus_router._deliver_herdr(ev_explicit, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes, prompted))
        self.assertEqual(dr.status, "delivered")
        self.assertEqual(prompted, [("default", "w1:p3")])

        ev_pr = {
            "topic": "work.done",
            "actor": "Claude Code",
            "idempotency_key": "k-mixed-pr",
            "refs": {"pr": "https://github.com/CessnaJim/NorthIdahoLabs/pull/42"},
        }
        seen_cwds: list[str | None] = []

        def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            seen_cwds.append(cwd)
            return 0, "ok"

        res = bus_router._deliver_one(
            ev_pr,
            "Antigravity",
            {"adapter": "cli_oneshot", "command": ["/bin/echo", "{prompt}"], "timeout": 10},
            config=cfg,
            dry_run=False,
            run_cmd=fake_run,
        )
        self.assertEqual(res.status, "delivered")
        self.assertEqual(seen_cwds, ["/home/jim/Projects/northidaholabs"])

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

        # When nil pane exists and is busy, must return unavailable instead of spraying to pcc or agent-tools.
        panes_busy = [
            {"pane_id": "w1:p2", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/pointcloudcraft"},
            {"pane_id": "w1:p3", "agent": "agy", "agent_status": "working", "interactive_ready": True, "cwd": "/home/jim/Projects/northidaholabs"},
            {"pane_id": "w1:pA", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/agent-tools"},
        ]
        prompted_busy: list[tuple[str, str]] = []
        dr_busy = bus_router._deliver_herdr(ev, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes_busy, prompted_busy))
        self.assertEqual(dr_busy.status, "unavailable")
        self.assertEqual(prompted_busy, [])

    def test_herdr_inferred_mapped_repo_no_matching_pane_returns_unavailable(self) -> None:
        cfg = _router_config()
        seat_cfg = cfg["seats"]["Antigravity"]
        ev = {
            "topic": "work.done",
            "actor": "Claude Code",
            "idempotency_key": "k-inferred-no-pane",
            "refs": {"product": "northidaholabs.com"},
        }
        panes_missing = [
            {"pane_id": "w1:p2", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/pointcloudcraft"},
            {"pane_id": "w1:pA", "agent": "agy", "agent_status": "done", "interactive_ready": True, "cwd": "/home/jim/Projects/agent-tools"},
        ]
        prompted_missing: list[tuple[str, str]] = []
        dr_missing = bus_router._deliver_herdr(ev, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes_missing, prompted_missing))
        self.assertEqual(dr_missing.status, "unavailable")
        self.assertEqual(prompted_missing, [])

        # Matching pane exists but is not ready alongside an idle non-matching pane: stay strict.
        panes_unready = [
            {"pane_id": "w1:p2", "agent": "agy", "agent_status": "idle", "interactive_ready": True, "cwd": "/home/jim/Projects/pointcloudcraft"},
            {"pane_id": "w1:p3", "agent": "agy", "agent_status": "idle", "interactive_ready": False, "cwd": "/home/jim/Projects/northidaholabs"},
        ]
        prompted_unready: list[tuple[str, str]] = []
        dr_unready = bus_router._deliver_herdr(ev, "Antigravity", seat_cfg, "herdr_pane", cfg, _mock_herdr(panes_unready, prompted_unready))
        self.assertEqual(dr_unready.status, "unavailable")
        self.assertEqual(prompted_unready, [])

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
        self.assertTrue(with_repo["publish_template"].endswith(" --ref repo=cessnajim/northidaholabs"))

        without_repo = routing.resolve_route(ROOT, kind="account", actor="antigravity")
        self.assertNotIn("--ref repo=", without_repo["publish_template"])

    def test_append_repo_ref_skips_existing(self) -> None:
        existing = "publish.py --topic agent.assist --ref repo=cessnajim/existing --note 'hi'"
        self.assertEqual(routing._append_repo_ref(existing, "cessnajim/new"), existing)

        existing_eq = "publish.py --topic agent.assist --ref=repo=cessnajim/existing --note='hi'"
        self.assertEqual(routing._append_repo_ref(existing_eq, "cessnajim/new"), existing_eq)

        plain = "publish.py --topic agent.assist --ref service=dns --note 'check records'"
        self.assertEqual(
            routing._append_repo_ref(plain, "cessnajim/northidaholabs"),
            "publish.py --topic agent.assist --ref service=dns --note 'check records' --ref repo=cessnajim/northidaholabs",
        )

    def test_template_uses_field_handles_escaped_braces_and_specs(self) -> None:
        escaped_tmpl = "publish.py --topic agent.assist --note '{{repo}}'"
        self.assertFalse(routing._template_uses_field(escaped_tmpl, "repo"))
        self.assertTrue(routing._template_uses_field("publish.py --ref repo={repo!s}", "repo"))
        self.assertTrue(routing._template_uses_field("publish.py --ref repo={repo:s}", "repo"))

        rendered = escaped_tmpl.format(actor="antigravity", owner="Grok Bot", repo="cessnajim/northidaholabs")
        self.assertEqual(
            routing._append_repo_ref(rendered, "cessnajim/northidaholabs"),
            "publish.py --topic agent.assist --note '{repo}' --ref repo=cessnajim/northidaholabs",
        )


if __name__ == "__main__":
    unittest.main()
