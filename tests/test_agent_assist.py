"""Tests for the agent.assist topic (account info & access blockers via Grok Bot)."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))

import bus_router  # noqa: E402


def _make_root(tmp_path: Path) -> Path:
    root = tmp_path / "bus"
    (root / "catalog").mkdir(parents=True)
    (root / "events").mkdir(parents=True)
    (root / "state").mkdir(parents=True)
    shutil.copy2(REPO / "catalog" / "topics.json", root / "catalog" / "topics.json")
    return root


def _publish(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ, AGENT_BUS_ROOT=str(root))
    return subprocess.run(
        [sys.executable, str(REPO / "bin" / "publish.py"), *args],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )


def _router_config() -> dict:
    return {
        "max_hops": 3,
        "topic_routes": {
            "agent.assist": [
                {
                    "targets": ["refs.helper"],
                    "when_refs": {"action": "requested"},
                },
                {
                    "targets": ["refs.requester"],
                    "when_refs": {"action": ["resolved", "blocked_on_jim"]},
                },
            ]
        },
        "seats": {
            "Grok Bot": {"adapter": "webhook", "agent_id": bus_router.LARRY_ID, "url_env": "GROK_BOT_WEBHOOK_URL"},
            "Antigravity": {"adapters": ["cli_oneshot"], "command": ["agy", "-p", "{prompt}"]},
            "Claude Code": {"adapters": ["cli_oneshot"], "command": ["claude", "-p", "{prompt}"]},
        },
    }


def test_agent_assist_publish_validation(tmp_path: Path) -> None:
    root = _make_root(tmp_path)

    ok = _publish(
        root,
        "--topic", "agent.assist",
        "--actor", "antigravity",
        "--key", "agent-assist-dns-1-req",
        "--ref", "request_id=dns-1",
        "--ref", "requester=Antigravity",
        "--ref", "helper=Grok Bot",
        "--ref", "action=requested",
        "--ref", "service=cloudflare",
        "--ref", "target_store=.env",
        "--note", "Need zone ID for northidaholabs.com",
    )
    assert ok.returncode == 0, ok.stderr
    assert json.loads(ok.stdout)["status"] == "published"

    missing = _publish(
        root,
        "--topic", "agent.assist",
        "--actor", "antigravity",
        "--key", "agent-assist-dns-missing",
        "--ref", "request_id=dns-2",
        "--ref", "action=requested",
    )
    assert missing.returncode != 0
    assert "missing required refs" in (missing.stderr + missing.stdout)

    bad_enum = _publish(
        root,
        "--topic", "agent.assist",
        "--actor", "antigravity",
        "--key", "agent-assist-dns-bad",
        "--ref", "request_id=dns-3",
        "--ref", "requester=Antigravity",
        "--ref", "helper=Grok Bot",
        "--ref", "action=escalated",
        "--ref", "service=cloudflare",
    )
    assert bad_enum.returncode != 0
    assert "invalid action" in (bad_enum.stderr + bad_enum.stdout)


def test_agent_assist_routing_and_self_loop_guard() -> None:
    cfg = _router_config()

    req = {
        "topic": "agent.assist",
        "actor": "Antigravity",
        "idempotency_key": "aa-1-req",
        "refs": {
            "request_id": "aa-1",
            "requester": "Antigravity",
            "helper": "Grok Bot",
            "action": "requested",
            "service": "winget",
        },
    }
    assert bus_router.resolve_targets(req, cfg) == ["Grok Bot"]

    # Self-loop guard: helper publishing requested to itself does not wake itself
    self_req = dict(req, actor="Grok Bot")
    assert bus_router.resolve_targets(self_req, cfg) == []

    res = {
        "topic": "agent.assist",
        "actor": "Grok Bot",
        "idempotency_key": "aa-1-res",
        "refs": {
            "request_id": "aa-1",
            "requester": "Antigravity",
            "helper": "Grok Bot",
            "action": "resolved",
            "service": "winget",
        },
    }
    assert bus_router.resolve_targets(res, cfg) == ["Antigravity"]

    blocked = {
        "topic": "agent.assist",
        "actor": "Grok Bot",
        "idempotency_key": "aa-1-blocked",
        "refs": {
            "request_id": "aa-1",
            "requester": "Claude Code",
            "helper": "Grok Bot",
            "action": "blocked_on_jim",
            "service": "mcp-registry",
            "ask_id": "ask-42",
        },
    }
    assert bus_router.resolve_targets(blocked, cfg) == ["Claude Code"]


def test_agent_assist_build_prompt_all_actions() -> None:
    p_req = bus_router.build_prompt({
        "topic": "agent.assist",
        "actor": "Antigravity",
        "idempotency_key": "aa-1-req",
        "refs": {
            "request_id": "aa-1",
            "requester": "Antigravity",
            "helper": "Grok Bot",
            "action": "requested",
            "service": "github-org",
            "target_store": "GitHub Secrets",
            "hop": 1,
        },
        "note": "Create org secret NPM_TOKEN without echoing it",
    }, "Grok Bot")
    assert "WITHOUT bothering Jim" in p_req
    assert "Never put raw passwords, tokens, or API keys on the bus" in p_req
    assert "GitHub Secrets" in p_req
    assert "hop=2" in p_req
    assert "blocked_on_jim" in p_req

    p_res = bus_router.build_prompt({
        "topic": "agent.assist",
        "actor": "Grok Bot",
        "idempotency_key": "aa-1-res",
        "refs": {
            "request_id": "aa-1",
            "requester": "Antigravity",
            "helper": "Grok Bot",
            "action": "resolved",
            "service": "github-org",
        },
        "note": "NPM_TOKEN set in GitHub Secrets",
    }, "Antigravity")
    assert "resolved assist request aa-1" in p_res
    assert "Do not re-request" in p_res

    p_blk = bus_router.build_prompt({
        "topic": "agent.assist",
        "actor": "Grok Bot",
        "idempotency_key": "aa-1-blk",
        "refs": {
            "request_id": "aa-1",
            "requester": "Antigravity",
            "helper": "Grok Bot",
            "action": "blocked_on_jim",
            "service": "github-org",
            "ask_id": "ask-99",
        },
        "note": "Need Jim to approve org invite",
    }, "Antigravity")
    assert "escalated to Jim" in p_blk
    assert "ask_id=ask-99" in p_blk
    assert "Stay paused" in p_blk
