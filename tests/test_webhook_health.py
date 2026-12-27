#!/usr/bin/env python3
"""Unit tests for bin/webhook_health.py (independent Grok Bot webhook liveness)."""
from __future__ import annotations

import json
import sys
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import webhook_health  # noqa: E402


class _FakeResp:
    def __init__(self, status: int):
        self.status = status

    def getcode(self):
        return self.status

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_healthy_when_failed_json_absent(tmp_path: Path):
    rep = webhook_health.check_health(failed_path=tmp_path / "failed.json")
    assert rep["ok"] is True
    assert rep["webhook_failures"] == []
    assert rep["errors"] == []


def test_detects_grok_bot_and_relayed_seat_failures(tmp_path: Path):
    cfg = tmp_path / "router.json"
    cfg.write_text(json.dumps({
        "seats": {
            "Grok Bot": {"adapter": "webhook", "url_env": "GROK_BOT_WEBHOOK_URL"},
            "Job Search": {"relay_via": "Grok Bot"},
            "Claude Code": {"adapter": "cli_oneshot"},
        }
    }))
    failed = tmp_path / "failed.json"
    failed.write_text(json.dumps({
        "items": {
            "k1": {"seat": "Job Search", "adapter": "webhook", "status": "error", "attempts": 3, "last_error": "HTTP 502"},
            "k2": {"seat": "Claude Code", "adapter": "cli_oneshot", "status": "error", "attempts": 1, "last_error": "timeout"},
        }
    }))
    rep = webhook_health.check_health(failed_path=failed, config_path=cfg)
    assert rep["ok"] is False
    assert len(rep["webhook_failures"]) == 1
    assert rep["webhook_failures"][0]["seat"] == "Job Search"
    assert rep["webhook_failures"][0]["attempts"] == 3


def test_corrupt_failed_json_raises_alert(tmp_path: Path):
    failed = tmp_path / "failed.json"
    failed.write_text("{bad json")
    rep = webhook_health.check_health(failed_path=failed)
    assert rep["ok"] is False
    assert rep["errors"]


def test_probe_accepts_200_and_405_and_fails_on_503():
    r200 = webhook_health.probe_webhook(
        "https://example.test/hook?token=SECRET",
        opener=lambda req, timeout=5: _FakeResp(200),
    )
    assert r200["ok"] is True
    assert "SECRET" not in r200["url"]

    def raise_405(req, timeout=5):
        raise urllib.error.HTTPError(req.full_url, 405, "Method Not Allowed", {}, None)

    r405 = webhook_health.probe_webhook("https://example.test/hook", opener=raise_405)
    assert r405["ok"] is True
    assert r405["status_code"] == 405

    def raise_503(req, timeout=5):
        raise urllib.error.HTTPError(req.full_url, 503, "Service Unavailable", {}, None)

    r503 = webhook_health.probe_webhook("https://example.test/hook", opener=raise_503)
    assert r503["ok"] is False
    assert r503["status_code"] == 503


def test_cli_exit_codes(tmp_path: Path, capsys):
    failed = tmp_path / "failed.json"
    assert webhook_health.main(["--failed-path", str(failed)]) == 0
    assert capsys.readouterr().out == ""

    failed.write_text(json.dumps({
        "items": {"k1": {"seat": "Grok Bot", "adapter": "webhook", "status": "error", "attempts": 2, "last_error": "conn refused"}}
    }))
    rc = webhook_health.main(["--failed-path", str(failed), "--json"])
    assert rc == 2
    data = json.loads(capsys.readouterr().out)
    assert data["ok"] is False
    assert len(data["webhook_failures"]) == 1
