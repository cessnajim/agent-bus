#!/usr/bin/env python3
"""Unit tests for bin/webhook_health.py (including bus_router failed.json contract)."""
from __future__ import annotations

import json
import sys
import urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import bus_router  # noqa: E402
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


def test_contract_with_real_bus_router_failed_json(tmp_path: Path, monkeypatch):
    """Feed a real failed.json written by bus_router.route_pending into webhook_health."""
    (tmp_path / "catalog").mkdir()
    (tmp_path / "events").mkdir()
    (tmp_path / "state" / "router").mkdir(parents=True)
    (tmp_path / "catalog" / "topics.json").write_text((ROOT / "catalog" / "topics.json").read_text())
    (tmp_path / "events" / "2026-12-27.jsonl").write_text(json.dumps({
        "ts": "2026-12-27T09:00:00-08:00",
        "topic": "work.owed",
        "actor": "Admin",
        "idempotency_key": "work.owed:test-wh:2026-12-27",
        "refs": {"owner": "Job Search", "repo": "agent-bus", "done_when": "merged"},
        "note": "test",
    }) + "\n")

    monkeypatch.setenv("GROK_BOT_WEBHOOK_URL", "https://hooks.example.test/secret-token-xyz")
    config = {
        "seats": {
            "Grok Bot": {"adapters": ["webhook"], "url_env": "GROK_BOT_WEBHOOK_URL"},
            "Job Search": {"relay_via": "Grok Bot"},
        },
        "retry": {"max_attempts": 4, "backoff_seconds": [60, 120, 240]},
    }
    cfg_path = tmp_path / "router.json"
    cfg_path.write_text(json.dumps(config))

    bus_router.route_pending(
        tmp_path,
        config,
        dry_run=False,
        now_epoch=1798390800.0,
        http_post=lambda url, hdrs, body, to: (502, "bad gateway"),
        publish_alert=lambda root, alert: None,
    )

    failed_path = tmp_path / "state" / "router" / "failed.json"
    assert failed_path.exists()
    rep = webhook_health.check_health(failed_path=failed_path, config_path=cfg_path)
    assert rep["ok"] is False
    assert len(rep["webhook_failures"]) == 1
    assert rep["webhook_failures"][0]["seat"] == "Job Search"
    assert rep["webhook_failures"][0]["status"] == "retrying"
    assert rep["webhook_failures"][0]["adapter"] == "webhook"


def test_ignores_resolved_entries_and_matches_larry_alias_and_agent_id(tmp_path: Path):
    cfg = tmp_path / "router.json"
    cfg.write_text(json.dumps({
        "seats": {
            "Grok Bot": {"adapters": ["webhook"], "url_env": "GROK_BOT_WEBHOOK_URL"},
            "CustomSeat": {"agent_id": bus_router.LARRY_ID},
            "Claude Code": {"adapter": "cli_oneshot"},
        }
    }))
    failed = tmp_path / "failed.json"
    failed.write_text(json.dumps({
        "entries": {
            "k_resolved": {"seat": "Grok Bot", "status": "resolved", "attempts": 1, "last_detail": "ok"},
            "k_larry": {"seat": "larry", "status": "dead_letter", "attempts": 4, "last_detail": "HTTP 503", "adapter_trace": [{"adapter": "webhook"}]},
            "k_custom": {"seat": "CustomSeat", "status": "retrying", "attempts": 2, "last_detail": "timeout"},
            "k_cli": {"seat": "Claude Code", "status": "retrying", "attempts": 1, "last_detail": "timeout"},
        },
        "alerted": [],
        "evicted": 0,
    }))
    rep = webhook_health.check_health(failed_path=failed, config_path=cfg)
    assert rep["ok"] is False
    seats = {f["seat"] for f in rep["webhook_failures"]}
    assert seats == {"larry", "CustomSeat"}


def test_probe_sanitizes_path_userinfo_query_and_blocks_non_http(tmp_path: Path):
    r200 = webhook_health.probe_webhook(
        "https://user:pass@example.test:8443/hooks/SECRET_TOKEN?api_key=LEAK",
        opener=lambda req, timeout=5: _FakeResp(200),
    )
    assert r200["ok"] is True
    assert r200["url"] == "https://example.test:8443"
    assert "SECRET_TOKEN" not in r200["url"]
    assert "LEAK" not in r200["url"]
    assert "pass" not in r200["url"]

    r_file = webhook_health.probe_webhook("file:///etc/passwd")
    assert r_file["ok"] is False
    assert "etc/passwd" not in r_file["detail"]

    def raise_405(req, timeout=5):
        raise urllib.error.HTTPError(req.full_url, 405, "Method Not Allowed", {}, None)

    assert webhook_health.probe_webhook("https://example.test/h", opener=raise_405)["ok"] is True

    def raise_503(req, timeout=5):
        raise urllib.error.HTTPError(req.full_url, 503, "Service Unavailable", {}, None)

    r503 = webhook_health.probe_webhook("https://example.test/h", opener=raise_503)
    assert r503["ok"] is False
    assert r503["status_code"] == 503


def test_probe_loads_url_from_env_file(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("GROK_BOT_WEBHOOK_URL", raising=False)
    env_file = tmp_path / "router.env"
    env_file.write_text('GROK_BOT_WEBHOOK_URL="https://hooks.example.test/tok/123"\n')
    cfg = tmp_path / "router.json"
    cfg.write_text(json.dumps({"seats": {"Grok Bot": {"adapters": ["webhook"], "url_env": "GROK_BOT_WEBHOOK_URL"}}}))
    rep = webhook_health.check_health(
        failed_path=tmp_path / "failed.json",
        config_path=cfg,
        env_file=env_file,
        do_probe=True,
        opener=lambda req, timeout=5: _FakeResp(200),
    )
    assert rep["ok"] is True
    assert rep["probe"]["url"] == "https://hooks.example.test"


def test_corrupt_failed_json_and_cli_exit_codes(tmp_path: Path, capsys):
    failed = tmp_path / "failed.json"
    assert webhook_health.main(["--failed-path", str(failed)]) == 0
    assert capsys.readouterr().out == ""

    failed.write_text("{bad json")
    rc = webhook_health.main(["--failed-path", str(failed), "--json"])
    assert rc == 2
    data = json.loads(capsys.readouterr().out)
    assert data["ok"] is False
    assert data["errors"]


def test_rate_deferred_entries_are_not_reported_as_failures(tmp_path: Path, monkeypatch):
    """Drive route_pending past max_wakes_per_window and confirm rate_deferred entries do not alert."""
    (tmp_path / "catalog").mkdir()
    (tmp_path / "events").mkdir()
    (tmp_path / "state" / "router").mkdir(parents=True)
    (tmp_path / "catalog" / "topics.json").write_text((ROOT / "catalog" / "topics.json").read_text())
    rows = [
        json.dumps({
            "ts": f"2026-12-27T09:00:0{i}-08:00",
            "topic": "work.owed",
            "actor": "Admin",
            "idempotency_key": f"work.owed:rl-{i}:2026-12-27",
            "refs": {"owner": "Job Search", "repo": "agent-bus", "done_when": "merged"},
            "note": f"burst {i}",
        })
        for i in range(4)
    ]
    (tmp_path / "events" / "2026-12-27.jsonl").write_text(chr(10).join(rows) + chr(10))

    monkeypatch.setenv("GROK_BOT_WEBHOOK_URL", "https://hooks.example.test/tok")
    config = {
        "seats": {
            "Grok Bot": {"adapter": "webhook", "url_env": "GROK_BOT_WEBHOOK_URL", "max_wakes_per_window": 2, "window_seconds": 300},
            "Job Search": {"relay_via": "Grok Bot", "adapter": "webhook", "agent_id": "job-search-test-id", "max_wakes_per_window": 2, "window_seconds": 300},
        },
        "defaults": {"max_wakes_per_window": 2, "window_seconds": 300},
    }
    cfg_path = tmp_path / "router.json"
    cfg_path.write_text(json.dumps(config))

    bus_router.route_pending(
        tmp_path,
        config,
        dry_run=False,
        now_epoch=1798390800.0,
        http_post=lambda url, hdrs, body, to: (200, "ok"),
        publish_alert=lambda root, alert: None,
    )

    failed_path = tmp_path / "state" / "router" / "failed.json"
    assert failed_path.exists()
    raw = json.loads(failed_path.read_text())
    assert any(e.get("alert_status") == "rate_deferred" for e in raw["entries"].values())

    rep = webhook_health.check_health(failed_path=failed_path, config_path=cfg_path, now_epoch=1798390800.0)
    assert rep["ok"] is True
    assert rep["webhook_failures"] == []


def test_old_dead_letter_does_not_alert_forever(tmp_path: Path):
    cfg = tmp_path / "router.json"
    cfg.write_text(json.dumps({"seats": {"Grok Bot": {"adapters": ["webhook"], "url_env": "GROK_BOT_WEBHOOK_URL"}}}))
    now_ep = 1798390800.0
    old_ep = now_ep - (72 * 3600)
    recent_ep = now_ep - (2 * 3600)
    failed = tmp_path / "failed.json"
    failed.write_text(json.dumps({
        "entries": {
            "old_dl": {"seat": "Grok Bot", "status": "dead_letter", "attempts": 4, "updated_at": "2026-12-24T08:00:00-08:00", "last_detail": "HTTP 503"},
            "recent_dl": {"seat": "Grok Bot", "status": "dead_letter", "attempts": 4, "updated_at": recent_ep, "last_detail": "HTTP 503"},
        }
    }))
    rep = webhook_health.check_health(failed_path=failed, config_path=cfg, now_epoch=now_ep, dead_letter_max_age_hours=48.0)
    assert rep["ok"] is False
    assert [f["key"] for f in rep["webhook_failures"]] == ["recent_dl"]

    # When only the old dead letter exists, health is OK
    failed.write_text(json.dumps({
        "entries": {
            "old_dl": {"seat": "Grok Bot", "status": "dead_letter", "attempts": 4, "updated_at": "2026-12-24T08:00:00-08:00", "last_detail": "HTTP 503"},
        }
    }))
    rep2 = webhook_health.check_health(failed_path=failed, config_path=cfg, now_epoch=now_ep, dead_letter_max_age_hours=48.0)
    assert rep2["ok"] is True
    assert rep2["webhook_failures"] == []
