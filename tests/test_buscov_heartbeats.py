#!/usr/bin/env python3
"""Unit tests for bin/buscov.py overwritten watch heartbeat liveness support."""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import buscov  # noqa: E402
import chase  # noqa: E402


def _mini_catalog(liveness_dir: Path, heartbeat_dir: Path | None = None) -> dict:
    cov = {
        "liveness_log_dirs": [str(liveness_dir)],
        "agents": {
            "Consulting": {"silent_days": 2, "opportunity_driven": True, "context_log_names": ["Consulting"]},
            "Job Search": {"silent_days": 2},
        },
        "actor_aliases": {"investment": "Consulting", "fte-apply": "Job Search"},
    }
    if heartbeat_dir is not None:
        cov["heartbeat_dirs"] = [str(heartbeat_dir)]
    return {"version": 8, "agents": {"Consulting": "id1", "Job Search": "id2"}, "topics": {}, "coverage": cov}


def test_heartbeat_json_proves_liveness(tmp_path: Path):
    log_dir = tmp_path / "context-log"
    hb_dir = log_dir / "heartbeats"
    hb_dir.mkdir(parents=True)
    (hb_dir / "consulting-watch.json").write_text(json.dumps({
        "agent": "Consulting",
        "watch": "catalant-hourly",
        "last_run": "2026-12-27T08:15:00-08:00",
        "last_hit": "2026-12-24T10:00:00-08:00",
    }))
    cat = _mini_catalog(log_dir)
    live = buscov.context_log_liveness(cat, tmp_path)
    assert live["Consulting"]["date"] == "2026-12-27"
    assert "heartbeat consulting-watch.json" in live["Consulting"]["source"]

    now = datetime(2026, 12, 27, 12, 0, tzinfo=chase.BUS_TZ)
    rows = {r["agent"]: r for r in buscov.agent_rows(cat, [], now, 3, live)}
    assert rows["Consulting"]["status"] == "LIVE_NO_DEALS"
    assert rows["Consulting"]["liveness_source"] == "heartbeat consulting-watch.json"
    assert rows["Job Search"]["status"] == "NEVER"


def test_heartbeat_overrides_older_daily_log_and_respects_alias(tmp_path: Path):
    log_dir = tmp_path / "logs"
    hb_dir = tmp_path / "custom-hb"
    log_dir.mkdir()
    hb_dir.mkdir()
    (log_dir / "2026-12-20.md").write_text("- 9:00 AM PT, Consulting: nothing new\n")
    (hb_dir / "job-search.json").write_text(json.dumps({
        "agent": "fte-apply",
        "ts": "2026-12-27T07:00:00-08:00",
    }))
    (hb_dir / "consulting.json").write_text(json.dumps({
        "agent": "Consulting",
        "date": "2026-12-26",
    }))
    cat = _mini_catalog(log_dir)
    live = buscov.context_log_liveness(cat, tmp_path, heartbeat_dirs=[hb_dir])
    assert live["Consulting"]["date"] == "2026-12-26"
    assert live["Job Search"]["date"] == "2026-12-27"


def test_heartbeat_ignores_corrupt_json_and_infers_agent_from_filename(tmp_path: Path):
    hb_dir = tmp_path / "hb"
    hb_dir.mkdir()
    (hb_dir / "bad.json").write_text("{not json")
    (hb_dir / "Consulting.json").write_text(json.dumps({"last_run": "2026-12-27T06:00:00-08:00"}))
    cat = _mini_catalog(tmp_path / "missing-logs", heartbeat_dir=hb_dir)
    live = buscov.context_log_liveness(cat, tmp_path)
    assert live["Consulting"]["date"] == "2026-12-27"
