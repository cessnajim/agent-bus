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


def _mini_catalog(liveness_dir: Path, heartbeat_dir: Path | None = None, snapshot: str | None = None) -> dict:
    cov = {
        "liveness_log_dirs": [str(liveness_dir)],
        "agents": {
            "Consulting": {"silent_days": 2, "opportunity_driven": True, "context_log_names": ["Consulting"]},
            "Job Search": {"silent_days": 2, "opportunity_driven": True},
        },
        "actor_aliases": {"investment": "Consulting", "fte-apply": "Job Search"},
    }
    if heartbeat_dir is not None:
        cov["heartbeat_dirs"] = [str(heartbeat_dir)]
    if snapshot is not None:
        cov["liveness_snapshot"] = snapshot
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
    now = datetime(2026, 12, 27, 12, 0, tzinfo=chase.BUS_TZ)
    live = buscov.context_log_liveness(cat, tmp_path, now=now)
    assert live["Consulting"]["date"] == "2026-12-27"
    assert "heartbeat consulting-watch.json" in live["Consulting"]["source"]

    rows = {r["agent"]: r for r in buscov.agent_rows(cat, [], now, 3, live)}
    assert rows["Consulting"]["status"] == "LIVE_NO_DEALS"
    assert rows["Consulting"]["liveness_source"] == "heartbeat consulting-watch.json"
    assert rows["Job Search"]["status"] == "OPPORTUNITY_QUIET"


def test_heartbeat_merges_with_snapshot_and_handles_bad_or_future_dates(tmp_path: Path):
    hb_dir = tmp_path / "hb"
    hb_dir.mkdir()
    # Invalid calendar date must be skipped without crashing buscov/watchdog
    (hb_dir / "bad-date.json").write_text(json.dumps({"agent": "Consulting", "last_run": "2026-13-45"}))
    # Corrupt JSON must be skipped
    (hb_dir / "corrupt.json").write_text("{not json")
    # Far-future date must be rejected (not pin liveness forever)
    (hb_dir / "future.json").write_text(json.dumps({"agent": "Consulting", "date": "2099-01-01"}))
    (hb_dir / "valid.json").write_text(json.dumps({"agent": "Consulting", "date": "2026-12-27"}))
    # Snapshot covers Job Search (must NOT be suppressed just because hb_dir exists!)
    snap = tmp_path / "liveness.json"
    snap.write_text(json.dumps({"agents": {"Job Search": "2026-12-26"}}))

    cat = _mini_catalog(tmp_path / "missing-logs", heartbeat_dir=hb_dir, snapshot="liveness.json")
    now = datetime(2026, 12, 27, 12, 0, tzinfo=chase.BUS_TZ)
    live = buscov.context_log_liveness(cat, tmp_path, now=now)
    assert live["Consulting"]["date"] == "2026-12-27"  # from valid.json; 2099 ignored
    assert live["Job Search"]["date"] == "2026-12-26"  # merged from snapshot

    rows = {r["agent"]: r for r in buscov.agent_rows(cat, [], now, 3, live)}
    assert rows["Consulting"]["status"] == "LIVE_NO_DEALS"
    assert rows["Job Search"]["status"] == "LIVE_NO_DEALS"


def test_heartbeat_utc_z_converts_to_bus_tz_and_infers_filename(tmp_path: Path):
    hb_dir = tmp_path / "hb"
    hb_dir.mkdir()
    # 2026-12-27T02:00:00Z is 2026-12-26 18:00 PT
    (hb_dir / "Consulting.json").write_text(json.dumps({"last_run": "2026-12-27T02:00:00Z"}))
    cat = _mini_catalog(tmp_path / "missing-logs", heartbeat_dir=hb_dir)
    now = datetime(2026, 12, 27, 12, 0, tzinfo=chase.BUS_TZ)
    live = buscov.context_log_liveness(cat, tmp_path, now=now)
    assert live["Consulting"]["date"] == "2026-12-26"
