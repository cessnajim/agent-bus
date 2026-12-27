#!/usr/bin/env python3
"""Unit tests for bin/ge_sync_from_fte_submit.py (using tmp dirs, never live GE data)."""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import ge_sync_from_fte_submit as ge  # noqa: E402


def test_slug_and_opp_id_derivation():
    assert ge.company_slug("Acme Corp, Inc.") == "acme-corp-inc"
    assert ge.role_slug("Vice President of Engineering") == "vp-engineering"
    assert ge.role_slug("Senior Director of Product Management") == "senior-dir-product-management"
    assert ge.derive_opp_id("Geotab", "Head of Product & Engineering") == "geotab-head-product-engineering"
    assert ge.key_norm("  Acme, Inc. ") == "acmeinc"


def test_event_date_prefers_submitted_on_then_event_ts():
    assert ge.event_date({"submitted_on": "2026-12-20"}, {"ts": "2026-12-27T09:00:00-08:00"}) == "2026-12-20"
    assert ge.event_date({}, {"ts": "2026-12-26T14:30:00-08:00"}) == "2026-12-26"


def test_resolve_opp_id_matches_source_id_title_packet_and_derives_new():
    tracker = {
        "companies": [{"id": "geotab", "company": "Geotab", "harvest_names": ["Geotab Inc"]}],
        "opportunities": [
            {"id": "geotab-head-domain", "company": "Geotab", "title": "Head of Domain, Product & Engineering", "source_id": "gh-123"},
        ],
    }
    assert ge.find_company(tracker["companies"], "Geotab Inc")["id"] == "geotab"
    assert ge.resolve_opp_id(tracker, "Geotab", "Other Title", "gh-123", "", "") == "geotab-head-domain"
    assert ge.resolve_opp_id(tracker, "Geotab", "Head of Domain, Product & Engineering", "new-id", "", "") == "geotab-head-domain"
    assert ge.resolve_opp_id(tracker, "Cerence", "Principal PM", "cer-1", "/workspace/packets/cerence-principal-pm", "") == "cerence-principal-pm"
    assert ge.resolve_opp_id(tracker, "Optimizely", "Vice President of Engineering", "opt-1", "", "") == "optimizely-vp-engineering"


def test_upsert_opportunity_and_company_idempotent():
    tracker = {"companies": [], "opportunities": [], "meta": {}}
    refs = {
        "company": "Cerence",
        "role": "Senior Principal Product Manager, Robotics",
        "source_id": "cerence-999",
        "packet_path": "/workspace/packets/cerence",
        "url": "https://jobs.example/cerence-999",
    }
    opp_id = ge.derive_opp_id(refs["company"], refs["role"])
    action1 = ge.upsert_opportunity(tracker, opp_id, refs, "2026-12-26", "bus-key-1", "Job Search")
    assert action1 == "inserted"
    ge.upsert_company(tracker, refs, "2026-12-26", opp_id, "bus-key-1")
    assert len(tracker["opportunities"]) == 1
    assert len(tracker["companies"]) == 1
    assert ge.submitted_count(tracker) == 1

    tracker["opportunities"][0]["status"] = "screen"
    action2 = ge.upsert_opportunity(tracker, opp_id, refs, "2026-12-26", "bus-key-1", "Job Search")
    assert action2 == "updated"
    ge.upsert_company(tracker, refs, "2026-12-26", opp_id, "bus-key-1")
    assert len(tracker["opportunities"]) == 1
    assert len(tracker["companies"]) == 1
    assert tracker["opportunities"][0]["status"] == "screen"
    assert tracker["opportunities"][0]["submitted_on"] == "2026-12-26"


def test_main_end_to_end_and_events_idempotency(tmp_path: Path, monkeypatch):
    tracker_path = tmp_path / "tracker.json"
    events_path = tmp_path / "events.jsonl"
    tracker_path.write_text(json.dumps({"companies": [], "opportunities": [], "meta": {}}))

    monkeypatch.setattr(ge, "PIPELINE", tmp_path)
    monkeypatch.setattr(ge, "TRACKER", tracker_path)
    monkeypatch.setattr(ge, "EVENTS", events_path)
    monkeypatch.setattr(ge, "render_canvas", lambda dry_run: {"ok": True, "skipped": True})
    monkeypatch.setattr(ge, "publish_ge_synced", lambda count, opp_id, day, dry_run, skip: {"ok": True, "skipped": True})

    event = {
        "topic": "fte.submit",
        "actor": "Job Search",
        "ts": "2026-12-27T08:00:00-08:00",
        "idempotency_key": "fte.submit:opti:2026-12-27",
        "refs": {
            "company": "Optimizely",
            "role": "VP of Engineering",
            "source_id": "opti-42",
            "packet_path": "/workspace/packets/opti-42",
        },
    }
    ev_json = json.dumps(event)

    monkeypatch.setattr(sys, "argv", ["ge_sync_from_fte_submit.py", "--event-json", ev_json, "--dry-run", "--skip-publish"])
    assert ge.main() == 0
    assert json.loads(tracker_path.read_text())["opportunities"] == []
    assert not events_path.exists()

    monkeypatch.setattr(sys, "argv", ["ge_sync_from_fte_submit.py", "--event-json", ev_json, "--skip-publish"])
    assert ge.main() == 0
    t1 = json.loads(tracker_path.read_text())
    assert len(t1["opportunities"]) == 1
    assert t1["opportunities"][0]["submitted_on"] == "2026-12-27"
    assert len(events_path.read_text().splitlines()) == 1

    # Second run is idempotent on both tracker and events.jsonl
    monkeypatch.setattr(sys, "argv", ["ge_sync_from_fte_submit.py", "--event-json", ev_json, "--skip-publish"])
    assert ge.main() == 0
    t2 = json.loads(tracker_path.read_text())
    assert len(t2["opportunities"]) == 1
    assert len(t2["companies"]) == 1
    assert len(events_path.read_text().splitlines()) == 1


def test_main_missing_refs_soft_fails_and_missing_or_corrupt_tracker_hard_fails(tmp_path: Path, monkeypatch):
    tracker_path = tmp_path / "tracker.json"
    monkeypatch.setattr(ge, "PIPELINE", tmp_path)
    monkeypatch.setattr(ge, "TRACKER", tracker_path)
    monkeypatch.setattr(ge, "EVENTS", tmp_path / "events.jsonl")

    valid_ev = json.dumps({
        "topic": "fte.submit",
        "actor": "Job Search",
        "refs": {"company": "Acme", "role": "VP Eng", "source_id": "a1", "packet_path": "/tmp/p"},
    })
    # Missing tracker.json -> hard fail (non-zero)
    monkeypatch.setattr(sys, "argv", ["ge_sync_from_fte_submit.py", "--event-json", valid_ev, "--skip-publish"])
    assert ge.main() != 0

    # Corrupt tracker.json -> hard fail (non-zero)
    tracker_path.write_text("{corrupt")
    assert ge.main() != 0

    # Missing required refs with valid tracker -> soft fail (0)
    tracker_path.write_text(json.dumps({"companies": [], "opportunities": [], "meta": {}}))
    bad_ev = json.dumps({"topic": "fte.submit", "actor": "Job Search", "refs": {"company": "OnlyCo"}})
    monkeypatch.setattr(sys, "argv", ["ge_sync_from_fte_submit.py", "--event-json", bad_ev, "--skip-publish"])
    assert ge.main() == 0
    assert json.loads(tracker_path.read_text())["opportunities"] == []
