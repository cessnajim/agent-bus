#!/usr/bin/env python3
"""Unit tests for failed systemd user unit detection in bin/bus_watchdog.py."""
from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))
import bus_watchdog  # noqa: E402


SAMPLE_FAILED = """thumb-bandit-reward.service loaded failed failed Update thumb-bandit rewards
gpu-queue-job-101.scope     loaded failed failed GPU queue worker scope 101
"""


def test_parse_failed_user_units():
    def fake_runner(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=SAMPLE_FAILED, stderr="")

    units = bus_watchdog.check_failed_user_units(runner=fake_runner)
    assert len(units) == 2
    assert units[0]["unit"] == "thumb-bandit-reward.service"
    assert units[0]["sub"] == "failed"
    assert "thumb-bandit" in units[0]["description"]
    assert units[1]["unit"] == "gpu-queue-job-101.scope"


def test_empty_when_no_failed_units_or_systemctl_missing():
    def ok_empty(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    assert bus_watchdog.check_failed_user_units(runner=ok_empty) == []

    def missing(cmd, **kwargs):
        raise FileNotFoundError("systemctl")

    assert bus_watchdog.check_failed_user_units(runner=missing) == []


def test_main_exits_2_on_failed_user_units_even_when_bus_clean(monkeypatch, capsys):
    monkeypatch.setattr(
        bus_watchdog.buscov,
        "build_report",
        lambda **kw: {"now": "2026-12-27T09:00:00-08:00", "silent": [], "missing_downstream": []},
    )
    monkeypatch.setattr(
        bus_watchdog,
        "check_failed_user_units",
        lambda: [{"unit": "thumb-bandit-reward.service", "load": "loaded", "active": "failed", "sub": "failed", "description": "reward job"}],
    )
    rc = bus_watchdog.main(["--json"])
    assert rc == 2
    out = json.loads(capsys.readouterr().out)
    assert len(out["failed_user_units"]) == 1
    assert out["failed_user_units"][0]["unit"] == "thumb-bandit-reward.service"

    # --no-systemd suppresses systemd check and exits 0 when bus is clean
    assert bus_watchdog.main(["--no-systemd"]) == 0
    assert capsys.readouterr().out == ""
