"""Failing-first tests for Phase B architectural cleanup:
1. In-process publish.publish_event() (dynamic root, PublishError, zero subprocess forks)
2. Explicit refs.action + TTL worker leases on pcc.bug_reported
3. Extracted router_handlers/pcc_bugs.py domain handler
4. Transactional SQLite WAL router_store.py + telemetry fast-path + webhook_health DB read
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))

import bus_router  # noqa: E402
import chase  # noqa: E402
import pcc_bug_bridge  # noqa: E402
import publish  # noqa: E402
import webhook_health  # noqa: E402


def _make_bus_root(tmp_path: Path) -> Path:
    root = tmp_path / "bus"
    (root / "catalog").mkdir(parents=True)
    (root / "events").mkdir(parents=True)
    (root / "state").mkdir(parents=True)
    shutil.copy2(REPO / "catalog" / "topics.json", root / "catalog" / "topics.json")
    return root


def _write_event(root: Path, day: str, ev: dict) -> None:
    p = root / "events" / f"{day}.jsonl"
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(ev) + "\n")


# ---------------------------------------------------------------------------
# 1. In-process publish.publish_event()
# ---------------------------------------------------------------------------

def test_publish_event_in_process_dynamic_root_and_error(tmp_path: Path) -> None:
    root = _make_bus_root(tmp_path)
    res = publish.publish_event(
        topic="bus.test",
        actor="Admin",
        key="inproc-1",
        refs={"agent": "Admin", "test": True},
        note="hello in-process",
        root=root,
        skip_hooks=True,
    )
    assert res["status"] == "published"
    assert Path(res["path"]).is_file()
    dup = publish.publish_event(
        topic="bus.test",
        actor="Admin",
        key="inproc-1",
        refs={"agent": "Admin", "test": True},
        root=root,
        skip_hooks=True,
    )
    assert dup["status"] == "duplicate"

    with pytest.raises(publish.PublishError) as exc_info:
        publish.publish_event(
            topic="does.not_exist",
            actor="Admin",
            key="bad-1",
            root=root,
            skip_hooks=True,
        )
    assert exc_info.value.exit_code != 0


def test_pcc_bug_bridge_and_router_alert_use_in_process_publish(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = _make_bus_root(tmp_path)
    monkeypatch.setenv("AGENT_BUS_ROOT", str(root))

    with mock.patch.object(subprocess, "run", side_effect=AssertionError("unexpected subprocess fork")):
        rc = pcc_bug_bridge.main([
            "report",
            "--actor", "antigravity",
            "--severity", "low",
            "--component", "cli",
            "--title", "In-process publish test bug",
            "--description", "Should publish without spawning python publish.py subprocess",
        ])
        assert rc == 0

        bus_router._default_publish_alert(
            root,
            {
                "key": "router-failure-inproc-alert",
                "refs": {
                    "event_key": "ev-1",
                    "seat": "Antigravity",
                    "attempts": 1,
                    "status": "corrupt_state_quarantined",
                    "hop": 1,
                },
                "note": "quarantined in-process",
            },
        )

    day_files = list((root / "events").glob("*.jsonl"))
    assert len(day_files) == 1
    lines = [json.loads(line) for line in day_files[0].read_text(encoding="utf-8").splitlines() if line.strip()]
    topics = [e["topic"] for e in lines]
    assert "pcc.bug_reported" in topics
    assert "alert.router_delivery_failed" in topics


# ---------------------------------------------------------------------------
# 2. Explicit refs.action + TTL worker leases
# ---------------------------------------------------------------------------

def test_pcc_bug_refs_action_and_ttl_leases(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    root = _make_bus_root(tmp_path)
    monkeypatch.setenv("AGENT_BUS_ROOT", str(root))

    # Report -> action=reported
    assert pcc_bug_bridge.main([
        "report",
        "--actor", "antigravity",
        "--severity", "medium",
        "--component", "cli",
        "--title", "Lease lifecycle test bug",
        "--description", "Testing action refs and lease TTL expiry/takeover",
    ]) == 0
    rep = json.loads(capsys.readouterr().out)
    bug_id = rep["bug_id"]

    ev_file = next((root / "events").glob("*.jsonl"))
    events = [json.loads(line) for line in ev_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert events[-1]["refs"]["action"] == "reported"

    # Duplicate while new -> action=bumped
    assert pcc_bug_bridge.main([
        "report",
        "--actor", "antigravity",
        "--severity", "medium",
        "--component", "cli",
        "--title", "Lease lifecycle test bug",
        "--description", "Second report should mark bumped",
    ]) == 0
    capsys.readouterr()
    events = [json.loads(line) for line in ev_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert events[-1]["refs"]["action"] == "bumped"

    # Claim with active TTL lease -> stores lease_owner & lease_expires_at
    monkeypatch.setenv("AGENT_BUS_JOB_UNIT", "agent-bus-job-abc123")
    assert pcc_bug_bridge.main([
        "triage", bug_id, "--status", "in_progress", "--actor", "antigravity", "--lease-ttl", "1200",
    ]) == 0
    capsys.readouterr()
    state = json.loads((root / "state" / "pcc_bugs.json").read_text(encoding="utf-8"))
    row = state["bugs"][bug_id]
    assert row["lease_owner"] == "agent-bus-job-abc123"
    assert row["lease_expires_at"]
    events = [json.loads(line) for line in ev_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert events[-1]["refs"]["action"] == "triage_update"

    # Competing claim while lease active -> exit 2
    assert pcc_bug_bridge.main([
        "triage", bug_id, "--status", "in_progress", "--actor", "claude-code", "--lease-owner", "worker-2",
    ]) == 2
    capsys.readouterr()

    # Expire lease manually in snapshot -> competing claim succeeds atomically without --force
    expired_ts = (datetime.now(tz=timezone.utc) - timedelta(seconds=60)).isoformat(timespec="seconds")
    state["bugs"][bug_id]["lease_expires_at"] = expired_ts
    (root / "state" / "pcc_bugs.json").write_text(json.dumps(state, indent=2), encoding="utf-8")

    assert pcc_bug_bridge.main([
        "triage", bug_id, "--status", "in_progress", "--actor", "claude-code", "--lease-owner", "worker-2",
    ]) == 0
    capsys.readouterr()
    state = json.loads((root / "state" / "pcc_bugs.json").read_text(encoding="utf-8"))
    assert state["bugs"][bug_id]["lease_owner"] == "worker-2"

    # Legacy row with no lease_expires_at still requires --force
    del state["bugs"][bug_id]["lease_expires_at"]
    del state["bugs"][bug_id]["lease_owner"]
    (root / "state" / "pcc_bugs.json").write_text(json.dumps(state, indent=2), encoding="utf-8")
    assert pcc_bug_bridge.main([
        "triage", bug_id, "--status", "in_progress", "--actor", "antigravity",
    ]) == 2
    capsys.readouterr()

    # Transition to fixed clears lease fields
    assert pcc_bug_bridge.main([
        "triage", bug_id, "--status", "fixed", "--pr", "https://github.com/northidaholabs/pointcloudcraft/pull/99",
    ]) == 0
    capsys.readouterr()
    state = json.loads((root / "state" / "pcc_bugs.json").read_text(encoding="utf-8"))
    assert "lease_owner" not in state["bugs"][bug_id]
    assert "lease_expires_at" not in state["bugs"][bug_id]

    # Re-report after fixed -> action=reopened
    assert pcc_bug_bridge.main([
        "report",
        "--actor", "antigravity",
        "--severity", "medium",
        "--component", "cli",
        "--title", "Lease lifecycle test bug",
        "--description", "Regression after fix should mark reopened",
    ]) == 0
    capsys.readouterr()
    events = [json.loads(line) for line in ev_file.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert events[-1]["refs"]["action"] == "reopened"


# ---------------------------------------------------------------------------
# 3. Extracted router_handlers/pcc_bugs.py
# ---------------------------------------------------------------------------

def test_router_handler_uses_refs_action_and_legacy_fallback(tmp_path: Path) -> None:
    from router_handlers import pcc_bugs  # noqa: E402

    handler = pcc_bugs.PccBugHandler()
    assert handler.matches_topic("pcc.bug_reported")
    assert not handler.matches_topic("work.owed")

    # Explicit refs.action beats key string conventions
    ev_new = {
        "topic": "pcc.bug_reported",
        "refs": {"bug_id": "pcc-1", "action": "reported", "status": "new", "source": "internal_agent"},
    }
    assert handler.is_new_bug_event(ev_new, "custom-key-format")
    assert not handler.is_triage_event(ev_new, "pcc-triage-misleading")

    ev_triage = {
        "topic": "pcc.bug_reported",
        "refs": {"bug_id": "pcc-1", "action": "triage_update", "status": "fixed"},
    }
    assert handler.is_triage_event(ev_triage, "custom-key-format")
    assert not handler.is_new_bug_event(ev_triage, "pcc-bug-pcc-1-new")

    # Legacy fallback when refs.action absent
    ev_legacy = {"topic": "pcc.bug_reported", "refs": {"bug_id": "pcc-2", "status": "new"}}
    assert handler.is_new_bug_event(ev_legacy, "pcc-bug-pcc-2-new")
    assert handler.is_triage_event(ev_legacy, "pcc-triage-pcc-2-fixed-abc")

    # Expired lease on attempts=0 STILL resolves as external so a rate-deferred wake
    # never spawns a second fixer on top of an active worktree (CLI takeover only).
    root = _make_bus_root(tmp_path)
    expired_ts = (datetime.now(tz=timezone.utc) - timedelta(seconds=60)).isoformat(timespec="seconds")
    (root / "state" / "pcc_bugs.json").write_text(json.dumps({
        "bugs": {
            "pcc-1": {
                "status": "in_progress",
                "lease_owner": "dead-worker",
                "lease_expires_at": expired_ts,
            }
        }
    }), encoding="utf-8")
    action, detail = handler.pre_dispatch_guard(root, ev_new, "custom-key", 0)
    assert action == "resolve"
    assert detail == "pcc_bug_in_progress_external"

    # Active lease on attempts=0 still skips duplicate pickup
    active_ts = (datetime.now(tz=timezone.utc) + timedelta(seconds=600)).isoformat(timespec="seconds")
    (root / "state" / "pcc_bugs.json").write_text(json.dumps({
        "bugs": {
            "pcc-1": {
                "status": "in_progress",
                "lease_owner": "live-worker",
                "lease_expires_at": active_ts,
            }
        }
    }), encoding="utf-8")
    action, detail = handler.pre_dispatch_guard(root, ev_new, "custom-key", 0)
    assert action == "resolve"
    assert detail == "pcc_bug_in_progress_external"

    # Expired lease on attempts>0 dead-letters with clean bug_id (no garbled path)
    (root / "state" / "pcc_bugs.json").write_text(json.dumps({
        "bugs": {
            "pcc-1": {
                "status": "in_progress",
                "lease_owner": "dead-worker",
                "lease_expires_at": expired_ts,
            }
        }
    }), encoding="utf-8")
    action, detail = handler.pre_dispatch_guard(root, ev_new, "custom-key", 1)
    assert action == "dead_letter_stranded"
    assert detail == "pcc-1"
    stranded = handler.build_stranded_details(root, ev_new, "custom-key", "Antigravity", detail)
    assert "fix/pcc-1" in stranded["last_error"]
    assert "(lease expired)" not in stranded["last_error"].split("fix/pcc-1")[1][:20]
    assert "lease expired" in stranded["last_error"]
    assert "triage --force" not in stranded["last_error"]
    assert stranded["alert_key_suffix"] == "stranded"

    # Wake prompt mentions --renew-lease
    prompt = "\n".join(handler.build_prompt_lines(ev_new, "Antigravity", 0))
    assert "--renew-lease" in prompt


# ---------------------------------------------------------------------------
# 4. Transactional SQLite WAL router_store.py + fast-path + webhook_health
# ---------------------------------------------------------------------------

def test_router_store_wal_migration_corrupt_quarantine_and_fast_path(tmp_path: Path) -> None:
    import router_store  # noqa: E402

    root = _make_bus_root(tmp_path)
    cfg = {
        "max_hops": 3,
        "rate_window_seconds": 300,
        "max_wakes_per_window": 3,
        "seats": {
            "Antigravity": {
                "adapters": ["cli_oneshot"],
                "command": ["true"],
                "timeout": 30,
            }
        },
        "topic_routes": {},
    }

    # Route one real event -> creates router.db in WAL mode + exports snapshots
    _write_event(root, "2026-12-28", {
        "topic": "work.owed",
        "actor": "admin",
        "idempotency_key": "wal-1",
        "refs": {"work_id": "w-1", "owner": "Antigravity"},
    })
    res = bus_router.route_pending(
        root, cfg, dry_run=False, now_epoch=1_766_900_000.0,
        run_cmd=lambda *a: (0, "ok"),
    )
    assert [r.status for r in res] == ["delivered"]
    db_path = root / "state" / "router" / "router.db"
    assert db_path.is_file()
    conn = sqlite3.connect(str(db_path))
    mode = conn.execute("PRAGMA journal_mode").fetchone()[0].lower()
    conn.close()
    assert mode == "wal"

    # Unrouted telemetry fast-path: failed.json & delivered.json mtimes must NOT change
    failed_path = root / "state" / "router" / "failed.json"
    delivered_path = root / "state" / "router" / "delivered.json"
    cursor_path = root / "state" / "router" / "cursor.json"
    if not failed_path.exists():
        # Create baseline failed.json snapshot before testing mtime invariance
        failed_path.write_text('{"entries": {}, "alerted": [], "evicted": 0}\n', encoding="utf-8")
    f_mtime_before = failed_path.stat().st_mtime_ns
    d_mtime_before = delivered_path.stat().st_mtime_ns
    time.sleep(0.02)

    _write_event(root, "2026-12-28", {
        "topic": "herdr.agent_status",
        "actor": "herdr-bridge",
        "idempotency_key": "herdr-noise-1",
        "refs": {"session": "default", "pane": "p1", "agent": "agy", "status": "ready", "transition": "finished"},
    })
    res2 = bus_router.route_pending(
        root, cfg, dry_run=False, now_epoch=1_766_900_010.0,
        run_cmd=lambda *a: (0, "ok"),
    )
    assert res2 == []
    assert json.loads(cursor_path.read_text(encoding="utf-8"))["line"] == 2
    assert failed_path.stat().st_mtime_ns == f_mtime_before
    assert delivered_path.stat().st_mtime_ns == d_mtime_before

    # Corrupt router.db is quarantined and publishes corrupt_state_quarantined via real publish.py
    db_path.write_bytes(b"not a sqlite database")
    alerts_seen: list[dict] = []

    def _real_alert(r: Path, alert: dict) -> None:
        alerts_seen.append(alert)
        bus_router._default_publish_alert(r, alert)

    res3 = bus_router.route_pending(
        root, cfg, dry_run=False, now_epoch=1_766_900_020.0,
        publish_alert=_real_alert,
    )
    assert res3 == []
    quarantined = list((root / "state" / "router").glob("router.db.corrupt-*"))
    assert len(quarantined) == 1
    assert len(alerts_seen) == 1
    assert alerts_seen[0]["refs"]["status"] == "corrupt_state_quarantined"

    # webhook_health reads active failure directly from router.db even if failed.json is stale
    store = router_store.RouterStore(root / "state" / "router")
    store.save_state(
        cursor={"file": "2026-12-28.jsonl", "line": 2},
        delivered={"keys": {}, "recent_wakes": {}},
        failed={
            "entries": {
                "gb-fail::Grok Bot": {
                    "event_key": "gb-fail",
                    "seat": "Grok Bot",
                    "attempts": 2,
                    "max_attempts": 4,
                    "status": "retrying",
                    "alert_status": "suppressed",
                    "last_error": "HTTP 502",
                    "updated_at": datetime.now(tz=timezone.utc).isoformat(timespec="seconds"),
                }
            },
            "alerted": [],
            "evicted": 0,
        },
        write_snapshots=False,
    )
    failed_path.write_text('{"entries": {}, "alerted": [], "evicted": 0}', encoding="utf-8")
    wh_rep = webhook_health.check_health(
        failed_path=failed_path,
        config_path=None,
        do_probe=False,
    )
    assert not wh_rep["ok"]
    assert len(wh_rep["webhook_failures"]) == 1
    assert wh_rep["webhook_failures"][0]["seat"] == "Grok Bot"


def test_detached_cli_exports_job_unit_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = _make_bus_root(tmp_path)
    monkeypatch.setenv("INVOCATION_ID", "fake-inv-1")
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/systemd-run" if name == "systemd-run" else None)

    captured: dict = {}

    def _fake_run(cmd, **kw):
        captured["cmd"] = cmd
        return mock.Mock(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    meta = bus_router._launch_detached_cli(
        root,
        "ev-1::Antigravity",
        ["/usr/bin/true"],
        None,
        None,
        60,
        {"AGENT_BUS_ROOT": str(root)},
        {"detach": True, "detach_mode": "auto"},
    )
    job_doc = json.loads(Path(meta["job_path"]).read_text(encoding="utf-8"))
    assert job_doc["extra_env"]["AGENT_BUS_JOB_UNIT"] == meta["systemd_unit"]


# ---------------------------------------------------------------------------
# Round 2 regression tests (Opus Round 1 critique findings)
# ---------------------------------------------------------------------------

def test_triage_renew_lease_same_owner_and_rejects_other_owner(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    root = _make_bus_root(tmp_path)
    monkeypatch.setenv("AGENT_BUS_ROOT", str(root))

    assert pcc_bug_bridge.main([
        "report", "--actor", "antigravity", "--severity", "low", "--component", "cli",
        "--title", "Renew lease test bug", "--description", "Testing same-owner lease renewal",
    ]) == 0
    bug_id = json.loads(capsys.readouterr().out)["bug_id"]

    assert pcc_bug_bridge.main([
        "triage", bug_id, "--status", "in_progress", "--actor", "antigravity",
        "--lease-owner", "owner-a", "--lease-ttl", "60",
    ]) == 0
    capsys.readouterr()
    first_exp = json.loads((root / "state" / "pcc_bugs.json").read_text())["bugs"][bug_id]["lease_expires_at"]

    # Same owner can renew without --force
    assert pcc_bug_bridge.main([
        "triage", bug_id, "--status", "in_progress", "--actor", "antigravity",
        "--lease-owner", "owner-a", "--lease-ttl", "1800", "--renew-lease",
    ]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["publish_status"] == "published"
    new_exp = json.loads((root / "state" / "pcc_bugs.json").read_text())["bugs"][bug_id]["lease_expires_at"]
    assert new_exp > first_exp

    # Different owner trying --renew-lease while lease active -> exit 2
    assert pcc_bug_bridge.main([
        "triage", bug_id, "--status", "in_progress", "--actor", "claude-code",
        "--lease-owner", "owner-b", "--lease-ttl", "1800", "--renew-lease",
    ]) == 2
    capsys.readouterr()


def test_router_store_operational_error_does_not_quarantine_db(tmp_path: Path) -> None:
    import router_store  # noqa: E402

    root = _make_bus_root(tmp_path)
    state_dir = root / "state" / "router"
    store = router_store.RouterStore(state_dir)
    store.save_state(
        cursor={"file": "2026-12-28.jsonl", "line": 3},
        delivered={"keys": {"k1::Antigravity": "2026-12-28T00:00:00+00:00"}, "recent_wakes": {}},
        failed={
            "entries": {
                "k2::Antigravity": {
                    "event_key": "k2",
                    "seat": "Antigravity",
                    "status": "retrying",
                    "attempts": 1,
                    "max_attempts": 4,
                    "updated_at": "2026-12-28T00:00:00+00:00",
                }
            },
            "alerted": [],
            "evicted": 0,
        },
    )

    with mock.patch.object(router_store, "_read_state_tx", side_effect=sqlite3.OperationalError("database is locked")):
        with pytest.raises(sqlite3.OperationalError):
            store.load_state(dry_run=False, now_ts=1_766_900_000.0)

    assert store.db_path.is_file()
    assert list(state_dir.glob("router.db.corrupt-*")) == []
    _, _, failed, q = store.load_state(dry_run=True)
    assert q is None
    assert "k2::Antigravity" in failed["entries"]


def test_router_store_rollback_rollforward_reconciles_ahead_cursor(tmp_path: Path) -> None:
    import router_store  # noqa: E402

    root = _make_bus_root(tmp_path)
    state_dir = root / "state" / "router"
    store = router_store.RouterStore(state_dir)
    store.save_state(
        cursor={"file": "2026-12-28.jsonl", "line": 1},
        delivered={"keys": {"e1::Antigravity": "2026-12-28T00:00:00+00:00"}, "recent_wakes": {}},
        failed={"entries": {}, "alerted": [], "evicted": 0},
    )

    # Simulate rollback to main advancing JSON snapshots past router.db
    for i in range(1, 4):
        _write_event(root, "2026-12-28", {
            "topic": "work.owed",
            "actor": "admin",
            "idempotency_key": f"e{i}",
            "refs": {"work_id": f"w-{i}", "owner": "Antigravity"},
        })
    (state_dir / "cursor.json").write_text(json.dumps({"file": "2026-12-28.jsonl", "line": 3}), encoding="utf-8")
    (state_dir / "delivered.json").write_text(json.dumps({
        "keys": {
            "e1::Antigravity": "2026-12-28T00:00:00+00:00",
            "e2::Antigravity": "2026-12-28T00:01:00+00:00",
            "e3::Antigravity": "2026-12-28T00:02:00+00:00",
        },
        "recent_wakes": {},
    }), encoding="utf-8")

    cfg = {
        "max_hops": 3,
        "rate_window_seconds": 300,
        "max_wakes_per_window": 3,
        "seats": {"Antigravity": {"adapters": ["cli_oneshot"], "command": ["true"], "timeout": 30}},
        "topic_routes": {},
    }
    calls: list = []
    res = bus_router.route_pending(
        root, cfg, dry_run=False, now_epoch=1_766_900_050.0,
        run_cmd=lambda *a: (calls.append(a) or (0, "ok")),
    )
    assert res == []
    assert calls == []
    cur, deliv, _, _ = store.load_state(dry_run=True)
    assert cur["line"] == 3
    assert "e3::Antigravity" in deliv["keys"]


def test_router_store_quarantine_recovers_all_snapshots_and_syncs_files(tmp_path: Path) -> None:
    import router_store  # noqa: E402

    root = _make_bus_root(tmp_path)
    state_dir = root / "state" / "router"
    store = router_store.RouterStore(state_dir)
    store.save_state(
        cursor={"file": "2026-12-28.jsonl", "line": 7},
        delivered={"keys": {"d1::Antigravity": "2026-12-28T00:00:00+00:00"}, "recent_wakes": {}},
        failed={
            "entries": {
                "f1::Antigravity": {
                    "event_key": "f1",
                    "seat": "Antigravity",
                    "status": "retrying",
                    "attempts": 1,
                    "max_attempts": 4,
                    "updated_at": "2026-12-28T00:00:00+00:00",
                }
            },
            "alerted": ["a1"],
            "evicted": 2,
        },
    )
    store.db_path.write_bytes(b"corrupt garbage bytes")
    cur, deliv, failed, q = store.load_state(dry_run=False, now_ts=1_766_900_100.0)
    assert q is not None and q.name.startswith("router.db.corrupt-")
    assert cur == {"file": "2026-12-28.jsonl", "line": 7}
    assert "d1::Antigravity" in deliv["keys"]
    assert "f1::Antigravity" in failed["entries"]
    assert failed["alerted"] == ["a1"]
    assert failed["evicted"] == 2
    assert json.loads((state_dir / "failed.json").read_text())["entries"].keys() == failed["entries"].keys()


def test_router_store_dry_run_clean_wal_creates_no_sidecars(tmp_path: Path) -> None:
    import router_store  # noqa: E402

    root = _make_bus_root(tmp_path)
    state_dir = root / "state" / "router"
    store = router_store.RouterStore(state_dir)
    store.save_state(
        cursor={"file": "2026-12-28.jsonl", "line": 1},
        delivered={"keys": {}, "recent_wakes": {}},
        failed={"entries": {}, "alerted": [], "evicted": 0},
    )
    # Remove any leftover -wal/-shm after clean close
    for suffix in ("-wal", "-shm"):
        p = Path(f"{store.db_path}{suffix}")
        if p.exists():
            p.unlink()

    store.load_state(dry_run=True)
    assert not Path(f"{store.db_path}-wal").exists()
    assert not Path(f"{store.db_path}-shm").exists()


def test_publish_event_normalizes_refs_like_cli(tmp_path: Path) -> None:
    root = _make_bus_root(tmp_path)
    res = publish.publish_event(
        topic="pcc.bug_reported",
        actor="pcc-bug-bridge",
        key="norm-1",
        refs={
            "bug_id": "pcc-norm-1",
            "severity": "low",
            "component": "cli",
            "title": "Ref norm parity",
            "status": "new",
            "source": "internal_agent",
            "occurrences": "3",
            "hop": "2",
            "github_issue": None,
        },
        root=root,
        skip_hooks=True,
    )
    ev_refs = res["event"]["refs"]
    assert ev_refs["occurrences"] == 3
    assert ev_refs["hop"] == 2
    assert "github_issue" not in ev_refs


def test_router_store_corrupt_legacy_failed_json_migrates_cleanly(tmp_path: Path) -> None:
    import router_store  # noqa: E402

    root = _make_bus_root(tmp_path)
    state_dir = root / "state" / "router"
    state_dir.mkdir(parents=True)
    (state_dir / "cursor.json").write_text(json.dumps({"file": "2026-12-28.jsonl", "line": 4}), encoding="utf-8")
    (state_dir / "delivered.json").write_text(json.dumps({"keys": {"x::Antigravity": "t"}, "recent_wakes": {}}), encoding="utf-8")
    (state_dir / "failed.json").write_text("{broken json", encoding="utf-8")

    store = router_store.RouterStore(state_dir)
    cur, deliv, failed, q = store.load_state(dry_run=False, now_ts=1_766_900_200.0)
    assert q is not None and q.name.startswith("failed.json.corrupt-")
    assert cur == {"file": "2026-12-28.jsonl", "line": 4}
    assert "x::Antigravity" in deliv["keys"]
    assert failed == {"entries": {}, "alerted": [], "evicted": 0}
    assert store.db_path.is_file()


# ---------------------------------------------------------------------------
# Round 3 regression tests (Opus Round 2 critique findings)
# ---------------------------------------------------------------------------

def test_triage_renew_lease_default_owner_stable_across_pids(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    root = _make_bus_root(tmp_path)
    monkeypatch.setenv("AGENT_BUS_ROOT", str(root))
    monkeypatch.delenv("AGENT_BUS_JOB_UNIT", raising=False)

    assert pcc_bug_bridge.main([
        "report", "--actor", "antigravity", "--severity", "low", "--component", "cli",
        "--title", "Stable owner renew test", "--description", "Renewing without --lease-owner across PIDs",
    ]) == 0
    bug_id = json.loads(capsys.readouterr().out)["bug_id"]

    with mock.patch.object(os, "getpid", return_value=11111):
        assert pcc_bug_bridge.main([
            "triage", bug_id, "--status", "in_progress", "--actor", "antigravity", "--lease-ttl", "60",
        ]) == 0
        capsys.readouterr()

    with mock.patch.object(os, "getpid", return_value=22222):
        assert pcc_bug_bridge.main([
            "triage", bug_id, "--status", "in_progress", "--actor", "antigravity",
            "--lease-ttl", "1800", "--renew-lease",
        ]) == 0
        out = json.loads(capsys.readouterr().out)
        assert out["publish_status"] == "published"

    with mock.patch.object(os, "getpid", return_value=33333):
        assert pcc_bug_bridge.main([
            "triage", bug_id, "--status", "in_progress", "--actor", "claude-code",
            "--lease-ttl", "1800", "--renew-lease",
        ]) == 2
        err = capsys.readouterr().err
        assert "owner mismatch" in err


def test_router_store_rollforward_merges_failed_entries(tmp_path: Path) -> None:
    import router_store  # noqa: E402

    root = _make_bus_root(tmp_path)
    state_dir = root / "state" / "router"
    store = router_store.RouterStore(state_dir)
    store.save_state(
        cursor={"file": "2026-12-28.jsonl", "line": 1},
        delivered={"keys": {}, "recent_wakes": {}},
        failed={"entries": {}, "alerted": [], "evicted": 0},
    )

    (state_dir / "cursor.json").write_text(json.dumps({"file": "2026-12-28.jsonl", "line": 5}), encoding="utf-8")
    (state_dir / "failed.json").write_text(json.dumps({
        "entries": {
            "rollback-fail::Claude Code": {
                "event_key": "rollback-fail",
                "seat": "Claude Code",
                "status": "retrying",
                "attempts": 1,
                "max_attempts": 4,
                "updated_at": "2026-12-28T00:05:00+00:00",
            }
        },
        "alerted": ["alert-rb-1"],
        "evicted": 0,
    }), encoding="utf-8")

    cur, _, failed, q = store.load_state(dry_run=False, now_ts=1_766_900_300.0)
    assert q is None
    assert cur["line"] == 5
    assert "rollback-fail::Claude Code" in failed["entries"]
    assert "alert-rb-1" in failed["alerted"]
