"""Tests for pcc.bug_reported catalog topic, state ledger, and pcc_bug_bridge.py."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
BIN = REPO / "bin"
if str(BIN) not in sys.path:
    sys.path.insert(0, str(BIN))

import catalog_check  # noqa: E402
import pcc_bug_bridge as bridge  # noqa: E402


def _make_bus_sandbox(tmp_path: Path) -> Path:
    root = tmp_path / "bus"
    (root / "bin").mkdir(parents=True)
    (root / "catalog").mkdir(parents=True)
    (root / "events").mkdir(parents=True)
    (root / "state").mkdir(parents=True)
    for name in ("publish.py", "chase.py", "buscov.py", "pcc_bug_bridge.py"):
        shutil.copy2(REPO / "bin" / name, root / "bin" / name)
    shutil.copy2(REPO / "catalog" / "topics.json", root / "catalog" / "topics.json")
    return root


def _run_bridge(root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ, AGENT_BUS_ROOT=str(root))
    return subprocess.run(
        [sys.executable, str(root / "bin" / "pcc_bug_bridge.py"), *args],
        capture_output=True,
        text=True,
        env=env,
        check=True,
    )


class _DictObjectReader:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self.objects = objects

    def get_bytes(self, key: str) -> bytes | None:
        return self.objects.get(key)


def test_catalog_check_passes_with_pcc_bug_topic() -> None:
    catalog = json.loads((REPO / "catalog" / "topics.json").read_text())
    assert catalog_check.findings(catalog) == []
    topic = catalog["topics"]["pcc.bug_reported"]
    assert topic["state_file"] == "pcc_bugs"
    assert topic["must_act"] == []
    assert "pcc-bug-bridge" in catalog["coverage"]["system_actors"]


def test_report_triage_and_list_update_state_ledger(tmp_path: Path) -> None:
    root = _make_bus_sandbox(tmp_path)

    # Internal agent report scrubs full paths, filenames, tokens, bare 64-hex tokens, and emails.
    ctrl_tok = "0123456789abcdef" * 4
    rep = _run_bridge(
        root,
        "report",
        "--actor",
        "antigravity",
        "--title",
        "Crash on /home/jim/ClientX/secret.laz with nilc_secret123",
        "--description",
        f"Also saw D:\\Jobs\\Acme\\scan.laz, /mnt/data/run.tzf, bare site.laz, ctrl {ctrl_tok} as jim@example.com",
        "--component",
        "native_extract",
        "--severity",
        "high",
        "--repro",
        "Run pcc mcp",
    )
    out = json.loads(rep.stdout)
    bug_id = out["bug_id"]
    assert out["publish_status"] == "published"
    saved = json.loads((root / "state" / "pcc_bugs" / "reports" / f"{bug_id}.json").read_text())
    saved_text = json.dumps(saved)
    for leaked in (
        "/home/jim",
        "ClientX",
        "secret.laz",
        "D:\\Jobs",
        "Acme",
        "scan.laz",
        "/mnt/data",
        "run.tzf",
        "site.laz",
        "nilc_secret123",
        ctrl_tok,
        "jim@example.com",
    ):
        assert leaked not in saved_text, f"leaked {leaked!r}"
    assert saved["redaction"]["paths_redacted"] is True
    assert saved["redaction"]["secrets_redacted"] is True
    assert saved["redaction"]["raw_cloud_included"] is False

    state = json.loads((root / "state" / "pcc_bugs.json").read_text())
    assert state["total_count"] == 1
    assert state["open_count"] == 1
    assert state["by_severity"] == {"high": 1}
    assert state["by_component"] == {"native_extract": 1}

    # Triage -> triaged keeps open_count == 1
    _run_bridge(root, "triage", bug_id, "--status", "triaged", "--work-id", "fix-empty-tile")
    state2 = json.loads((root / "state" / "pcc_bugs.json").read_text())
    assert state2["open_count"] == 1
    assert state2["bugs"][bug_id]["status"] == "triaged"
    assert state2["bugs"][bug_id]["work_id"] == "fix-empty-tile"

    # Triage -> fixed closes it and drops open_count to 0
    _run_bridge(
        root,
        "triage",
        bug_id,
        "--status",
        "fixed",
        "--pr",
        "https://github.com/northidaholabs/pointcloudcraft/pull/99",
    )
    state3 = json.loads((root / "state" / "pcc_bugs.json").read_text())
    assert state3["total_count"] == 1
    assert state3["open_count"] == 0
    assert state3["by_severity"] == {}
    assert state3["bugs"][bug_id]["pr"].endswith("/pull/99")

    # list --status open is empty; list --status all returns the fixed bug
    open_list = json.loads(_run_bridge(root, "list", "--status", "open", "--json").stdout)
    assert open_list["bugs"] == []
    all_list = json.loads(_run_bridge(root, "list", "--status", "all", "--json").stdout)
    assert len(all_list["bugs"]) == 1
    assert all_list["bugs"][0]["bug_id"] == bug_id


def test_sync_from_corridor_lambda_store_wire_contract(tmp_path: Path) -> None:
    """Self-contained wire-boundary contract test for bugs/pcc/index.json -> bridge sync."""
    bug_id = "pcc-20261227-deadbeef"
    s3_key = f"bugs/pcc/2026-12-27/{bug_id}.json"
    report_doc = {
        "schema_version": "pcc.bug_report.v1",
        "bug_id": bug_id,
        "fingerprint": "0123456789abcdef",
        "created_at": "2026-12-27T18:40:00Z",
        "source": "external_mcp",
        "reporter_agent": "cursor",
        "product": "pointcloudcraft",
        "app_version": "0.6.0",
        "severity": "blocker",
        "component": "mcp",
        "title": "pcc_live_screenshot hangs on Wayland",
        "description": "Calling pcc_live_screenshot timed out after 30 seconds on Wayland.",
        "repro_steps": ["Launch pcc-ui on Wayland", "Call pcc_live_screenshot"],
        "command_or_tool": "pcc_live_screenshot",
        "error_message": "screenshot timed out",
        "environment": {"os": "linux", "arch": "x86_64"},
        "cloud_metadata": None,
        "receipt_sha256": None,
        "contact": None,
        "redaction": {"paths_redacted": True, "secrets_redacted": True, "raw_cloud_included": False},
        "s3_key": s3_key,
    }
    index_doc = {
        "version": 1,
        "updated_at": "2026-12-27T18:40:00Z",
        "bugs": [
            {
                "bug_id": bug_id,
                "fingerprint": "0123456789abcdef",
                "status": "new",
                "severity": "blocker",
                "component": "mcp",
                "title": "pcc_live_screenshot hangs on Wayland",
                "source": "external_mcp",
                "reporter_agent": "cursor",
                "app_version": "0.6.0",
                "occurrences": 1,
                "first_seen_at": "2026-12-27T18:40:00Z",
                "last_seen_at": "2026-12-27T18:40:00Z",
                "s3_key": s3_key,
                "report_keys": [s3_key],
            }
        ],
    }
    objects = {
        "bugs/pcc/index.json": json.dumps(index_doc).encode("utf-8"),
        s3_key: json.dumps(report_doc).encode("utf-8"),
    }

    root = _make_bus_sandbox(tmp_path)
    reader = _DictObjectReader(objects)

    # Dry run writes nothing.
    dry = bridge.sync_from_reader(reader, root, go=False)
    assert dry["dry_run"] is True
    assert len(dry["published"]) == 1
    assert dry["published"][0]["status"] == "dry_run"
    assert not (root / "state" / "pcc_bugs.json").exists()

    # Live sync archives report and publishes once.
    live1 = bridge.sync_from_reader(reader, root, go=True)
    assert live1["published"][0]["status"] == "published"
    assert (root / "state" / "pcc_bugs" / "reports" / f"{bug_id}.json").is_file()
    state = json.loads((root / "state" / "pcc_bugs.json").read_text())
    assert state["bugs"][bug_id]["occurrences"] == 1
    assert state["bugs"][bug_id]["severity"] == "blocker"

    # Re-sync with no new occurrences skips.
    live_noop = bridge.sync_from_reader(reader, root, go=True)
    assert live_noop["published"] == []
    assert live_noop["skipped"] == 1

    # Second identical report bumps occurrences -> bridge publishes update.
    index_doc["bugs"][0]["occurrences"] = 2
    index_doc["bugs"][0]["last_seen_at"] = "2026-12-27T18:45:00Z"
    objects["bugs/pcc/index.json"] = json.dumps(index_doc).encode("utf-8")
    live2 = bridge.sync_from_reader(reader, root, go=True)
    assert len(live2["published"]) == 1
    assert live2["published"][0]["occurrences"] == 2
    state2 = json.loads((root / "state" / "pcc_bugs.json").read_text())
    assert state2["bugs"][bug_id]["occurrences"] == 2
    assert state2["open_count"] == 1


def test_sync_occurrence_bump_preserves_triage_status(tmp_path: Path) -> None:
    """Recurrence sync must never overwrite wontfix/fixed status or lowered severity."""
    bug_id = "pcc-20261227-11223344"
    s3_key = f"bugs/pcc/2026-12-27/{bug_id}.json"
    index_doc = {
        "version": 1,
        "updated_at": "2026-12-27T18:40:00Z",
        "bugs": [
            {
                "bug_id": bug_id,
                "fingerprint": "abcdef0123456789",
                "status": "new",
                "severity": "high",
                "component": "cli",
                "title": "Minor formatting glitch on CLI help",
                "source": "external_cli",
                "reporter_agent": "claude-code",
                "app_version": "0.6.0",
                "occurrences": 1,
                "s3_key": s3_key,
                "report_keys": [s3_key],
            }
        ],
    }
    objects = {
        "bugs/pcc/index.json": json.dumps(index_doc).encode("utf-8"),
        s3_key: json.dumps({"bug_id": bug_id, "description": "Minor formatting glitch"}).encode("utf-8"),
    }
    root = _make_bus_sandbox(tmp_path)
    reader = _DictObjectReader(objects)

    bridge.sync_from_reader(reader, root, go=True)
    _run_bridge(root, "triage", bug_id, "--status", "wontfix", "--severity", "low")

    # Server index still says status=new / severity=high when occurrence bumps to 2.
    index_doc["bugs"][0]["occurrences"] = 2
    objects["bugs/pcc/index.json"] = json.dumps(index_doc).encode("utf-8")
    bridge.sync_from_reader(reader, root, go=True)

    state = json.loads((root / "state" / "pcc_bugs.json").read_text())
    row = state["bugs"][bug_id]
    assert row["occurrences"] == 2
    assert row["status"] == "wontfix"
    assert row["severity"] == "low"
    assert state["open_count"] == 0

    # Defense in depth: even a direct occ-N event carrying status=new/severity=high preserves triage.
    bridge._publish_event(
        root,
        actor="pcc-bug-bridge",
        key=f"pcc-bug-{bug_id}-occ-3",
        refs={
            "bug_id": bug_id,
            "severity": "high",
            "component": "cli",
            "title": "Minor formatting glitch on CLI help",
            "status": "new",
            "source": "external_cli",
            "occurrences": 3,
        },
        note="direct stale occ-3 event",
    )
    state_after = json.loads((root / "state" / "pcc_bugs.json").read_text())
    row_after = state_after["bugs"][bug_id]
    assert row_after["occurrences"] == 3
    assert row_after["status"] == "wontfix"
    assert row_after["severity"] == "low"
    assert state_after["open_count"] == 0


def test_bus_router_conditional_topic_routes_and_bug_prompt() -> None:
    import bus_router  # noqa: E402

    catalog = json.loads((REPO / "catalog" / "topics.json").read_text())
    config = {
        "topic_routes": {
            "alert.*": ["Grok Bot"],
            "pcc.bug_reported": {
                "targets": ["Antigravity"],
                "when_refs": {"status": "new"},
                "key_suffix": "-new",
            },
        },
        "seats": {
            "Grok Bot": {"adapter": "webhook"},
            "Antigravity": {"adapter": "cli_oneshot"},
        },
    }
    ev_new = {
        "topic": "pcc.bug_reported",
        "actor": "pcc-bug-bridge",
        "idempotency_key": "pcc-bug-20261227-abcd1234-new",
        "refs": {
            "bug_id": "pcc-20261227-abcd1234",
            "status": "new",
            "severity": "high",
            "component": "cli",
            "title": "Crash on empty scan",
            "report_path": "state/pcc_bugs/reports/pcc-20261227-abcd1234.json",
        },
    }
    assert bus_router.resolve_targets(ev_new, config, catalog=catalog) == ["Antigravity"]

    for status in ("in_progress", "fixed", "wontfix", "triaged"):
        ev_other = dict(ev_new, refs=dict(ev_new["refs"], status=status))
        assert bus_router.resolve_targets(ev_other, config, catalog=catalog) == []

    ev_occ = dict(ev_new, idempotency_key="pcc-bug-20261227-abcd1234-occ-2")
    assert bus_router.resolve_targets(ev_occ, config, catalog=catalog) == []

    # Legacy list route still works.
    ev_alert = {"topic": "alert.router_delivery_failed", "actor": "bus-router", "idempotency_key": "a1", "refs": {}}
    assert bus_router.resolve_targets(ev_alert, config, catalog=catalog) == ["Grok Bot"]

    prompt = bus_router.build_prompt(ev_new, "Antigravity")
    assert "in_progress" in prompt
    assert "wt new fix/" in prompt
    assert "regression test" in prompt
    assert "triage pcc-20261227-abcd1234" in prompt
