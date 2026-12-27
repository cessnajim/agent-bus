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

    # Internal agent report scrubs home paths, tokens, and emails.
    rep = _run_bridge(
        root,
        "report",
        "--actor",
        "antigravity",
        "--title",
        "Crash on /home/jim/site.laz with nilc_secret123",
        "--description",
        "Failed when calling pcc_extract_native as jim@example.com",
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
    assert "/home/jim" not in saved_text
    assert "nilc_secret123" not in saved_text
    assert "jim@example.com" not in saved_text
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
