import json
import os
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "bin"))
import asks_autoclose as ac  # noqa: E402
import publish  # noqa: E402

REFS = {
    "quote": "go ahead with reddit",
    "where": "herdr w1/p3",
    "ts_said": "2027-01-01T06:56:28-08:00",
    "scope": "Reddit hold lifted for NIL #528 launch drafts",
    "owner": "North Idaho Labs",
}


@pytest.fixture
def root(tmp_path):
    (tmp_path / "catalog").mkdir()
    (tmp_path / "events").mkdir()
    (tmp_path / "state").mkdir()
    shutil.copy2(REPO / "catalog/topics.json", tmp_path / "catalog/topics.json")
    shutil.copy2(REPO / "catalog/routing.json", tmp_path / "catalog/routing.json")
    return tmp_path


def cli(root, actor, refs):
    args = [sys.executable, str(REPO / "bin/publish.py"), "--topic", "jim.answer",
            "--actor", actor, "--key", "jim-answer-test"]
    for k, v in refs.items():
        args += ["--ref", f"{k}={v}"]
    return subprocess.run(args, capture_output=True, text=True, timeout=30,
                          env=dict(os.environ, AGENT_BUS_ROOT=str(root), AGENT_BUS_SKIP_HOOKS="1"))


def events(root):
    return [json.loads(l) for p in sorted((root / "events").glob("*.jsonl"))
            for l in p.read_text().splitlines() if l.strip()]


def test_catalog():
    cat = json.loads((REPO / "catalog/topics.json").read_text())
    t = cat["topics"]["jim.answer"]
    assert not t.get("dormant")
    assert cat["version"] >= 9
    assert t["required_refs"] == ["quote", "where", "ts_said", "scope", "owner"]
    for name in ("Grok Bot", "Admin", "Antigravity", "Claude Code", "Grok CLI"):
        assert name in t["publishers"]
    for name in ("Writing Critic", "Outcome Critic", "Grok Bot", "North Idaho Labs"):
        assert name in t["subscribers"]
    assert "only within its scope" in t["rule"]
    assert "/workspace/jim-asks/queue.jsonl" in t["queue_sync"]


@pytest.mark.parametrize("actor,canonical", [
    ("Larry", "Grok Bot"), ("antigravity", "Antigravity"),
    ("claude-code", "Claude Code"), ("grok-cli", "Grok CLI"), ("Admin", "Admin"),
])
def test_publishers_and_idempotency(root, actor, canonical):
    first = cli(root, actor, REFS)
    assert first.returncode == 0, first.stderr
    assert cli(root, actor, REFS).returncode == 0
    recorded = events(root)
    assert len(recorded) == 1
    assert recorded[0]["actor"] == canonical
    assert recorded[0]["refs"] == REFS


@pytest.mark.parametrize("field", list(REFS))
@pytest.mark.parametrize("mode", ["missing", "empty"])
def test_required_refs(root, field, mode):
    refs = dict(REFS)
    if mode == "missing":
        refs.pop(field)
    else:
        refs[field] = " "
    result = cli(root, "antigravity", refs)
    assert result.returncode == 2
    assert field in result.stderr
    assert events(root) == []


@pytest.mark.parametrize("quote", ["true", "false", "123"])
def test_quote_preserved_verbatim(root, quote):
    result = cli(root, "Larry", dict(REFS, quote=quote))
    assert result.returncode == 0, result.stderr
    assert events(root)[0]["refs"]["quote"] == quote


def test_unauthorized_publisher_and_bad_timestamp(root):
    with pytest.raises(publish.PublishError):
        publish.publish_event(topic="jim.answer", actor="Writing Critic", key="bad-actor",
                              refs=REFS, root=root, skip_hooks=True)
    for bad in ("yesterday", "2027-01-01T06:56:28"):
        with pytest.raises(publish.PublishError):
            publish.publish_event(topic="jim.answer", actor="Larry", key="bad-time",
                                  refs=dict(REFS, ts_said=bad), root=root, skip_hooks=True)
    assert events(root) == []


def answer(**extra):
    return {"topic": "jim.answer", "ts": REFS["ts_said"], "idempotency_key": "answer-1",
            "actor": "Antigravity",
            "refs": dict(REFS, repo="cessnajim/northidaholabs", pr=528, **extra)}


def test_autoclose_by_id_and_scope_only():
    rows = [
        {"id": "a1", "status": "open", "question": "Different wording"},
        {"id": "a2", "status": "open", "scope": "  reddit hold lifted for NIL #528 launch drafts "},
        {"id": "a3", "status": "waiting", "meta": {"scope": REFS["scope"]}},
        {"id": "a4", "status": "open", "ask": REFS["scope"]},
        {"id": "a5", "status": "open", "question": "Approve the final Reddit text for northidaholabs PR #528?"},
        {"id": "a6", "status": "answered", "scope": REFS["scope"], "answer": "earlier"},
        {"id": "a7", "status": "open", "scope": "Final Reddit post", "question": REFS["scope"]},
    ]
    plans = ac.plan(rows, [answer(ask_id="a1")])
    assert [p["id"] for p in plans] == ["a1", "a2", "a3", "a4"]
    closed = ac.closing_row(plans[0], datetime.now().astimezone())
    assert closed["status"] == "answered"
    assert closed["answer"] == REFS["quote"]
    assert ac.plan(rows + [closed], [answer(ask_id="a1")]) == plans[1:]


def test_incomplete_legacy_or_unauthorized_answer_does_not_close():
    row = {"id": "a1", "status": "open", "scope": REFS["scope"]}
    legacy = {"topic": "jim.answer", "actor": "Grok Bot",
              "refs": {"ask_id": "a1", "owner": "Admin", "answer": "yes", "merged": True}}
    bad = answer()
    bad["actor"] = "Writing Critic"
    blank = answer()
    blank["refs"]["quote"] = ""
    assert ac.plan([row], [legacy, bad, blank]) == []


def test_latest_decision_wins():
    row = {"id": "a1", "status": "open", "scope": REFS["scope"]}
    later = answer()
    later["idempotency_key"] = "answer-2"
    later["refs"]["quote"] = "hold reddit again"
    later["refs"]["ts_said"] = "2027-01-01T07:10:00-08:00"
    assert ac.plan([row], [answer(), later])[0]["answer"] == "hold reddit again"
