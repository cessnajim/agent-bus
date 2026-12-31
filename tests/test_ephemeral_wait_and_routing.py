#!/usr/bin/env python3
"""Acceptance and regression tests for ephemeral wait, waiter leases, Herdr pane affinity,
and self-describing routing directory (docs/ephemeral-wait-and-routing.md).
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "bin"))

import bus_router  # noqa: E402
import catalog_check  # noqa: E402
import publish  # noqa: E402
import router_store  # noqa: E402


def _make_bus_root(tmp_dir: Path) -> Path:
    root = tmp_dir / "bus"
    shutil.copytree(ROOT / "catalog", root / "catalog")
    (root / "events").mkdir(parents=True, exist_ok=True)
    (root / "state" / "router").mkdir(parents=True, exist_ok=True)
    return root


def _base_router_config() -> dict[str, Any]:
    return {
        "max_hops": 3,
        "rate_window_seconds": 300,
        "max_wakes_per_window": 10,
        "repo_roots": {
            "northidaholabs/pointcloudcraft": "/tmp/pcc",
            "cessnajim/agent-bus": "/tmp/agent-bus",
        },
        "topic_routes": {
            "agent.assist": [
                {
                    "targets": ["refs.requester"],
                    "when_refs": {"action": ["resolved", "blocked_on_jim"]},
                },
                {
                    "targets": ["refs.helper"],
                    "when_refs": {"action": "requested"},
                },
            ],
        },
        "seats": {
            "Grok Bot": {
                "adapter": "webhook",
                "agent_id": "bedb13fb-aecb-4e5a-840d-523a921d977a",
                "url": "http://127.0.0.1:9/hook",
                "timeout": 5,
            },
            "Antigravity": {
                "adapter": "cli_oneshot",
                "command": ["/bin/echo", "{prompt}"],
                "timeout": 10,
                "herdr_agents": ["agy"],
                "herdr_bin": "/usr/bin/false",
            },
            "Claude Code": {
                "adapter": "cli_oneshot",
                "command": ["/bin/echo", "{prompt}"],
                "timeout": 10,
                "herdr_agents": ["claude"],
                "herdr_bin": "/usr/bin/false",
            },
            "North Idaho Labs": {
                "adapter": "webhook",
                "agent_id": "cd904b26-f530-418d-bffc-39c46a0451e5",
                "relay_via": "Grok Bot",
                "topics": ["work.owed"],
            },
        },
        "retry": {"max_attempts": 4, "base_delay_seconds": 60, "max_delay_seconds": 3600, "max_entries": 200},
    }


def _env(root: Path, **extra: str) -> dict[str, str]:
    e = dict(os.environ)
    e["AGENT_BUS_ROOT"] = str(root)
    e["AGENT_BUS_SKIP_HOOKS"] = "1"
    e.pop("HERDR_SESSION", None)
    e.pop("HERDR_PANE_ID", None)
    e.update(extra)
    return e


def _run_busctl(root: Path, *args: str, timeout: float = 15, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(ROOT / "bin" / "busctl.py"), *args],
        capture_output=True,
        text=True,
        env=_env(root, **(extra_env or {})),
        cwd=str(root),
        timeout=timeout,
        check=False,
    )


def _run_publish(root: Path, *args: str, extra_env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(ROOT / "bin" / "publish.py"), *args],
        capture_output=True,
        text=True,
        env=_env(root, **(extra_env or {})),
        cwd=str(root),
        timeout=15,
        check=False,
    )


def _wait_rows(root: Path) -> list[dict[str, Any]]:
    db = root / "state" / "router" / "router.db"
    if not db.exists():
        return []
    conn = sqlite3.connect(str(db))
    conn.row_factory = sqlite3.Row
    try:
        return [dict(r) for r in conn.execute("SELECT * FROM waiters").fetchall()]
    finally:
        conn.close()


class TestEphemeralWait(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_bus_root(Path(self._tmp.name))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_inotify_wakeup_on_matching_event(self) -> None:
        proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin" / "busctl.py"),
                "wait",
                "--actor", "antigravity",
                "--topic", "agent.assist",
                "--ref", "request_id=req1",
                "--ref", "action=resolved,blocked_on_jim",
                "--timeout", "10",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
        )
        t0 = time.monotonic()

        def _pub_later() -> None:
            time.sleep(0.25)
            # Publish a non-matching event first to ensure wait filters properly.
            publish.publish_event(
                topic="agent.assist",
                actor="Grok Bot",
                key="agent-assist-other-resolved",
                refs={"request_id": "other", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                root=self.root,
                skip_hooks=True,
            )
            publish.publish_event(
                topic="agent.assist",
                actor="Grok Bot",
                key="agent-assist-req1-resolved",
                refs={"request_id": "req1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                note="done",
                root=self.root,
                skip_hooks=True,
            )

        t = threading.Thread(target=_pub_later, daemon=True)
        t.start()
        try:
            out, err = proc.communicate(timeout=5)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)
            t.join(timeout=2)
        elapsed = time.monotonic() - t0
        self.assertEqual(proc.returncode, 0, f"stderr={err!r}")
        ev = json.loads(out)
        self.assertEqual(ev["idempotency_key"], "agent-assist-req1-resolved")
        self.assertLess(elapsed, 2.0)

    def test_after_key_matches_preexisting_reply_immediately(self) -> None:
        publish.publish_event(
            topic="agent.assist",
            actor="Antigravity",
            key="k-req",
            refs={"request_id": "req2", "requester": "Antigravity", "helper": "Grok Bot", "action": "requested", "service": "gh"},
            root=self.root,
            skip_hooks=True,
        )
        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-reply",
            refs={"request_id": "req2", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
            root=self.root,
            skip_hooks=True,
        )
        res = _run_busctl(
            self.root,
            "wait",
            "--actor", "antigravity",
            "--topic", "agent.assist",
            "--ref", "request_id=req2",
            "--ref", "action=resolved",
            "--after-key", "k-req",
            "--timeout", "5",
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        ev = json.loads(res.stdout)
        self.assertEqual(ev["idempotency_key"], "k-reply")

    def test_after_key_in_newer_file_ignores_older_file_matches(self) -> None:
        yesterday = self.root / "events" / "2026-12-29.jsonl"
        today = self.root / "events" / "2026-12-30.jsonl"
        yesterday.write_text(
            json.dumps({
                "topic": "agent.assist",
                "ts": "2026-12-29T23:55:00-08:00",
                "idempotency_key": "k-stale-yesterday",
                "actor": "Grok Bot",
                "refs": {"request_id": "req-reuse", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                "state_delta": {},
            }) + "\n",
            encoding="utf-8",
        )
        today.write_text(
            json.dumps({
                "topic": "agent.assist",
                "ts": "2026-12-30T10:00:00-08:00",
                "idempotency_key": "k-req-today",
                "actor": "Antigravity",
                "refs": {"request_id": "req-reuse", "requester": "Antigravity", "helper": "Grok Bot", "action": "requested", "service": "gh"},
                "state_delta": {},
            }) + "\n"
            + json.dumps({
                "topic": "agent.assist",
                "ts": "2026-12-30T10:01:00-08:00",
                "idempotency_key": "k-reply-today",
                "actor": "Grok Bot",
                "refs": {"request_id": "req-reuse", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                "state_delta": {},
            }) + "\n",
            encoding="utf-8",
        )
        res = _run_busctl(
            self.root,
            "wait",
            "--actor", "antigravity",
            "--topic", "agent.assist",
            "--ref", "request_id=req-reuse",
            "--ref", "action=resolved",
            "--after-key", "k-req-today",
            "--timeout", "5",
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(json.loads(res.stdout)["idempotency_key"], "k-reply-today")

    def test_signal_during_claim_returns_none_and_unregisters(self) -> None:
        import bus_wait
        from unittest import mock

        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-claim-sig",
            refs={"request_id": "cs1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
            root=self.root,
            skip_hooks=True,
        )
        with mock.patch.object(
            router_store.RouterStore,
            "claim_waiter_match",
            side_effect=bus_wait._WaitInterrupted(15),
        ):
            ev = bus_wait.wait_for_event(
                self.root,
                seat="Antigravity",
                topic_pattern="agent.assist",
                match_refs={"request_id": ["cs1"], "action": ["resolved"]},
                after_key=None,
                since_dt=publish.chase.parse_ts("2026-01-01T00:00:00+00:00"),
                timeout_s=5.0,
                use_lease=True,
            )
        self.assertIsNone(ev)
        self.assertEqual(_wait_rows(self.root), [])

    def test_claim_operational_error_exits_2_cleanly_and_router_delivers(self) -> None:
        import bus_wait
        from contextlib import redirect_stderr
        import io
        from unittest import mock

        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-claim-err",
            refs={"request_id": "ce1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
            root=self.root,
            skip_hooks=True,
        )
        stderr_buf = io.StringIO()
        with (
            mock.patch.object(
                router_store.RouterStore,
                "claim_waiter_match",
                side_effect=sqlite3.OperationalError("database is locked"),
            ),
            redirect_stderr(stderr_buf),
        ):
            rc = bus_wait.wait_main(
                [
                    "--actor", "antigravity",
                    "--topic", "agent.assist",
                    "--ref", "request_id=ce1",
                    "--ref", "action=resolved",
                    "--since", "2026-01-01T00:00:00+00:00",
                    "--timeout", "5",
                ],
                root=self.root,
            )
        self.assertEqual(rc, 2)
        self.assertNotIn("Traceback", stderr_buf.getvalue())
        self.assertIn("claim_error", stderr_buf.getvalue())
        self.assertEqual(_wait_rows(self.root), [])

        calls: list[list[str]] = []
        res = bus_router.route_pending(
            self.root,
            _base_router_config(),
            dry_run=False,
            run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
        )
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.event_key, r.status) for r in res], [("k-claim-err", "delivered")])

    def test_unfiltered_wait_skips_lease_registration(self) -> None:
        proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin" / "busctl.py"),
                "wait",
                "--actor", "antigravity",
                "--timeout", "5",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
        )
        try:
            time.sleep(0.35)
            self.assertIsNone(proc.poll(), "unfiltered wait exited early")
            self.assertEqual(_wait_rows(self.root), [])
            proc.terminate()
            proc.communicate(timeout=3)
            self.assertEqual(proc.returncode, 124)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)

    def test_topic_only_wait_does_not_steal_routed_work(self) -> None:
        proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin" / "busctl.py"),
                "wait",
                "--actor", "claude-code",
                "--topic", "work.owed",
                "--timeout", "5",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
        )
        try:
            time.sleep(0.35)
            self.assertIsNone(proc.poll())
            self.assertEqual(_wait_rows(self.root), [])
            publish.publish_event(
                topic="work.owed",
                actor="Grok Bot",
                key="k-wo-steal",
                refs={"work_id": "wo-steal", "owner": "Claude Code", "repo": "cessnajim/agent-bus", "done": "pr_merged"},
                root=self.root,
                skip_hooks=True,
            )
            calls: list[list[str]] = []
            res = bus_router.route_pending(
                self.root,
                _base_router_config(),
                dry_run=False,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )
            self.assertEqual(len(calls), 1)
            self.assertEqual([(r.event_key, r.status) for r in res], [("k-wo-steal", "delivered")])
            proc.terminate()
            proc.communicate(timeout=3)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)

    def test_unseen_after_key_defers_lease_until_key_seen(self) -> None:
        proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin" / "busctl.py"),
                "wait",
                "--actor", "antigravity",
                "--topic", "agent.assist",
                "--ref", "request_id=ak1",
                "--ref", "action=resolved",
                "--after-key", "k-not-yet",
                "--timeout", "10",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
        )
        try:
            time.sleep(0.35)
            self.assertIsNone(proc.poll())
            self.assertEqual(_wait_rows(self.root), [])
            publish.publish_event(
                topic="agent.assist",
                actor="Grok Bot",
                key="k-before",
                refs={"request_id": "ak1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                root=self.root,
                skip_hooks=True,
            )
            calls: list[list[str]] = []
            res = bus_router.route_pending(
                self.root,
                _base_router_config(),
                dry_run=False,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )
            self.assertEqual(len(calls), 1)
            self.assertEqual([(r.event_key, r.status) for r in res], [("k-before", "delivered")])
            proc.terminate()
            proc.communicate(timeout=3)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)

    def test_orphaned_waiter_exits_and_router_delivers(self) -> None:
        # Spawn a short-lived parent that spawns busctl.py wait and immediately exits.
        parent_code = (
            "import subprocess, sys, time; "
            f"p = subprocess.Popen([{sys.executable!r}, {str(ROOT / 'bin' / 'busctl.py')!r}, "
            "'wait', '--actor', 'antigravity', '--topic', 'agent.assist', "
            "'--ref', 'request_id=orp1', '--ref', 'action=resolved', '--timeout', '30'], "
            "stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); "
            "print(p.pid, flush=True); "
            "time.sleep(0.35)"
        )
        parent = subprocess.run(
            [sys.executable, "-c", parent_code],
            capture_output=True,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
            timeout=10,
            check=True,
        )
        child_pid = int(parent.stdout.strip())
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        self.assertEqual(_wait_rows(self.root), [])
        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-orp1",
            refs={"request_id": "orp1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
            root=self.root,
            skip_hooks=True,
        )
        calls: list[list[str]] = []
        res = bus_router.route_pending(
            self.root,
            _base_router_config(),
            dry_run=False,
            run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
        )
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.event_key, r.status) for r in res], [("k-orp1", "delivered")])

    def test_broken_pipe_on_stdout_unclaims_and_router_delivers(self) -> None:
        import bus_wait
        from unittest import mock

        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-bpipe",
            refs={"request_id": "bp1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
            root=self.root,
            skip_hooks=True,
        )
        with mock.patch.object(sys.stdout, "write", side_effect=BrokenPipeError("broken pipe")):
            rc = bus_wait.wait_main(
                [
                    "--actor", "antigravity",
                    "--topic", "agent.assist",
                    "--ref", "request_id=bp1",
                    "--ref", "action=resolved",
                    "--since", "2026-01-01T00:00:00+00:00",
                    "--timeout", "5",
                ],
                root=self.root,
            )
        self.assertEqual(rc, 2)
        self.assertEqual(_wait_rows(self.root), [])
        calls: list[list[str]] = []
        res = bus_router.route_pending(
            self.root,
            _base_router_config(),
            dry_run=False,
            run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
        )
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.event_key, r.status) for r in res], [("k-bpipe", "delivered")])

    def test_partial_jsonl_line_waits_for_newline(self) -> None:
        ev_file = self.root / "events" / "2026-12-30.jsonl"
        full_ev = {
            "topic": "agent.assist",
            "ts": "2026-12-30T12:00:00-08:00",
            "idempotency_key": "k-partial",
            "actor": "Grok Bot",
            "refs": {"request_id": "rp", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
            "state_delta": {},
        }
        line = json.dumps(full_ev) + "\n"
        split_at = len(line) // 2
        ev_file.write_text(line[:split_at], encoding="utf-8")

        proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin" / "busctl.py"),
                "wait",
                "--actor", "antigravity",
                "--topic", "agent.assist",
                "--ref", "request_id=rp",
                "--since", "2026-12-30T00:00:00-08:00",
                "--timeout", "5",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
        )

        def _finish_line() -> None:
            time.sleep(0.25)
            with ev_file.open("a", encoding="utf-8") as fh:
                fh.write(line[split_at:])
                fh.flush()

        t = threading.Thread(target=_finish_line, daemon=True)
        t.start()
        try:
            out, err = proc.communicate(timeout=5)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)
            t.join(timeout=2)
        self.assertEqual(proc.returncode, 0, f"stderr={err!r}")
        self.assertEqual(json.loads(out)["idempotency_key"], "k-partial")

    def test_timeout_exits_124_and_unregisters_waiter(self) -> None:
        res = _run_busctl(
            self.root,
            "wait",
            "--actor", "antigravity",
            "--topic", "agent.assist",
            "--ref", "request_id=never",
            "--timeout", "0.3",
        )
        self.assertEqual(res.returncode, 124, res.stderr)
        self.assertEqual(_wait_rows(self.root), [])

    def test_sigterm_exits_promptly_and_unregisters_waiter(self) -> None:
        proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin" / "busctl.py"),
                "wait",
                "--actor", "antigravity",
                "--topic", "agent.assist",
                "--ref", "request_id=sigterm-test",
                "--timeout", "30",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
        )
        try:
            deadline = time.monotonic() + 3.0
            while not _wait_rows(self.root) and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertTrue(_wait_rows(self.root), "waiter lease did not register")
            t0 = time.monotonic()
            proc.terminate()
            _out, _err = proc.communicate(timeout=3)
            elapsed = time.monotonic() - t0
            self.assertLess(elapsed, 1.5)
            self.assertEqual(proc.returncode, 124)
            self.assertEqual(_wait_rows(self.root), [])
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)

    def test_timeout_final_scan_recovers_event_deferred_before_exit(self) -> None:
        import bus_wait
        from unittest import mock

        cfg = _base_router_config()
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            calls.append(cmd)
            return 0, "ok"

        def inject_then_expire(self_w: Any, timeout_s: float) -> None:
            publish.publish_event(
                topic="agent.assist",
                actor="Grok Bot",
                key="k-race-timeout",
                refs={"request_id": "race1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                root=self.root,
                skip_hooks=True,
            )
            res = bus_router.route_pending(self.root, cfg, dry_run=False, run_cmd=fake_run)
            self.assertEqual([(r.seat, r.adapter, r.status) for r in res], [("Antigravity", "waiter", "waiter_deferred")])
            self.assertEqual(calls, [])
            # Advance past deadline on next loop check so normal timeout path runs.
            clock["now"] += 10.0

        clock = {"now": 100.0}
        with (
            mock.patch.object(router_store, "_pid_alive", return_value=True),
            mock.patch.object(bus_wait._InotifyWatcher, "wait", inject_then_expire),
            mock.patch.object(bus_wait.time, "monotonic", side_effect=lambda: clock["now"]),
        ):
            ev = bus_wait.wait_for_event(
                self.root,
                seat="Antigravity",
                topic_pattern="agent.assist",
                match_refs={"request_id": ["race1"], "action": ["resolved"]},
                timeout_s=5.0,
                use_lease=True,
            )
        self.assertIsNotNone(ev)
        assert ev is not None
        self.assertEqual(ev["idempotency_key"], "k-race-timeout")

    def test_timeout_final_scan_claims_before_unregister_no_duplicate(self) -> None:
        import bus_wait
        from unittest import mock

        cfg = _base_router_config()
        calls: list[list[str]] = []
        orig_unregister = router_store.RouterStore.unregister_waiter

        def unregister_then_route(self_s: router_store.RouterStore, waiter_id: str) -> None:
            orig_unregister(self_s, waiter_id)
            bus_router.route_pending(
                self.root,
                cfg,
                dry_run=False,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )

        def publish_and_expire(self_w: Any, timeout_s: float) -> None:
            publish.publish_event(
                topic="agent.assist",
                actor="Grok Bot",
                key="k-final-no-dup",
                refs={"request_id": "fnd1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                root=self.root,
                skip_hooks=True,
            )
            clock["now"] += 10.0

        clock = {"now": 100.0}
        with (
            mock.patch.object(router_store, "_pid_alive", return_value=True),
            mock.patch.object(router_store.RouterStore, "unregister_waiter", unregister_then_route),
            mock.patch.object(bus_wait._InotifyWatcher, "wait", publish_and_expire),
            mock.patch.object(bus_wait.time, "monotonic", side_effect=lambda: clock["now"]),
        ):
            ev = bus_wait.wait_for_event(
                self.root,
                seat="Antigravity",
                topic_pattern="agent.assist",
                match_refs={"request_id": ["fnd1"], "action": ["resolved"]},
                timeout_s=5.0,
                use_lease=True,
            )
        self.assertIsNotNone(ev)
        self.assertEqual(calls, [])

    def test_eof_line_counts_bounded_to_recent_window(self) -> None:
        import bus_wait

        ev_dir = self.root / "events"
        for day in ("2026-12-26", "2026-12-27", "2026-12-28", "2026-12-29", "2026-12-30"):
            (ev_dir / f"{day}.jsonl").write_text('{"a":1}\n', encoding="utf-8")
        counts = bus_wait._eof_line_counts(ev_dir)
        self.assertEqual(counts["_sealed_before"], "2026-12-28.jsonl")
        self.assertEqual(
            sorted(k for k in counts if k != "_sealed_before"),
            ["2026-12-28.jsonl", "2026-12-29.jsonl", "2026-12-30.jsonl"],
        )

    def test_sigterm_does_not_claim_and_router_dispatches(self) -> None:
        import bus_wait
        from unittest import mock

        cfg = _base_router_config()
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            calls.append(cmd)
            return 0, "ok"

        def publish_then_sigterm(self_w: Any, timeout_s: float) -> None:
            publish.publish_event(
                topic="agent.assist",
                actor="Grok Bot",
                key="k-sigterm-handoff",
                refs={"request_id": "sig-handoff", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                root=self.root,
                skip_hooks=True,
            )
            raise bus_wait._WaitInterrupted(15)

        with (
            mock.patch.object(router_store, "_pid_alive", return_value=True),
            mock.patch.object(bus_wait._InotifyWatcher, "wait", publish_then_sigterm),
        ):
            ev = bus_wait.wait_for_event(
                self.root,
                seat="Antigravity",
                topic_pattern="agent.assist",
                match_refs={"request_id": ["sig-handoff"], "action": ["resolved"]},
                timeout_s=30.0,
                use_lease=True,
            )
        self.assertIsNone(ev)
        self.assertEqual(_wait_rows(self.root), [])
        res = bus_router.route_pending(self.root, cfg, dry_run=False, run_cmd=fake_run)
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.seat, r.status) for r in res], [("Antigravity", "delivered")])

    def test_eof_partial_line_matches_router_line_numbering(self) -> None:
        import bus_wait

        ev_file = self.root / "events" / "2026-12-30.jsonl"
        ev_doc = {
            "topic": "agent.assist",
            "ts": "2026-12-30T15:00:00-08:00",
            "idempotency_key": "k-eof-partial",
            "actor": "Grok Bot",
            "refs": {"request_id": "eof-p", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
            "state_delta": {},
        }
        full_line = json.dumps(ev_doc) + "\n"
        split = len(full_line) // 2
        ev_file.write_text(full_line[:split], encoding="utf-8")

        offsets, _seen = bus_wait._init_scan_state(self.root / "events", after_key=None, since_dt=None)
        min_file, min_line = bus_wait._eof_position(self.root / "events")
        self.assertEqual(offsets[ev_file], 0)
        self.assertEqual((min_file, min_line), ("2026-12-30.jsonl", 0))

        # Finish the trailing line and verify both waiter and router agree it is line 1 > min_line (0).
        with ev_file.open("a", encoding="utf-8") as fh:
            fh.write(full_line[split:])
        ev, _ = bus_wait._scan_for_match(
            self.root / "events",
            offsets,
            topic_pattern="agent.assist",
            match_refs={"request_id": ["eof-p"]},
            after_key=None,
            seen_after_key=True,
            since_dt=None,
        )
        self.assertIsNotNone(ev)
        assert ev is not None
        self.assertEqual(ev["idempotency_key"], "k-eof-partial")

        store = router_store.RouterStore(self.root / "state" / "router")
        now = time.time()
        store.register_waiter(
            waiter_id="w-eof-partial",
            seat="Antigravity",
            pid=os.getpid(),
            topic="agent.assist",
            match_refs={"request_id": ["eof-p"]},
            expires_at=now + 60,
            now_ts=now,
            min_event_ts=float(int(now)),
            min_file=min_file,
            min_line=min_line,
        )
        from unittest import mock
        cfg = _base_router_config()
        calls: list[list[str]] = []
        with mock.patch.object(router_store, "_pid_alive", return_value=True):
            res = bus_router.route_pending(
                self.root,
                cfg,
                dry_run=False,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )
        self.assertEqual(calls, [])
        self.assertEqual([(r.seat, r.adapter, r.status) for r in res], [("Antigravity", "waiter", "waiter_deferred")])


class TestWaiterLeaseAndRouterSuppression(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_bus_root(Path(self._tmp.name))
        self.state_dir = self.root / "state" / "router"
        self.store = router_store.RouterStore(self.state_dir)
        self.cfg = _base_router_config()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_live_unclaimed_waiter_defers_and_sigkill_delivers(self) -> None:
        proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin" / "busctl.py"),
                "wait",
                "--actor", "antigravity",
                "--topic", "agent.assist",
                "--ref", "request_id=r1",
                "--ref", "action=resolved",
                "--timeout", "30",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
        )
        try:
            deadline = time.monotonic() + 3.0
            while not _wait_rows(self.root) and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertTrue(_wait_rows(self.root), "waiter lease did not register")
            # Pause child with SIGSTOP so we test unclaimed deferral deterministically.
            import signal
            proc.send_signal(signal.SIGSTOP)
            publish.publish_event(
                topic="agent.assist",
                actor="Grok Bot",
                key="k-r1-res",
                refs={"request_id": "r1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
                root=self.root,
                skip_hooks=True,
            )
            calls: list[list[str]] = []

            def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
                calls.append(cmd)
                return 0, "ok"

            first = bus_router.route_pending(self.root, self.cfg, dry_run=False, run_cmd=fake_run)
            self.assertEqual(calls, [])
            self.assertEqual([(r.seat, r.adapter, r.status) for r in first], [("Antigravity", "waiter", "waiter_deferred")])

            # Now SIGKILL the waiter without claiming; next route_pending must deliver immediately.
            proc.kill()
            proc.wait(timeout=3)
            second = bus_router.route_pending(self.root, self.cfg, dry_run=False, run_cmd=fake_run)
            self.assertEqual(len(calls), 1)
            self.assertEqual([(r.seat, r.status) for r in second], [("Antigravity", "delivered")])
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)

    def test_waiter_deferred_fallback_failure_alerts_and_claim_resolves_early(self) -> None:
        now = time.time()
        # 1) Fallback failure after waiter disappears transitions alert_status out of waiter_deferred.
        ev_fail = {
            "topic": "agent.assist",
            "ts": "2026-12-30T15:00:00-08:00",
            "idempotency_key": "k-wdef-fail",
            "actor": "Grok Bot",
            "refs": {"request_id": "rf1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            "state_delta": {},
        }
        # 2) Claimed waiter resolves immediately even with future next_retry_at and exhausted wake budget.
        ev_claim = {
            "topic": "agent.assist",
            "ts": "2026-12-30T15:00:00-08:00",
            "idempotency_key": "k-wdef-claim",
            "actor": "Grok Bot",
            "refs": {"request_id": "rc1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            "state_delta": {},
        }
        self.store.save_state(
            cursor={"file": "2026-12-30.jsonl", "line": 2},
            delivered={"keys": {}, "recent_wakes": {"Antigravity": [now, now, now]}},
            failed={
                "entries": {
                    "k-wdef-fail::Antigravity": {
                        "event_key": "k-wdef-fail",
                        "seat": "Antigravity",
                        "attempts": 0,
                        "max_attempts": 4,
                        "next_retry_at": "2099-01-01T00:00:00+00:00",
                        "last_error": "deferred to live waiter w-gone pid=99999997",
                        "adapter_trace": [],
                        "event": {"topic": "agent.assist", "actor": "Grok Bot", "idempotency_key": "k-wdef-fail", "ts": ev_fail["ts"]},
                        "delivery_event": ev_fail,
                        "status": "retrying",
                        "first_failed_at": "2026-12-30T15:00:00+00:00",
                        "updated_at": "2026-12-30T15:00:00+00:00",
                        "alert_status": "waiter_deferred",
                    },
                    "k-wdef-claim::Antigravity": {
                        "event_key": "k-wdef-claim",
                        "seat": "Antigravity",
                        "attempts": 0,
                        "max_attempts": 4,
                        "next_retry_at": "2099-01-01T00:00:00+00:00",
                        "last_error": "deferred to live waiter w-claim pid=99999996",
                        "adapter_trace": [],
                        "event": {"topic": "agent.assist", "actor": "Grok Bot", "idempotency_key": "k-wdef-claim", "ts": ev_claim["ts"]},
                        "delivery_event": ev_claim,
                        "status": "retrying",
                        "first_failed_at": "2026-12-30T15:00:00+00:00",
                        "updated_at": "2026-12-30T15:00:00+00:00",
                        "alert_status": "waiter_deferred",
                    },
                },
                "alerted": [],
                "evicted": 0,
            },
        )
        self.store.claim_waiter_match(
            "w-claim",
            "k-wdef-claim",
            seat="Antigravity",
            pid=99999996,
            topic="agent.assist",
            match_refs={"request_id": ["rc1"]},
            now_ts=now,
            grace_seconds=3600.0,
        )
        cfg = _base_router_config()
        cfg["max_wakes_per_window"] = 3
        alerts: list[dict[str, Any]] = []
        res = bus_router.route_pending(
            self.root,
            cfg,
            dry_run=False,
            now_epoch=now,
            retry_only=True,
            run_cmd=lambda *a: (1, "boom"),
            publish_alert=lambda _root, alert: alerts.append(alert),
        )
        by_key = {r.event_key: r for r in res}
        self.assertEqual(by_key["k-wdef-claim"].status, "handled_by_waiter")
        self.assertEqual(by_key["k-wdef-fail"].status, "skipped_rate")

        # Now allow wake budget so fallback runs and fails; alert_status must leave waiter_deferred.
        cfg["max_wakes_per_window"] = 10
        res2 = bus_router.route_pending(
            self.root,
            cfg,
            dry_run=False,
            now_epoch=now,
            retry_only=True,
            run_cmd=lambda *a: (1, "boom"),
            publish_alert=lambda _root, alert: alerts.append(alert),
        )
        self.assertEqual([(r.event_key, r.status) for r in res2], [("k-wdef-fail", "error")])
        self.assertEqual(len(alerts), 1)
        _c, _d, failed, _q = self.store.load_state(dry_run=True, now_ts=now)
        self.assertEqual(failed["entries"]["k-wdef-fail::Antigravity"]["alert_status"], "sent")
        self.assertEqual(failed["entries"]["k-wdef-claim::Antigravity"]["status"], "resolved")
        self.assertEqual(failed["entries"]["k-wdef-claim::Antigravity"]["alert_status"], "suppressed")

    def test_retry_unclaimed_waiter_sets_waiter_deferred_and_dispatches_on_sigkill(self) -> None:
        import signal

        ev_sent = {
            "topic": "agent.assist",
            "ts": "2026-12-30T15:00:00-08:00",
            "idempotency_key": "k-sent-to-wdef",
            "actor": "Grok Bot",
            "refs": {"request_id": "rsent1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            "state_delta": {},
        }
        self.store.save_state(
            cursor={"file": "2026-12-30.jsonl", "line": 1},
            delivered={"keys": {}, "recent_wakes": {}},
            failed={
                "entries": {
                    "k-sent-to-wdef::Antigravity": {
                        "event_key": "k-sent-to-wdef",
                        "seat": "Antigravity",
                        "attempts": 1,
                        "max_attempts": 4,
                        "next_retry_at": "2020-01-01T00:00:00+00:00",
                        "last_error": "transient",
                        "adapter_trace": [],
                        "event": {"topic": "agent.assist", "actor": "Grok Bot", "idempotency_key": "k-sent-to-wdef", "ts": ev_sent["ts"]},
                        "delivery_event": ev_sent,
                        "source_file": "2026-12-30.jsonl",
                        "source_line": 2,
                        "status": "retrying",
                        "first_failed_at": "2026-12-30T15:00:00-08:00",
                        "updated_at": "2026-12-30T15:00:00-08:00",
                        "alert_status": "sent",
                    }
                },
                "alerted": [],
                "evicted": 0,
            },
        )
        proc = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "bin" / "busctl.py"),
                "wait",
                "--actor", "antigravity",
                "--topic", "agent.assist",
                "--ref", "request_id=rsent1",
                "--ref", "action=resolved",
                "--since", "2026-01-01T00:00:00+00:00",
                "--timeout", "30",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_env(self.root),
            cwd=str(self.root),
        )
        try:
            deadline = time.monotonic() + 3.0
            while not _wait_rows(self.root) and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertTrue(_wait_rows(self.root))
            proc.send_signal(signal.SIGSTOP)

            now = time.time()
            calls: list[list[str]] = []
            res1 = bus_router.route_pending(
                self.root,
                self.cfg,
                dry_run=False,
                now_epoch=now,
                retry_only=True,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )
            self.assertEqual(calls, [])
            self.assertEqual([(r.event_key, r.status) for r in res1], [("k-sent-to-wdef", "waiter_deferred")])
            _c, _d, failed, _q = self.store.load_state(dry_run=True, now_ts=now)
            self.assertEqual(failed["entries"]["k-sent-to-wdef::Antigravity"]["alert_status"], "waiter_deferred")

            # SIGKILL the waiter; next pass must deliver immediately despite future next_retry_at.
            proc.kill()
            proc.wait(timeout=3)
            res2 = bus_router.route_pending(
                self.root,
                self.cfg,
                dry_run=False,
                now_epoch=now,
                retry_only=True,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )
            self.assertEqual(len(calls), 1)
            self.assertEqual([(r.event_key, r.status) for r in res2], [("k-sent-to-wdef", "delivered")])
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)

    def test_pre_migration_router_db_read_only_does_not_crash(self) -> None:
        old_db = self.state_dir / "router.db"
        conn = sqlite3.connect(str(old_db))
        conn.executescript(
            """
            CREATE TABLE meta (key TEXT PRIMARY KEY, value_json TEXT NOT NULL);
            CREATE TABLE delivered (fid TEXT PRIMARY KEY, delivered_at TEXT NOT NULL);
            CREATE TABLE jobs (
                fid TEXT PRIMARY KEY, event_key TEXT NOT NULL, seat TEXT NOT NULL,
                status TEXT NOT NULL, attempts INTEGER NOT NULL, max_attempts INTEGER NOT NULL,
                next_retry_at TEXT, deadline_at TEXT, alert_status TEXT,
                payload_json TEXT NOT NULL, updated_at TEXT NOT NULL
            );
            INSERT INTO meta(key, value_json) VALUES('cursor', '{"file":"","line":0}');
            """
        )
        conn.commit()
        conn.close()

        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-old-db",
            refs={"request_id": "odb1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            root=self.root,
            skip_hooks=True,
        )
        res = bus_router.route_pending(self.root, self.cfg, dry_run=True)
        self.assertEqual([(r.seat, r.status) for r in res], [("Antigravity", "dry_run")])
        self.assertIsNone(self.store.lookup_pane_affinity(["request_id:odb1"], "Antigravity"))

    def test_earlier_day_file_append_still_defers_to_live_waiter(self) -> None:
        import bus_wait
        from unittest import mock

        f_old = self.root / "events" / "2026-12-29.jsonl"
        f_new = self.root / "events" / "2026-12-30.jsonl"
        f_old.write_text(
            json.dumps({
                "topic": "agent.assist",
                "ts": "2026-12-29T23:59:00-08:00",
                "idempotency_key": "k-prev-1",
                "actor": "Grok Bot",
                "refs": {"request_id": "other", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                "state_delta": {},
            }) + "\n",
            encoding="utf-8",
        )
        f_new.write_text(
            json.dumps({
                "topic": "agent.assist",
                "ts": "2026-12-30T00:01:00-08:00",
                "idempotency_key": "k-today-1",
                "actor": "Grok Bot",
                "refs": {"request_id": "other2", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                "state_delta": {},
            }) + "\n",
            encoding="utf-8",
        )
        min_lines = bus_wait._eof_line_counts(self.root / "events")
        self.assertEqual(min_lines, {"2026-12-29.jsonl": 1, "2026-12-30.jsonl": 1})

        # Advance router cursor past the initial lines, then append a matching event to yesterday's file.
        self.store.save_state(
            cursor={"file": "2026-12-29.jsonl", "line": 1},
            delivered={"keys": {"k-today-1::Antigravity": "2026-12-30T00:01:00+00:00"}, "recent_wakes": {}},
            failed={"entries": {}, "alerted": [], "evicted": 0},
        )
        now = time.time()
        self.store.register_waiter(
            waiter_id="w-rollover",
            seat="Antigravity",
            pid=os.getpid(),
            topic="agent.assist",
            match_refs={"request_id": ["roll1"], "action": ["resolved"]},
            expires_at=now + 60,
            now_ts=now,
            min_event_ts=float(int(now)),
            min_file="2026-12-30.jsonl",
            min_line=1,
            min_lines=min_lines,
        )
        with f_old.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "topic": "agent.assist",
                "ts": "2026-12-29T23:59:59-08:00",
                "idempotency_key": "k-rollover-match",
                "actor": "Grok Bot",
                "refs": {"request_id": "roll1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "gh"},
                "state_delta": {},
            }) + "\n")

        calls: list[list[str]] = []
        with mock.patch.object(router_store, "_pid_alive", return_value=True):
            res = bus_router.route_pending(
                self.root,
                self.cfg,
                dry_run=False,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )
        self.assertEqual(calls, [])
        roll_res = [r for r in res if r.event_key == "k-rollover-match"]
        self.assertEqual([(r.event_key, r.status) for r in roll_res], [("k-rollover-match", "waiter_deferred")])

    def test_since_strict_boundary_does_not_defer_equal_ts(self) -> None:
        from unittest import mock

        ts_exact = "2026-12-30T15:00:00-08:00"
        dt_exact = publish.chase.parse_ts(ts_exact)
        assert dt_exact is not None
        now = time.time()
        ev_eq = {
            "topic": "agent.assist",
            "ts": ts_exact,
            "idempotency_key": "k-since-eq",
            "actor": "Grok Bot",
            "refs": {"request_id": "seq1", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            "state_delta": {},
        }
        (self.root / "events" / "2026-12-30.jsonl").write_text(json.dumps(ev_eq) + "\n", encoding="utf-8")
        self.store.register_waiter(
            waiter_id="w-since-eq",
            seat="Antigravity",
            pid=os.getpid(),
            topic="agent.assist",
            match_refs={"request_id": ["seq1"], "action": ["resolved"]},
            expires_at=now + 60,
            now_ts=now,
            min_event_ts=dt_exact.timestamp(),
            min_ts_exclusive=True,
        )
        calls: list[list[str]] = []
        with mock.patch.object(router_store, "_pid_alive", return_value=True):
            res = bus_router.route_pending(
                self.root,
                self.cfg,
                dry_run=False,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.event_key, r.status) for r in res], [("k-since-eq", "delivered")])

    def test_pid_alive_rejects_mismatched_start_ticks(self) -> None:
        pid = os.getpid()
        ticks = router_store._pid_start_ticks(pid)
        self.assertIsNotNone(ticks)
        assert ticks is not None
        self.assertTrue(router_store._pid_alive(pid, expected_start_ticks=ticks))
        self.assertFalse(router_store._pid_alive(pid, expected_start_ticks=ticks + 999))

    def test_non_matching_ref_does_not_suppress_router(self) -> None:
        now = time.time()
        self.store.register_waiter(
            waiter_id="w-r1",
            seat="Antigravity",
            pid=os.getpid(),
            topic="agent.assist",
            match_refs={"request_id": ["r1"], "action": ["resolved"]},
            expires_at=now + 60,
            now_ts=now,
        )
        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-r2-res",
            refs={"request_id": "r2", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            root=self.root,
            skip_hooks=True,
        )
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            calls.append(cmd)
            return 0, "ok"

        results = bus_router.route_pending(self.root, self.cfg, dry_run=False, run_cmd=fake_run)
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.seat, r.status) for r in results], [("Antigravity", "delivered")])

    def test_claimed_waiter_suppresses_even_after_pid_exits(self) -> None:
        now = time.time()
        self.store.register_waiter(
            waiter_id="w-claimed",
            seat="Antigravity",
            pid=99999999,
            topic="agent.assist",
            match_refs={"request_id": ["r3"]},
            expires_at=now + 60,
            now_ts=now,
        )
        self.store.claim_waiter_match("w-claimed", "k-r3-res", now_ts=now, grace_seconds=120)
        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-r3-res",
            refs={"request_id": "r3", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            root=self.root,
            skip_hooks=True,
        )
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            calls.append(cmd)
            return 0, "ok"

        results = bus_router.route_pending(self.root, self.cfg, dry_run=False, run_cmd=fake_run)
        self.assertEqual(calls, [])
        self.assertEqual([(r.seat, r.adapter, r.status) for r in results], [("Antigravity", "waiter", "handled_by_waiter")])

    def test_dead_pid_or_expired_waiter_falls_back_to_router(self) -> None:
        now = time.time()
        self.store.register_waiter(
            waiter_id="w-dead",
            seat="Antigravity",
            pid=99999998,
            topic="agent.assist",
            match_refs={"request_id": ["r4"]},
            expires_at=now + 60,
            now_ts=now,
        )
        self.store.register_waiter(
            waiter_id="w-exp",
            seat="Antigravity",
            pid=os.getpid(),
            topic="agent.assist",
            match_refs={"request_id": ["r4"]},
            expires_at=now - 10,
            now_ts=now - 20,
        )
        publish.publish_event(
            topic="agent.assist",
            actor="Grok Bot",
            key="k-r4-res",
            refs={"request_id": "r4", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            root=self.root,
            skip_hooks=True,
        )
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            calls.append(cmd)
            return 0, "ok"

        results = bus_router.route_pending(self.root, self.cfg, dry_run=False, run_cmd=fake_run)
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.seat, r.status) for r in results], [("Antigravity", "delivered")])
        self.assertEqual(_wait_rows(self.root), [])

    def test_write_state_tx_preserves_waiters_and_pane_affinity(self) -> None:
        now = time.time()
        self.store.register_waiter(
            waiter_id="w-keep",
            seat="Antigravity",
            pid=os.getpid(),
            topic="work.done",
            match_refs={"work_id": ["w1"]},
            expires_at=now + 120,
            now_ts=now,
        )
        self.store.record_pane_affinity("work_id:w1", "Antigravity", "dev", "pane-7", now_ts=now)
        self.store.save_state(
            cursor={"file": "2026-12-30.jsonl", "line": 3},
            delivered={"keys": {"a::b": "2026-12-30T00:00:00+00:00"}, "recent_wakes": {}},
            failed={"entries": {}, "alerted": [], "evicted": 0},
        )
        self.assertEqual(len(_wait_rows(self.root)), 1)
        self.assertEqual(self.store.lookup_pane_affinity(["work_id:w1"], "Antigravity", now_ts=now), ("dev", "pane-7"))

    def test_fresh_waiter_does_not_suppress_older_retry_backlog(self) -> None:
        now = time.time()
        old_ev = {
            "topic": "agent.assist",
            "ts": "2026-12-30T00:00:00-08:00",
            "idempotency_key": "k-old-retry",
            "actor": "Grok Bot",
            "refs": {"request_id": "r-old", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            "state_delta": {},
        }
        self.store.save_state(
            cursor={"file": "2026-12-30.jsonl", "line": 1},
            delivered={"keys": {}, "recent_wakes": {}},
            failed={
                "entries": {
                    "k-old-retry::Antigravity": {
                        "event_key": "k-old-retry",
                        "seat": "Antigravity",
                        "attempts": 1,
                        "max_attempts": 4,
                        "next_retry_at": "2020-01-01T00:00:00+00:00",
                        "last_error": "transient",
                        "adapter_trace": [],
                        "event": {"topic": "agent.assist", "actor": "Grok Bot", "idempotency_key": "k-old-retry", "ts": old_ev["ts"]},
                        "delivery_event": old_ev,
                        "status": "retrying",
                        "first_failed_at": "2026-12-30T00:00:00+00:00",
                        "updated_at": "2026-12-30T00:00:00+00:00",
                        "alert_status": "sent",
                    }
                },
                "alerted": [],
                "evicted": 0,
            },
        )
        # Fresh EOF waiter registered after the old event.
        self.store.register_waiter(
            waiter_id="w-fresh",
            seat="Antigravity",
            pid=os.getpid(),
            topic="agent.assist",
            match_refs={"request_id": ["r-old"], "action": ["resolved"]},
            expires_at=now + 60,
            now_ts=now,
            min_event_ts=float(int(now)),
            min_file="2026-12-30.jsonl",
            min_line=1,
        )
        calls: list[list[str]] = []

        def fake_run(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            calls.append(cmd)
            return 0, "ok"

        results = bus_router.route_pending(self.root, self.cfg, dry_run=False, retry_only=True, run_cmd=fake_run)
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.seat, r.status) for r in results], [("Antigravity", "delivered")])

    def test_retry_preserves_source_line_bounds_for_same_second_waiter(self) -> None:
        from unittest import mock

        now = time.time()
        same_sec_iso = time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(int(now)))
        ev_same = {
            "topic": "agent.assist",
            "ts": same_sec_iso,
            "idempotency_key": "k-same-sec-retry",
            "actor": "Grok Bot",
            "refs": {"request_id": "rss", "requester": "Antigravity", "helper": "Grok Bot", "action": "resolved", "service": "aws"},
            "state_delta": {},
        }
        self.store.save_state(
            cursor={"file": "2026-12-30.jsonl", "line": 1},
            delivered={"keys": {}, "recent_wakes": {}},
            failed={
                "entries": {
                    "k-same-sec-retry::Antigravity": {
                        "event_key": "k-same-sec-retry",
                        "seat": "Antigravity",
                        "attempts": 1,
                        "max_attempts": 4,
                        "next_retry_at": "2020-01-01T00:00:00+00:00",
                        "last_error": "transient",
                        "adapter_trace": [],
                        "event": {"topic": "agent.assist", "actor": "Grok Bot", "idempotency_key": "k-same-sec-retry", "ts": same_sec_iso},
                        "delivery_event": ev_same,
                        "source_file": "2026-12-30.jsonl",
                        "source_line": 1,
                        "status": "retrying",
                        "first_failed_at": same_sec_iso,
                        "updated_at": same_sec_iso,
                        "alert_status": "sent",
                    }
                },
                "alerted": [],
                "evicted": 0,
            },
        )
        # EOF waiter started right after line 1 in the exact same second.
        self.store.register_waiter(
            waiter_id="w-same-sec",
            seat="Antigravity",
            pid=os.getpid(),
            topic="agent.assist",
            match_refs={"request_id": ["rss"], "action": ["resolved"]},
            expires_at=now + 60,
            now_ts=now,
            min_event_ts=float(int(now)),
            min_file="2026-12-30.jsonl",
            min_line=1,
        )
        calls: list[list[str]] = []
        with mock.patch.object(router_store, "_pid_alive", return_value=True):
            res = bus_router.route_pending(
                self.root,
                self.cfg,
                dry_run=False,
                retry_only=True,
                run_cmd=lambda cmd, *a: (calls.append(cmd) or (0, "ok")),
            )
        self.assertEqual(len(calls), 1)
        self.assertEqual([(r.seat, r.status) for r in res], [("Antigravity", "delivered")])


class TestHerdrPaneAffinity(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_bus_root(Path(self._tmp.name))
        self.store = router_store.RouterStore(self.root / "state" / "router")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _mock_herdr_runner(self, panes: list[dict[str, Any]], prompted: list[tuple[str, str]]):
        def runner(cmd: list[str], cwd: str | None, stdin_text: str | None, timeout: int) -> tuple[int, str]:
            args = cmd[1:]
            if args[:3] == ["session", "list", "--json"]:
                return 0, json.dumps({"sessions": [{"name": "dev", "running": True}]})
            if args[:4] == ["--session", "dev", "agent", "list"]:
                return 0, json.dumps({"result": {"agents": panes}})
            if args[:4] == ["--session", "dev", "agent", "get"]:
                pane_id = args[4]
                for p in panes:
                    if p["pane_id"] == pane_id:
                        return 0, json.dumps({"result": {"agent": p}})
                return 1, "{}"
            if args[:5] == ["--session", "dev", "pane", "process-info", "--pane"]:
                return 0, json.dumps({"result": {"process_info": {"foreground_processes": [{"name": "claude", "argv": ["claude"]}]}}})
            if args[:4] == ["--session", "dev", "agent", "prompt"]:
                prompted.append((args[1], args[4]))
                return 0, json.dumps({"ok": True})
            return 1, f"unexpected cmd: {cmd}"

        return runner

    def test_publish_records_affinity_and_herdr_prefers_origin_pane(self) -> None:
        res = _run_publish(
            self.root,
            "--topic", "agent.assist",
            "--actor", "claude-code",
            "--key", "k-req-9",
            "--ref", "request_id=req-9",
            "--ref", "requester=Claude Code",
            "--ref", "helper=Grok Bot",
            "--ref", "action=requested",
            "--ref", "service=dns",
            extra_env={"HERDR_SESSION": "dev", "HERDR_PANE_ID": "pane-2"},
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(
            self.store.lookup_pane_affinity(["request_id:req-9"], "Claude Code"),
            ("dev", "pane-2"),
        )

        reply = {
            "topic": "agent.assist",
            "actor": "Grok Bot",
            "idempotency_key": "k-res-9",
            "refs": {"request_id": "req-9", "requester": "Claude Code", "helper": "Grok Bot", "action": "resolved", "service": "dns"},
        }
        cfg = _base_router_config()
        seat_cfg = {"adapter": "herdr_pane", "herdr_agents": ["claude"], "herdr_bin": "herdr"}
        panes = [
            {"pane_id": "pane-1", "agent": "claude", "agent_status": "idle", "interactive_ready": True, "cwd": "/tmp/agent-bus"},
            {"pane_id": "pane-2", "agent": "claude", "agent_status": "idle", "interactive_ready": True, "cwd": "/tmp/agent-bus"},
        ]
        prompted: list[tuple[str, str]] = []
        dr = bus_router._deliver_herdr(reply, "Claude Code", seat_cfg, "herdr_pane", cfg, self._mock_herdr_runner(panes, prompted), state_root=self.root)
        self.assertEqual(dr.status, "delivered")
        self.assertEqual(prompted, [("dev", "pane-2")])

        # When preferred pane is busy, fall back cleanly to pane-1.
        panes_busy = [
            {"pane_id": "pane-1", "agent": "claude", "agent_status": "idle", "interactive_ready": True, "cwd": "/tmp/agent-bus"},
            {"pane_id": "pane-2", "agent": "claude", "agent_status": "running", "interactive_ready": True, "cwd": "/tmp/agent-bus"},
        ]
        prompted_fb: list[tuple[str, str]] = []
        dr_fb = bus_router._deliver_herdr(reply, "Claude Code", seat_cfg, "herdr_pane", cfg, self._mock_herdr_runner(panes_busy, prompted_fb), state_root=self.root)
        self.assertEqual(dr_fb.status, "delivered")
        self.assertEqual(prompted_fb, [("dev", "pane-1")])


class TestRoutingDirectoryAndValidation(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = _make_bus_root(Path(self._tmp.name))

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_catalog_check_validates_routing_json(self) -> None:
        catalog = json.loads((ROOT / "catalog" / "topics.json").read_text())
        # Pure findings(catalog) ignores filesystem; check_root validates routing.json.
        self.assertEqual(catalog_check.findings(catalog), [])
        self.assertEqual(catalog_check.check_root(ROOT), [])

        import routing  # noqa: E402
        bad = {"version": 1, "triage_seat": "NoSuchSeat", "seats": {"Ghost": {"owns": "x"}}, "kind_routes": {"k": {"topic": "work.owed", "owner": "Phantom"}}}
        errs = routing.validate_routing(catalog, bad)
        self.assertTrue(any("NoSuchSeat" in e for e in errs), errs)
        self.assertTrue(any("Ghost" in e for e in errs), errs)
        self.assertTrue(any("Phantom" in e for e in errs), errs)

        # Malformed routing.json yields a finding instead of crashing.
        (self.root / "catalog" / "routing.json").write_text("{not valid json", encoding="utf-8")
        malformed_findings = catalog_check.check_root(self.root)
        self.assertTrue(any("invalid JSON" in f for f in malformed_findings), malformed_findings)

    def test_roster_and_route_cli(self) -> None:
        r_txt = _run_busctl(self.root, "roster")
        self.assertEqual(r_txt.returncode, 0, r_txt.stderr)
        self.assertIn("Antigravity", r_txt.stdout)
        self.assertIn("Grok Bot", r_txt.stdout)

        r_json = _run_busctl(self.root, "roster", "--json")
        self.assertEqual(r_json.returncode, 0, r_json.stderr)
        rows = json.loads(r_json.stdout)
        self.assertTrue(any(row["seat"] == "Antigravity" for row in rows))

        for kind, repo, expected_owner, expected_topic in [
            ("account", "", "Grok Bot", "agent.assist"),
            ("pcc_bug", "", "Antigravity", "pcc.bug_reported"),
            ("copy_review", "", "Writing Critic", "work.owed"),
            ("code", "northidaholabs/pointcloudcraft", "Antigravity", "work.owed"),
            ("code", "unknown/repo", "Grok Bot", "work.owed"),
        ]:
            with self.subTest(kind=kind, repo=repo):
                args = ["route", "--kind", kind, "--json"]
                if repo:
                    args += ["--repo", repo]
                res = _run_busctl(self.root, *args)
                self.assertEqual(res.returncode, 0, res.stderr)
                doc = json.loads(res.stdout)
                self.assertEqual(doc["owner"], expected_owner)
                self.assertEqual(doc["topic"], expected_topic)
                self.assertIn("publish_template", doc)
                self.assertIn("--after-key", doc["wait_template"])

        import routing
        r_doc = routing.load_routing(self.root)
        for kind_name in r_doc["kind_routes"]:
            with self.subTest(kind_wait_template=kind_name):
                res_k = _run_busctl(self.root, "route", "--kind", kind_name, "--json")
                self.assertEqual(res_k.returncode, 0, res_k.stderr)
                self.assertIn("--after-key", json.loads(res_k.stdout)["wait_template"])

        bad = _run_busctl(self.root, "route", "--kind", "nonexistent_kind")
        self.assertEqual(bad.returncode, 2)
        self.assertIn("account", bad.stderr)

    def test_route_templates_shell_quote_repo_and_actor(self) -> None:
        import shlex

        crafted_repo = "foo/bar; echo pwned"
        crafted_actor = "a b; id"
        res = _run_busctl(
            self.root,
            "route",
            "--kind", "code",
            "--repo", crafted_repo,
            "--actor", crafted_actor,
            "--json",
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        doc = json.loads(res.stdout)
        pub_tokens = shlex.split(doc["publish_template"])
        self.assertIn(f"repo={crafted_repo}", pub_tokens)
        self.assertIn(crafted_actor, pub_tokens)
        wait_tokens = shlex.split(doc["wait_template"])
        self.assertIn(crafted_actor, wait_tokens)

    def test_publish_auto_triage_and_strict_validation(self) -> None:
        p_auto = _run_publish(
            self.root,
            "--topic", "work.owed",
            "--actor", "claude-code",
            "--key", "w-auto-pcc",
            "--ref", "work_id=w-auto-pcc",
            "--ref", "owner=auto",
            "--ref", "repo=northidaholabs/pointcloudcraft",
            "--ref", "done=pr_merged",
            "--ref", "pr=https://github.com/northidaholabs/pointcloudcraft/pull/1",
        )
        self.assertEqual(p_auto.returncode, 0, p_auto.stderr)
        self.assertEqual(json.loads(p_auto.stdout)["event"]["refs"]["owner"], "Antigravity")

        p_auto_unk = _run_publish(
            self.root,
            "--topic", "work.owed",
            "--actor", "claude-code",
            "--key", "w-auto-unk",
            "--ref", "work_id=w-auto-unk",
            "--ref", "owner=auto",
            "--ref", "repo=someone/unknown",
            "--ref", "done=pr_merged",
        )
        self.assertEqual(p_auto_unk.returncode, 0, p_auto_unk.stderr)
        self.assertEqual(json.loads(p_auto_unk.stdout)["event"]["refs"]["owner"], "Grok Bot")

        p_triage = _run_publish(
            self.root,
            "--topic", "work.owed",
            "--actor", "claude-code",
            "--key", "w-triage",
            "--ref", "work_id=w-triage",
            "--ref", "owner=triage",
            "--ref", "repo=cessnajim/agent-bus",
            "--ref", "done=pr_merged",
        )
        self.assertEqual(p_triage.returncode, 0, p_triage.stderr)
        self.assertEqual(json.loads(p_triage.stdout)["event"]["refs"]["owner"], "Grok Bot")

        p_bad = _run_publish(
            self.root,
            "--topic", "work.owed",
            "--actor", "claude-code",
            "--key", "w-bad-owner",
            "--ref", "work_id=w-bad-owner",
            "--ref", "owner=made-up-seat",
            "--ref", "repo=cessnajim/agent-bus",
            "--ref", "done=pr_merged",
        )
        self.assertEqual(p_bad.returncode, 2)
        self.assertIn("Grok Bot", p_bad.stderr)
        # Ensure bad event was NOT appended.
        ev_text = "".join(p.read_text() for p in (self.root / "events").glob("*.jsonl"))
        self.assertNotIn("w-bad-owner", ev_text)

        p_assist_auto = _run_publish(
            self.root,
            "--topic", "agent.assist",
            "--actor", "claude-code",
            "--key", "a-auto",
            "--ref", "request_id=ra1",
            "--ref", "requester=Claude Code",
            "--ref", "helper=auto",
            "--ref", "action=requested",
            "--ref", "service=dns",
        )
        self.assertEqual(p_assist_auto.returncode, 0, p_assist_auto.stderr)
        self.assertEqual(json.loads(p_assist_auto.stdout)["event"]["refs"]["helper"], "Grok Bot")

        p_assist_bad = _run_publish(
            self.root,
            "--topic", "agent.assist",
            "--actor", "claude-code",
            "--key", "a-bad",
            "--ref", "request_id=ra2",
            "--ref", "requester=Claude Code",
            "--ref", "helper=made-up-seat",
            "--ref", "action=requested",
            "--ref", "service=dns",
        )
        self.assertEqual(p_assist_bad.returncode, 2)
        self.assertIn("Grok Bot", p_assist_bad.stderr)
        self.assertIn("external slugs", p_assist_bad.stderr)

        # External actor slugs/aliases are explicitly accepted and canonicalized.
        for raw_owner, expected_canon in [("antigravity", "Antigravity"), ("agy", "Antigravity"), ("claude-code", "Claude Code")]:
            with self.subTest(raw_owner=raw_owner):
                p_ext = _run_publish(
                    self.root,
                    "--topic", "work.owed",
                    "--actor", "Grok Bot",
                    "--key", f"w-ext-{raw_owner}",
                    "--ref", f"work_id=w-ext-{raw_owner}",
                    "--ref", f"owner={raw_owner}",
                    "--ref", "repo=cessnajim/agent-bus",
                    "--ref", "done=pr_merged",
                )
                self.assertEqual(p_ext.returncode, 0, p_ext.stderr)
                self.assertEqual(json.loads(p_ext.stdout)["event"]["refs"]["owner"], expected_canon)

        # Corrupt routing.json must not break explicit-seat publishes and must fail cleanly for auto.
        (self.root / "catalog" / "routing.json").write_text("{corrupt", encoding="utf-8")
        p_explicit = _run_publish(
            self.root,
            "--topic", "work.owed",
            "--actor", "Grok Bot",
            "--key", "w-corrupt-explicit",
            "--ref", "work_id=w-corrupt-explicit",
            "--ref", "owner=Antigravity",
            "--ref", "repo=cessnajim/agent-bus",
            "--ref", "done=pr_merged",
        )
        self.assertEqual(p_explicit.returncode, 0, p_explicit.stderr)
        p_auto_corrupt = _run_publish(
            self.root,
            "--topic", "work.owed",
            "--actor", "Grok Bot",
            "--key", "w-corrupt-auto",
            "--ref", "work_id=w-corrupt-auto",
            "--ref", "owner=auto",
            "--ref", "repo=cessnajim/agent-bus",
            "--ref", "done=pr_merged",
        )
        self.assertEqual(p_auto_corrupt.returncode, 2)
        self.assertNotIn("Traceback", p_auto_corrupt.stderr)
        self.assertIn("routing.json", p_auto_corrupt.stderr)

    def test_router_resolves_triage_and_preserves_unroutable_owner(self) -> None:
        cfg = _base_router_config()
        catalog = json.loads((ROOT / "catalog" / "topics.json").read_text())
        ev_triage = {"topic": "work.owed", "actor": "Claude Code", "idempotency_key": "t1", "refs": {"owner": "triage"}}
        targets, diags = bus_router.resolve_targets_detailed(ev_triage, cfg, catalog=catalog)
        self.assertEqual(targets, ["Grok Bot"])
        self.assertEqual(diags, [])

        ev_unknown = {"topic": "work.owed", "actor": "Claude Code", "idempotency_key": "t2", "refs": {"owner": "totally-nonexistent-agent"}}
        targets_u, diags_u = bus_router.resolve_targets_detailed(ev_unknown, cfg, catalog=catalog)
        self.assertEqual(targets_u, [])
        self.assertEqual([d.status for d in diags_u], ["unroutable_owner"])

        # Custom triage_seat in <root>/catalog/routing.json is respected by route_pending.
        custom_routing = json.loads((self.root / "catalog" / "routing.json").read_text(encoding="utf-8"))
        custom_routing["triage_seat"] = "Admin"
        (self.root / "catalog" / "routing.json").write_text(json.dumps(custom_routing), encoding="utf-8")
        cfg_admin = _base_router_config()
        cfg_admin["seats"]["Admin"] = {
            "adapter": "cli_oneshot",
            "command": ["/bin/echo", "{prompt}"],
            "timeout": 10,
        }
        publish.publish_event(
            topic="work.owed",
            actor="Claude Code",
            key="w-custom-triage",
            refs={"work_id": "w-custom-triage", "owner": "triage", "repo": "cessnajim/agent-bus", "done": "pr_merged"},
            root=self.root,
            skip_hooks=True,
        )
        # Write a raw event with literal owner="triage" so router itself resolves triage_seat.
        ev_file = self.root / "events" / "2026-12-30.jsonl"
        with ev_file.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "topic": "work.owed",
                "ts": "2026-12-30T15:00:00-08:00",
                "idempotency_key": "w-raw-triage",
                "actor": "Claude Code",
                "refs": {"work_id": "w-raw-triage", "owner": "triage", "repo": "cessnajim/agent-bus", "done": "pr_merged"},
                "state_delta": {},
            }) + "\n")
        res = bus_router.route_pending(
            self.root,
            cfg_admin,
            dry_run=False,
            run_cmd=lambda *a: (0, "ok"),
        )
        self.assertEqual([r.seat for r in res], ["Admin", "Admin"])

    def test_build_prompt_includes_funnel_footer(self) -> None:
        ev = {
            "topic": "work.owed",
            "actor": "Grok Bot",
            "idempotency_key": "k-footer",
            "refs": {"work_id": "wf", "owner": "Antigravity", "repo": "northidaholabs/pointcloudcraft", "done": "pr_merged"},
            "note": "Do the thing.",
        }
        prompt = bus_router.build_prompt(ev, "Antigravity")
        self.assertIn("busctl.py route", prompt)
        self.assertIn("busctl.py roster", prompt)


if __name__ == "__main__":
    unittest.main()
