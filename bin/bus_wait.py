#!/usr/bin/env python3
"""Zero-polling Linux inotify waiter for agent-bus events.

Blocks until a matching event appears in $AGENT_BUS_ROOT/events/YYYY-MM-DD.jsonl
(or times out), optionally holding a waiter lease in state/router/router.db so
bus_router.py suppresses duplicate headless CLI spawns for the same reply.
"""
from __future__ import annotations

import ctypes
import json
import os
import re
import secrets
import select
import signal
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402
import inbox  # noqa: E402
import router_store  # noqa: E402

DAY_FILE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}\.jsonl$")
RECENT_FILES_WINDOW = 3

# Linux inotify constants (sys/inotify.h)
IN_MODIFY = 0x00000002
IN_CLOSE_WRITE = 0x00000008
IN_MOVED_TO = 0x00000080
IN_CREATE = 0x00000100
IN_NONBLOCK = 0x00000800
IN_CLOEXEC = 0x00080000
WATCH_MASK = IN_MODIFY | IN_CLOSE_WRITE | IN_CREATE | IN_MOVED_TO

EXIT_MATCH = 0
EXIT_ERROR = 2
EXIT_TIMEOUT = 124


class _WaitInterrupted(BaseException):
    """Raised from SIGINT/SIGTERM handler so PEP 475 does not restart select()."""


class WaitClaimError(RuntimeError):
    """Raised when a matching event could not be claimed in router.db."""


def parse_topic_patterns(raw_topics: list[str] | None) -> str:
    if not raw_topics:
        return "*"
    parts: list[str] = []
    for item in raw_topics:
        for tok in str(item).split(","):
            t = tok.strip()
            if t:
                parts.append(t)
    return ",".join(parts) if parts else "*"


def parse_ref_filters(raw_refs: list[str] | None) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for item in raw_refs or []:
        if "=" not in item:
            raise ValueError(f"expected --ref key=value[,value2], got {item!r}")
        k, v = item.split("=", 1)
        key = k.strip()
        if not key:
            raise ValueError(f"empty ref key in {item!r}")
        vals = [part.strip() for part in v.split(",") if part.strip()]
        if not vals:
            raise ValueError(f"empty ref value list in {item!r}")
        out.setdefault(key, []).extend(vals)
    return out


def _list_event_files(events_dir: Path) -> list[Path]:
    if not events_dir.is_dir():
        return []
    return sorted(p for p in events_dir.iterdir() if p.is_file() and DAY_FILE_RE.match(p.name))


def _parse_since(raw_since: str | None) -> datetime | None:
    if not raw_since:
        return None
    dt = chase.parse_ts(raw_since)
    if dt is None:
        raise ValueError(f"invalid --since ISO timestamp: {raw_since!r}")
    return dt


def _event_after_since(ev: dict[str, Any], since_dt: datetime) -> bool:
    ev_dt = chase.parse_ts(ev.get("ts"))
    if ev_dt is None:
        return False
    return ev_dt > since_dt


class _InotifyWatcher:
    """Tiny stdlib-only Linux inotify wrapper with clean polling fallback."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.fd: int | None = None
        self.wd: int = -1
        self._init_inotify()

    def _init_inotify(self) -> None:
        if not sys.platform.startswith("linux"):
            return
        try:
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            libc.inotify_init1.argtypes = [ctypes.c_int]
            libc.inotify_init1.restype = ctypes.c_int
            libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
            libc.inotify_add_watch.restype = ctypes.c_int
            fd = int(libc.inotify_init1(IN_NONBLOCK | IN_CLOEXEC))
            if fd < 0:
                return
            wd = int(libc.inotify_add_watch(fd, os.fsencode(str(self.directory)), WATCH_MASK))
            if wd < 0:
                os.close(fd)
                return
            self.fd = fd
            self.wd = wd
        except (OSError, AttributeError):
            self.close()

    def wait(self, timeout_s: float) -> None:
        if timeout_s <= 0:
            return
        if self.fd is None:
            time.sleep(min(timeout_s, 0.25))
            return
        try:
            readable, _, _ = select.select([self.fd], [], [], timeout_s)
        except InterruptedError:
            return
        if readable:
            while True:
                try:
                    data = os.read(self.fd, 65536)
                    if not data:
                        break
                except BlockingIOError:
                    break
                except OSError:
                    break

    def close(self) -> None:
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None
            self.wd = -1


def _init_scan_state(
    events_dir: Path,
    *,
    after_key: str | None,
    since_dt: datetime | None,
) -> tuple[dict[Path, int], bool]:
    """Return (file->byte_offset map, seen_after_key flag)."""
    files = _list_event_files(events_dir)
    offsets: dict[Path, int] = {}
    if after_key:
        # Look through the last 2 event files for after_key.
        for f in files[:-2]:
            try:
                offsets[f] = f.stat().st_size
            except OSError:
                offsets[f] = 0
        recent = files[-2:]
        found = False
        for i, f in enumerate(recent):
            if found:
                offsets[f] = 0
                continue
            pos = 0
            try:
                raw_bytes = f.read_bytes()
            except OSError:
                offsets[f] = 0
                continue
            for raw_line in raw_bytes.splitlines(keepends=True):
                if not raw_line.endswith(b"\n"):
                    break
                next_pos = pos + len(raw_line)
                text = raw_line.decode("utf-8", errors="replace").strip()
                if text:
                    try:
                        ev = json.loads(text)
                    except json.JSONDecodeError:
                        ev = None
                    if isinstance(ev, dict) and ev.get("idempotency_key") == after_key:
                        # Mark every earlier file in recent as EOF so post-key scans
                        # never return stale matches from before after_key.
                        for prev_f in recent[:i]:
                            try:
                                offsets[prev_f] = prev_f.stat().st_size
                            except OSError:
                                offsets[prev_f] = 0
                        offsets[f] = next_pos
                        found = True
                        break
                pos = next_pos
            if not found:
                offsets[f] = pos
        return offsets, found

    if since_dt is not None:
        for f in files:
            offsets[f] = 0
        return offsets, True

    # Default: start at EOF of complete lines for recent files only; older files
    # are sealed via stat() so startup stays O(1) as event history grows.
    for f in files[:-RECENT_FILES_WINDOW]:
        try:
            offsets[f] = f.stat().st_size
        except OSError:
            offsets[f] = 0
    for f in files[-RECENT_FILES_WINDOW:]:
        pos = 0
        try:
            raw_bytes = f.read_bytes()
            for raw_line in raw_bytes.splitlines(keepends=True):
                if not raw_line.endswith(b"\n"):
                    break
                pos += len(raw_line)
        except OSError:
            pos = 0
        offsets[f] = pos
    return offsets, True


def _scan_for_match(
    events_dir: Path,
    offsets: dict[Path, int],
    *,
    topic_pattern: str,
    match_refs: dict[str, list[str]],
    after_key: str | None,
    seen_after_key: bool,
    since_dt: datetime | None,
) -> tuple[dict[str, Any] | None, bool]:
    """Read complete lines appended past offsets; return (matched_event, seen_after_key)."""
    for f in _list_event_files(events_dir):
        start_pos = offsets.get(f, 0)
        try:
            size = f.stat().st_size
        except OSError:
            continue
        if size < start_pos:
            start_pos = 0
        if size == start_pos:
            offsets[f] = start_pos
            continue
        try:
            with f.open("rb") as fh:
                fh.seek(start_pos)
                chunk = fh.read()
        except OSError:
            continue
        pos = start_pos
        for raw_line in chunk.splitlines(keepends=True):
            if not raw_line.endswith(b"\n"):
                # Incomplete trailing line; leave offset before it until flushed.
                break
            pos += len(raw_line)
            text = raw_line.decode("utf-8", errors="replace").strip()
            if not text:
                continue
            try:
                ev = json.loads(text)
            except json.JSONDecodeError:
                continue
            if not isinstance(ev, dict):
                continue
            if after_key and not seen_after_key:
                if ev.get("idempotency_key") == after_key:
                    seen_after_key = True
                    # Return immediately so the caller registers its lease with exact
                    # post-after_key bounds before scanning any subsequent line.
                    offsets[f] = pos
                    return None, True
                continue
            if since_dt is not None and not _event_after_since(ev, since_dt):
                continue
            if router_store.event_matches_waiter(ev, topic_pattern, match_refs):
                offsets[f] = pos
                return ev, seen_after_key
        offsets[f] = pos
    return None, seen_after_key


def _eof_line_counts(events_dir: Path, *, max_files: int = RECENT_FILES_WINDOW) -> dict[str, Any]:
    """Return {filename: count of complete newline-terminated lines} for recent day files.

    When older files exist beyond max_files, records '_sealed_before' so the router
    treats those historical files as sealed without storing one entry per day forever.
    """
    files = _list_event_files(events_dir)
    counts: dict[str, Any] = {}
    recent = files[-max_files:] if max_files > 0 else files
    if len(files) > len(recent) and recent:
        counts["_sealed_before"] = recent[0].name
    for f in recent:
        try:
            counts[f.name] = sum(1 for raw_line in f.open("rb") if raw_line.endswith(b"\n"))
        except OSError:
            counts[f.name] = 0
    return counts


def _offsets_to_min_lines(events_dir: Path, offsets: dict[Path, int]) -> dict[str, Any]:
    """Convert recent file scan byte offsets into complete-line bounds for waiter leases."""
    files = _list_event_files(events_dir)
    recent = files[-RECENT_FILES_WINDOW:]
    bounds: dict[str, Any] = {}
    if len(files) > len(recent) and recent:
        bounds["_sealed_before"] = recent[0].name
    for f in recent:
        end_pos = int(offsets.get(f, 0))
        if end_pos <= 0:
            bounds[f.name] = 0
            continue
        try:
            with f.open("rb") as fh:
                chunk = fh.read(end_pos)
            bounds[f.name] = sum(1 for raw_line in chunk.splitlines(keepends=True) if raw_line.endswith(b"\n"))
        except OSError:
            bounds[f.name] = 0
    return bounds


def _eof_position(events_dir: Path) -> tuple[str | None, int | None]:
    counts = {k: int(v) for k, v in _eof_line_counts(events_dir).items() if k != "_sealed_before"}
    if not counts:
        return None, None
    last_name = max(counts)
    return last_name, counts[last_name]


def _arm_parent_death_signal(initial_ppid: int) -> bool:
    """On Linux, ask kernel to SIGTERM this waiter if its parent exits; return True if already orphaned."""
    if sys.platform.startswith("linux"):
        try:
            libc = ctypes.CDLL("libc.so.6", use_errno=True)
            libc.prctl.argtypes = [
                ctypes.c_int,
                ctypes.c_ulong,
                ctypes.c_ulong,
                ctypes.c_ulong,
                ctypes.c_ulong,
            ]
            libc.prctl.restype = ctypes.c_int
            # PR_SET_PDEATHSIG = 1
            libc.prctl(1, int(signal.SIGTERM), 0, 0, 0)
        except (OSError, AttributeError):
            pass
    return os.getppid() != initial_ppid


def wait_for_event(
    root: Path,
    *,
    seat: str,
    topic_pattern: str = "*",
    match_refs: dict[str, list[str]] | None = None,
    after_key: str | None = None,
    since_dt: datetime | None = None,
    timeout_s: float = 900.0,
    use_lease: bool = True,
    claim_id_out: list[str] | None = None,
) -> dict[str, Any] | None:
    events_dir = root / "events"
    events_dir.mkdir(parents=True, exist_ok=True)
    refs_filter = match_refs or {}
    now_ts = time.time()
    deadline_mono = time.monotonic() + max(0.0, float(timeout_s))
    initial_ppid = os.getppid()

    # Compute scan offsets before registering lease so the lease records exact
    # lower bounds and cannot suppress backlog/retry events the waiter will never see.
    offsets, seen_after_key = _init_scan_state(events_dir, after_key=after_key, since_dt=since_dt)

    # Require at least one --ref filter before registering a lease so neither
    # unfiltered nor topic-only waits can swallow unrelated routed work for the seat.
    effective_use_lease = bool(use_lease and bool(refs_filter))

    store: router_store.RouterStore | None = None
    waiter_id: str | None = None

    def _register_lease() -> None:
        nonlocal store, waiter_id
        if not effective_use_lease or waiter_id is not None:
            return
        reg_now = time.time()
        min_file: str | None = None
        min_line: int | None = None
        min_lines: dict[str, Any] | None = None
        min_event_ts: float = float(int(reg_now))
        min_ts_exclusive = False
        if since_dt is not None:
            min_event_ts = since_dt.timestamp()
            min_ts_exclusive = True
        elif after_key:
            min_lines = _offsets_to_min_lines(events_dir, offsets)
            non_meta = {k: int(v) for k, v in min_lines.items() if k != "_sealed_before"}
            if non_meta:
                last_name = max(non_meta)
                min_file, min_line = last_name, non_meta[last_name]
        else:
            min_lines = _eof_line_counts(events_dir)
            non_meta = {k: int(v) for k, v in min_lines.items() if k != "_sealed_before"}
            if non_meta:
                last_name = max(non_meta)
                min_file, min_line = last_name, non_meta[last_name]
        store = router_store.RouterStore(root / "state" / "router")
        waiter_id = f"w-{os.getpid()}-{secrets.token_hex(6)}"
        store.register_waiter(
            waiter_id=waiter_id,
            seat=seat,
            pid=os.getpid(),
            topic=topic_pattern,
            match_refs=refs_filter,
            expires_at=max(reg_now, now_ts) + max(0.0, float(timeout_s)) + 15.0,
            now_ts=reg_now,
            min_event_ts=min_event_ts,
            min_file=min_file,
            min_line=min_line,
            min_lines=min_lines,
            min_ts_exclusive=min_ts_exclusive,
        )

    # Defer lease registration while --after-key has not yet been seen so matching
    # pre-key events are never stalled as waiter_deferred.
    if not (after_key and not seen_after_key):
        _register_lease()

    matched: dict[str, Any] | None = None
    interrupted = False
    prev_handlers: dict[signal.Signals, Any] = {}

    def _on_sig(signum: int, _frame: Any) -> None:
        raise _WaitInterrupted(signum)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            prev_handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, _on_sig)
        except (OSError, ValueError):
            pass

    watcher = _InotifyWatcher(events_dir)
    try:
        if _arm_parent_death_signal(initial_ppid):
            interrupted = True
        while not interrupted:
            if os.getppid() != initial_ppid:
                interrupted = True
                break
            was_seen = seen_after_key
            ev, seen_after_key = _scan_for_match(
                events_dir,
                offsets,
                topic_pattern=topic_pattern,
                match_refs=refs_filter,
                after_key=after_key,
                seen_after_key=seen_after_key,
                since_dt=since_dt,
            )
            if after_key and not was_seen and seen_after_key:
                _register_lease()
                continue
            if ev is not None:
                if store is not None and waiter_id is not None:
                    ev_key = str(ev.get("idempotency_key") or "")
                    if ev_key:
                        # Mask termination signals before claiming so a signal cannot
                        # interrupt the SQLite claim and leave an unclaimed row behind.
                        for sig in list(prev_handlers):
                            try:
                                signal.signal(sig, signal.SIG_IGN)
                            except (OSError, ValueError):
                                pass
                        try:
                            store.claim_waiter_match(
                                waiter_id,
                                ev_key,
                                seat=seat,
                                pid=os.getpid(),
                                topic=topic_pattern,
                                match_refs=refs_filter,
                                now_ts=time.time(),
                                grace_seconds=3600.0,
                            )
                            if claim_id_out is not None:
                                claim_id_out.append(waiter_id)
                        except _WaitInterrupted:
                            matched = None
                            interrupted = True
                            break
                        except (sqlite3.Error, OSError) as exc:
                            matched = None
                            interrupted = True
                            raise WaitClaimError(f"failed to claim waiter match: {exc}") from exc
                matched = ev
                return matched
            remaining = deadline_mono - time.monotonic()
            if remaining <= 0:
                break
            watcher.wait(remaining)
    except _WaitInterrupted:
        interrupted = True
    finally:
        # Ignore further signals briefly while unregistering and doing final catch-up scan.
        for sig in list(prev_handlers):
            try:
                signal.signal(sig, signal.SIG_IGN)
            except (OSError, ValueError):
                pass
        watcher.close()
        if matched is None and not interrupted:
            # Final catch-up scan and claim WHILE the lease is still held (only on
            # normal timeout, never on SIGINT/SIGTERM), so the router cannot dispatch
            # the same event in a gap between unregister and final scan.
            ev, seen_after_key = _scan_for_match(
                events_dir,
                offsets,
                topic_pattern=topic_pattern,
                match_refs=refs_filter,
                after_key=after_key,
                seen_after_key=seen_after_key,
                since_dt=since_dt,
            )
            if ev is not None:
                if store is not None and waiter_id is not None:
                    ev_key = str(ev.get("idempotency_key") or "")
                    if ev_key:
                        try:
                            store.claim_waiter_match(
                                waiter_id,
                                ev_key,
                                seat=seat,
                                pid=os.getpid(),
                                topic=topic_pattern,
                                match_refs=refs_filter,
                                now_ts=time.time(),
                                grace_seconds=3600.0,
                            )
                            if claim_id_out is not None:
                                claim_id_out.append(waiter_id)
                        except (sqlite3.Error, OSError) as exc:
                            try:
                                store.unregister_waiter(waiter_id)
                            except (sqlite3.Error, OSError):
                                pass
                            raise WaitClaimError(f"failed to claim waiter match: {exc}") from exc
                matched = ev
        if matched is None and store is not None and waiter_id is not None:
            try:
                store.unregister_waiter(waiter_id)
            except (sqlite3.Error, OSError):
                pass
        for sig, prev in prev_handlers.items():
            try:
                signal.signal(sig, prev)
            except (OSError, ValueError):
                pass
    return matched


def wait_main(argv: list[str] | None = None, *, root: Path | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(prog="busctl.py wait", description="Block via inotify until a matching event arrives")
    ap.add_argument("--actor", required=True, help="Actor slug or canonical seat name")
    ap.add_argument("--topic", action="append", default=[], help="Topic pattern (repeatable, comma-separated, prefix.*, or *)")
    ap.add_argument("--ref", action="append", default=[], help="Ref filter key=val1[,val2] (repeatable)")
    ap.add_argument("--after-key", help="Match only events strictly after this idempotency_key")
    ap.add_argument("--since", help="Match only events strictly after this ISO-8601 timestamp")
    ap.add_argument("--timeout", type=float, default=900.0, help="Timeout in seconds (default: 900)")
    ap.add_argument("--no-lease", action="store_true", help="Do not register a router waiter lease")
    args = ap.parse_args(argv)

    bus_dir = root if root is not None else chase.bus_root()
    try:
        catalog = inbox.load_catalog(bus_dir)
        seat = inbox.require_known_actor(args.actor, catalog)
        topic_pattern = parse_topic_patterns(args.topic)
        match_refs = parse_ref_filters(args.ref)
        since_dt = _parse_since(args.since)
    except SystemExit as exc:
        print(str(exc), file=sys.stderr)
        return EXIT_ERROR
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return EXIT_ERROR

    if args.timeout < 0:
        print("--timeout must be >= 0", file=sys.stderr)
        return EXIT_ERROR

    claimed_ids: list[str] = []
    try:
        ev = wait_for_event(
            bus_dir,
            seat=seat,
            topic_pattern=topic_pattern,
            match_refs=match_refs,
            after_key=args.after_key,
            since_dt=since_dt,
            timeout_s=args.timeout,
            use_lease=not args.no_lease,
            claim_id_out=claimed_ids,
        )
    except WaitClaimError as exc:
        print(
            json.dumps({
                "status": "claim_error",
                "seat": seat,
                "topic": topic_pattern,
                "error": str(exc),
                "ts": datetime.now(tz=timezone.utc).isoformat(timespec="seconds"),
            }),
            file=sys.stderr,
        )
        return EXIT_ERROR
    if ev is None:
        print(
            json.dumps({
                "status": "timeout",
                "seat": seat,
                "topic": topic_pattern,
                "timeout": args.timeout,
                "ts": datetime.now(tz=timezone.utc).isoformat(timespec="seconds"),
            }),
            file=sys.stderr,
        )
        return EXIT_TIMEOUT
    try:
        sys.stdout.write(json.dumps(ev, ensure_ascii=False) + "\n")
        sys.stdout.flush()
    except (BrokenPipeError, OSError):
        if claimed_ids:
            try:
                router_store.RouterStore(bus_dir / "state" / "router").delete_waiter(claimed_ids[0])
            except (sqlite3.Error, OSError):
                pass
        return EXIT_ERROR
    return EXIT_MATCH


if __name__ == "__main__":
    sys.exit(wait_main())
