"""Transactional SQLite WAL state store for bus_router.py.

Authoritative state lives in state/router/router.db.
Legacy cursor.json / delivered.json / failed.json are imported ONCE when
router.db does not yet exist, and exported strictly one-way as read-only
JSON snapshots whenever their corresponding section changes.
"""
from __future__ import annotations

import json
import os
import secrets
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any

DB_FILENAME = "router.db"
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS delivered (
    fid TEXT PRIMARY KEY,
    delivered_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
    fid TEXT PRIMARY KEY,
    event_key TEXT NOT NULL,
    seat TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    max_attempts INTEGER NOT NULL,
    next_retry_at TEXT,
    deadline_at TEXT,
    alert_status TEXT,
    payload_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_seat_status ON jobs(seat, status);
CREATE TABLE IF NOT EXISTS waiters (
    waiter_id TEXT PRIMARY KEY,
    seat TEXT NOT NULL,
    pid INTEGER NOT NULL,
    topic TEXT NOT NULL,
    match_refs_json TEXT NOT NULL,
    expires_at REAL NOT NULL,
    claimed_event_key TEXT,
    created_at REAL NOT NULL,
    min_event_ts REAL,
    min_file TEXT,
    min_line INTEGER,
    min_lines_json TEXT,
    min_ts_exclusive INTEGER DEFAULT 0,
    pid_start_ticks INTEGER
);
CREATE INDEX IF NOT EXISTS idx_waiters_seat_topic ON waiters(seat, topic);
CREATE INDEX IF NOT EXISTS idx_waiters_expires ON waiters(expires_at);
CREATE TABLE IF NOT EXISTS pane_affinity (
    corr_key TEXT NOT NULL,
    seat TEXT NOT NULL,
    herdr_session TEXT NOT NULL,
    pane_id TEXT NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    PRIMARY KEY (corr_key, seat)
);
CREATE INDEX IF NOT EXISTS idx_pane_affinity_expires ON pane_affinity(expires_at);
"""


def _norm_ref_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _topic_matches_pattern(topic: str, topic_pattern: str) -> bool:
    patterns = [p.strip() for p in str(topic_pattern or "*").split(",") if p.strip()]
    if not patterns:
        return True
    for pat in patterns:
        if pat == "*" or pat == topic:
            return True
        if pat.endswith(".*") and topic.startswith(pat[:-1]):
            return True
    return False


def event_matches_waiter(
    event: dict[str, Any],
    topic_pattern: str,
    match_refs: dict[str, list[str]] | None,
) -> bool:
    topic = str(event.get("topic") or "").strip()
    if not _topic_matches_pattern(topic, topic_pattern):
        return False
    if not match_refs:
        return True
    refs = event.get("refs") or {}
    if not isinstance(refs, dict):
        return False
    for key, allowed_vals in match_refs.items():
        if key not in refs:
            return False
        actual = _norm_ref_value(refs[key])
        allowed_norm = [_norm_ref_value(v) for v in allowed_vals]
        if actual not in allowed_norm:
            return False
    return True


def _pid_start_ticks(pid: int) -> int | None:
    """Return kernel process start time (field 22 of /proc/<pid>/stat), or None."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return None
    try:
        stat_text = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        rparen = stat_text.rfind(")")
        if rparen == -1:
            return None
        fields = stat_text[rparen + 2 :].split()
        if len(fields) > 19:
            return int(fields[19])
    except (OSError, ValueError):
        return None
    return None


def _pid_alive(pid: int, expected_start_ticks: int | None = None) -> bool:
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # Reject zombie processes and verify kernel start time when recorded (exact PID-reuse proof).
    stat_path = Path(f"/proc/{pid}/stat")
    try:
        stat_text = stat_path.read_text(encoding="utf-8", errors="replace")
        rparen = stat_text.rfind(")")
        if rparen != -1:
            fields = stat_text[rparen + 2 :].split()
            if fields and fields[0] == "Z":
                return False
            if expected_start_ticks is not None and len(fields) > 19:
                try:
                    if int(fields[19]) != int(expected_start_ticks):
                        return False
                except ValueError:
                    return False
    except OSError:
        pass
    if expected_start_ticks is None:
        # Legacy row fallback: verify cmdline belongs to a bus waiter process.
        cmdline_path = Path(f"/proc/{pid}/cmdline")
        try:
            raw_cmd = cmdline_path.read_text(encoding="utf-8", errors="replace").lower()
            if raw_cmd and not any(tok in raw_cmd for tok in ("busctl", "bus_wait")):
                return False
        except OSError:
            pass
    return True


def _atomic_write_json(path: Path, doc: dict[str, Any], *, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{secrets.token_hex(4)}.tmp"
    payload = json.dumps(doc, indent=2) + "\n"
    try:
        if mode is not None:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(payload)
        else:
            tmp.write_text(payload, encoding="utf-8")
        tmp.replace(path)
    finally:
        if tmp.exists():
            tmp.unlink()


def _load_json(path: Path, default: dict[str, Any]) -> dict[str, Any]:
    if not path.is_file():
        return dict(default)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else dict(default)
    except (OSError, json.JSONDecodeError):
        return dict(default)


def _load_legacy_failed(
    path: Path,
    now_ts: float,
    *,
    dry_run: bool,
) -> tuple[dict[str, Any], Path | None]:
    default: dict[str, Any] = {"entries": {}, "alerted": [], "evicted": 0}
    if not path.exists():
        return default, None
    raw_bytes = path.read_bytes()
    try:
        data = json.loads(raw_bytes.decode("utf-8"))
        if not isinstance(data, dict) or not isinstance(data.get("entries"), dict):
            raise ValueError(f"invalid router failure state: {path}")
        data.setdefault("alerted", [])
        data.setdefault("evicted", 0)
        return data, None
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        if dry_run:
            print(
                f"bus_router: dry-run detected corrupt failure state at {path} (not quarantined): {exc}",
                file=sys.stderr,
            )
            return default, None
        quarantine = path.with_name(f"{path.name}.corrupt-{int(now_ts)}")
        try:
            path.rename(quarantine)
        except OSError:
            quarantine = path
        print(f"bus_router: quarantined corrupt failure state to {quarantine}: {exc}", file=sys.stderr)
        return default, quarantine


def _is_corruption_error(exc: Exception) -> bool:
    """Return True only for real database/JSON corruption, never transient OperationalErrors."""
    if isinstance(exc, (json.JSONDecodeError, ValueError)):
        return True
    if not isinstance(exc, sqlite3.DatabaseError):
        return False
    code = getattr(exc, "sqlite_errorcode", None)
    corrupt_codes = tuple(
        c for c in (getattr(sqlite3, "SQLITE_CORRUPT", None), getattr(sqlite3, "SQLITE_NOTADB", None))
        if c is not None
    )
    if code is not None and code in corrupt_codes:
        return True
    msg = str(exc).lower()
    return "not a database" in msg or "malformed" in msg or "corrupt" in msg


def _ro_uri(db_path: Path) -> str:
    """Open cleanly-closed WAL DBs as immutable=1 so read-only opens leave no -wal/-shm sidecars."""
    if not Path(f"{db_path}-wal").exists():
        return f"file:{db_path}?mode=ro&immutable=1"
    return f"file:{db_path}?mode=ro"


def _cursor_tuple(cur: dict[str, Any] | None) -> tuple[str, int]:
    if not isinstance(cur, dict):
        return ("", 0)
    try:
        line = int(cur.get("line") or 0)
    except (TypeError, ValueError):
        line = 0
    return (str(cur.get("file") or ""), line)


def _open_conn(db_path: Path, *, create: bool = True, allow_immutable: bool = True) -> sqlite3.Connection:
    if not create:
        uri = _ro_uri(db_path) if allow_immutable else f"file:{db_path}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=5.0)
        conn.row_factory = sqlite3.Row
        return conn
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if not db_path.exists():
        fd = os.open(db_path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
    conn = sqlite3.connect(str(db_path), timeout=5.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.executescript(SCHEMA_SQL)
    existing_waiter_cols = {
        str(row[1]) for row in conn.execute("PRAGMA table_info(waiters)").fetchall()
    }
    for col_name, col_type in (
        ("min_event_ts", "REAL"),
        ("min_file", "TEXT"),
        ("min_line", "INTEGER"),
        ("min_lines_json", "TEXT"),
        ("min_ts_exclusive", "INTEGER DEFAULT 0"),
        ("pid_start_ticks", "INTEGER"),
    ):
        if col_name not in existing_waiter_cols:
            conn.execute(f"ALTER TABLE waiters ADD COLUMN {col_name} {col_type}")
    try:
        db_path.chmod(0o600)
    except OSError:
        pass
    return conn


def _quarantine_db(db_path: Path, now_ts: float) -> Path:
    ts = int(now_ts)
    quarantine = db_path.with_name(f"{db_path.name}.corrupt-{ts}")
    for suffix in ("", "-wal", "-shm"):
        src = Path(f"{db_path}{suffix}")
        if src.exists():
            dst = Path(f"{quarantine}{suffix}")
            try:
                src.rename(dst)
            except OSError:
                if suffix == "":
                    quarantine = src
    return quarantine


def _write_state_tx(
    conn: sqlite3.Connection,
    cursor: dict[str, Any],
    delivered: dict[str, Any],
    failed: dict[str, Any],
) -> None:
    keys_map = delivered.get("keys") if isinstance(delivered.get("keys"), dict) else {}
    recent_wakes = delivered.get("recent_wakes") if isinstance(delivered.get("recent_wakes"), dict) else {}
    entries = failed.get("entries") if isinstance(failed.get("entries"), dict) else {}
    alerted = list(failed.get("alerted") or [])
    evicted = int(failed.get("evicted", 0))

    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.executemany(
            "INSERT INTO meta(key, value_json) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",
            [
                ("cursor", json.dumps(cursor)),
                ("recent_wakes", json.dumps(recent_wakes)),
                ("alerted", json.dumps(alerted)),
                ("evicted", json.dumps(evicted)),
            ],
        )
        conn.execute("DELETE FROM delivered")
        if keys_map:
            conn.executemany(
                "INSERT INTO delivered(fid, delivered_at) VALUES(?, ?)",
                [(str(fid), str(ts)) for fid, ts in keys_map.items()],
            )
        conn.execute("DELETE FROM jobs")
        if entries:
            conn.executemany(
                "INSERT INTO jobs(fid, event_key, seat, status, attempts, max_attempts, "
                "next_retry_at, deadline_at, alert_status, payload_json, updated_at) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        str(fid),
                        str(e.get("event_key") or ""),
                        str(e.get("seat") or ""),
                        str(e.get("status") or ""),
                        int(e.get("attempts") or 0),
                        int(e.get("max_attempts") or 4),
                        str(e["next_retry_at"]) if e.get("next_retry_at") is not None else None,
                        str(e["deadline_at"]) if e.get("deadline_at") is not None else None,
                        str(e["alert_status"]) if e.get("alert_status") is not None else None,
                        json.dumps(e),
                        str(e.get("updated_at") or ""),
                    )
                    for fid, e in entries.items()
                    if isinstance(e, dict)
                ],
            )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def _read_state_tx(conn: sqlite3.Connection) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    meta_rows = {row["key"]: json.loads(row["value_json"]) for row in conn.execute("SELECT key, value_json FROM meta")}
    raw_cursor = meta_rows.get("cursor")
    cursor: dict[str, Any] = raw_cursor if isinstance(raw_cursor, dict) else {"file": "", "line": 0}
    recent_wakes = meta_rows.get("recent_wakes") if isinstance(meta_rows.get("recent_wakes"), dict) else {}
    alerted = meta_rows.get("alerted") if isinstance(meta_rows.get("alerted"), list) else []
    evicted = int(meta_rows.get("evicted", 0))

    delivered_keys = {
        row["fid"]: row["delivered_at"]
        for row in conn.execute("SELECT fid, delivered_at FROM delivered ORDER BY rowid")
    }
    entries: dict[str, Any] = {}
    for row in conn.execute("SELECT fid, payload_json FROM jobs"):
        entries[row["fid"]] = json.loads(row["payload_json"])
    return (
        cursor,
        {"keys": delivered_keys, "recent_wakes": recent_wakes},
        {"entries": entries, "alerted": alerted, "evicted": evicted},
    )


def load_failed_snapshot(db_path: Path) -> tuple[dict[str, Any] | None, str | None]:
    """Read-only helper for webhook_health.py to inspect jobs from router.db."""
    if not db_path.is_file():
        return None, None
    uri = _ro_uri(db_path)
    used_immutable = "immutable=1" in uri
    try:
        try:
            conn = sqlite3.connect(uri, uri=True, timeout=5.0)
            conn.row_factory = sqlite3.Row
            try:
                _, _, failed = _read_state_tx(conn)
                return failed, None
            finally:
                conn.close()
        except sqlite3.DatabaseError:
            if not used_immutable:
                raise
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
            conn.row_factory = sqlite3.Row
            try:
                _, _, failed = _read_state_tx(conn)
                return failed, None
            finally:
                conn.close()
    except (sqlite3.Error, OSError, json.JSONDecodeError, ValueError) as exc:
        return None, f"{db_path.name}: {type(exc).__name__}"


class RouterStore:
    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.db_path = state_dir / DB_FILENAME
        self.cursor_path = state_dir / "cursor.json"
        self.delivered_path = state_dir / "delivered.json"
        self.failed_path = state_dir / "failed.json"

    def load_state(
        self,
        *,
        dry_run: bool = False,
        now_ts: float | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], Path | None]:
        ts = time.time() if now_ts is None else now_ts
        default_cursor: dict[str, Any] = {"file": "", "line": 0}
        default_delivered: dict[str, Any] = {"keys": {}, "recent_wakes": {}}
        default_failed: dict[str, Any] = {"entries": {}, "alerted": [], "evicted": 0}

        if not self.db_path.exists():
            cursor = _load_json(self.cursor_path, default_cursor)
            delivered = _load_json(self.delivered_path, default_delivered)
            delivered.setdefault("keys", {})
            delivered.setdefault("recent_wakes", {})
            failed, quarantined = _load_legacy_failed(self.failed_path, ts, dry_run=dry_run)
            if not dry_run:
                conn = _open_conn(self.db_path, create=True)
                try:
                    _write_state_tx(conn, cursor, delivered, failed)
                finally:
                    conn.close()
            return cursor, delivered, failed, quarantined

        try:
            used_immutable = dry_run and ("immutable=1" in _ro_uri(self.db_path))
            try:
                conn = _open_conn(self.db_path, create=not dry_run, allow_immutable=used_immutable)
                try:
                    cursor, delivered, failed = _read_state_tx(conn)
                finally:
                    conn.close()
            except sqlite3.DatabaseError:
                if not used_immutable:
                    raise
                conn = _open_conn(self.db_path, create=False, allow_immutable=False)
                try:
                    cursor, delivered, failed = _read_state_tx(conn)
                finally:
                    conn.close()
        except (sqlite3.DatabaseError, json.JSONDecodeError, ValueError) as exc:
            if not _is_corruption_error(exc):
                raise
            if dry_run:
                print(
                    f"bus_router: dry-run detected corrupt router db at {self.db_path} (not quarantined): {exc}",
                    file=sys.stderr,
                )
                return default_cursor, default_delivered, default_failed, None
            quarantined = _quarantine_db(self.db_path, ts)
            print(f"bus_router: quarantined corrupt router db to {quarantined}: {exc}", file=sys.stderr)
            # Recover cursor, delivered, and failed from the last exported snapshots
            # so a corrupt DB never replays history or drops valid retries.
            rec_cursor = _load_json(self.cursor_path, default_cursor)
            rec_delivered = _load_json(self.delivered_path, default_delivered)
            rec_delivered.setdefault("keys", {})
            rec_delivered.setdefault("recent_wakes", {})
            rec_failed, _ = _load_legacy_failed(self.failed_path, ts, dry_run=False)
            conn = _open_conn(self.db_path, create=True)
            try:
                _write_state_tx(conn, rec_cursor, rec_delivered, rec_failed)
            finally:
                conn.close()
            _atomic_write_json(self.cursor_path, rec_cursor)
            _atomic_write_json(self.delivered_path, rec_delivered)
            _atomic_write_json(self.failed_path, rec_failed, mode=0o600)
            return rec_cursor, rec_delivered, rec_failed, quarantined

        # Safe rollback/roll-forward reconciliation: if a rollback to legacy JSON
        # advanced cursor.json past router.db, merge delivered.json and take the newer cursor.
        snap_cursor = _load_json(self.cursor_path, default_cursor)
        if _cursor_tuple(snap_cursor) > _cursor_tuple(cursor):
            print(
                f"bus_router: cursor.json ({snap_cursor.get('file')}:{snap_cursor.get('line')}) is ahead of "
                f"router.db ({cursor.get('file')}:{cursor.get('line')}); reconciling snapshots into router.db",
                file=sys.stderr,
            )
            cursor = snap_cursor
            snap_delivered = _load_json(self.delivered_path, default_delivered)
            merged_keys = dict(delivered.get("keys") or {})
            for fid, dts in (snap_delivered.get("keys") or {}).items():
                merged_keys.setdefault(str(fid), str(dts))
            merged_wakes = dict(delivered.get("recent_wakes") or {})
            for seat, wakes in (snap_delivered.get("recent_wakes") or {}).items():
                if isinstance(wakes, list):
                    existing = list(merged_wakes.get(seat) or [])
                    merged_wakes[seat] = sorted(set(existing + wakes))
            delivered = {"keys": merged_keys, "recent_wakes": merged_wakes}
            snap_failed, _ = _load_legacy_failed(self.failed_path, ts, dry_run=dry_run)
            merged_entries = dict(failed.get("entries") or {})
            for fid, entry in (snap_failed.get("entries") or {}).items():
                merged_entries.setdefault(str(fid), entry)
            merged_alerted = list(failed.get("alerted") or [])
            seen_alerts = set(merged_alerted)
            for akey in (snap_failed.get("alerted") or []):
                if akey not in seen_alerts:
                    merged_alerted.append(akey)
                    seen_alerts.add(akey)
            failed = {
                "entries": merged_entries,
                "alerted": merged_alerted[-2000:],
                "evicted": max(int(failed.get("evicted", 0)), int(snap_failed.get("evicted", 0))),
            }
            if not dry_run:
                conn = _open_conn(self.db_path, create=True)
                try:
                    _write_state_tx(conn, cursor, delivered, failed)
                finally:
                    conn.close()
        return cursor, delivered, failed, None

    def save_state(
        self,
        *,
        cursor: dict[str, Any],
        delivered: dict[str, Any],
        failed: dict[str, Any],
        write_snapshots: bool = True,
        export_cursor: bool = True,
        export_delivered: bool = True,
        export_failed: bool = True,
    ) -> None:
        conn = _open_conn(self.db_path, create=True)
        try:
            _write_state_tx(conn, cursor, delivered, failed)
        finally:
            conn.close()
        if write_snapshots:
            if export_cursor:
                _atomic_write_json(self.cursor_path, cursor)
            if export_delivered:
                _atomic_write_json(self.delivered_path, delivered)
            if export_failed:
                _atomic_write_json(self.failed_path, failed, mode=0o600)

    def commit_cursor_only(self, cursor: dict[str, Any], *, write_snapshot: bool = True) -> None:
        conn = _open_conn(self.db_path, create=True)
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "INSERT INTO meta(key, value_json) VALUES('cursor', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json",
                    (json.dumps(cursor),),
                )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()
        if write_snapshot:
            _atomic_write_json(self.cursor_path, cursor)

    def register_waiter(
        self,
        *,
        waiter_id: str,
        seat: str,
        pid: int,
        topic: str,
        match_refs: dict[str, list[str]],
        expires_at: float,
        now_ts: float | None = None,
        min_event_ts: float | None = None,
        min_file: str | None = None,
        min_line: int | None = None,
        min_lines: dict[str, Any] | None = None,
        min_ts_exclusive: bool = False,
        pid_start_ticks: int | None = None,
    ) -> None:
        now = time.time() if now_ts is None else float(now_ts)
        # Default lower bound to floor(now) so RFC3339 timestamps truncated to whole
        # seconds match events published right after registration, while rejecting older
        # backlog/retry events.
        eff_min_ts = float(int(now)) if min_event_ts is None else float(min_event_ts)
        min_lines_json = json.dumps(min_lines) if min_lines is not None else None
        eff_start_ticks = _pid_start_ticks(pid) if pid_start_ticks is None else int(pid_start_ticks)
        conn = _open_conn(self.db_path, create=True)
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute("DELETE FROM waiters WHERE expires_at <= ?", (now,))
                conn.execute(
                    "INSERT INTO waiters(waiter_id, seat, pid, topic, match_refs_json, expires_at, "
                    "claimed_event_key, created_at, min_event_ts, min_file, min_line, min_lines_json, "
                    "min_ts_exclusive, pid_start_ticks) "
                    "VALUES(?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(waiter_id) DO UPDATE SET "
                    "seat=excluded.seat, pid=excluded.pid, topic=excluded.topic, "
                    "match_refs_json=excluded.match_refs_json, expires_at=excluded.expires_at, "
                    "claimed_event_key=NULL, min_event_ts=excluded.min_event_ts, "
                    "min_file=excluded.min_file, min_line=excluded.min_line, "
                    "min_lines_json=excluded.min_lines_json, "
                    "min_ts_exclusive=excluded.min_ts_exclusive, "
                    "pid_start_ticks=excluded.pid_start_ticks",
                    (
                        str(waiter_id),
                        str(seat),
                        int(pid),
                        str(topic or "*"),
                        json.dumps(match_refs or {}),
                        float(expires_at),
                        now,
                        eff_min_ts,
                        str(min_file) if min_file is not None else None,
                        int(min_line) if min_line is not None else None,
                        min_lines_json,
                        1 if min_ts_exclusive else 0,
                        eff_start_ticks,
                    ),
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    def unregister_waiter(self, waiter_id: str) -> None:
        if not self.db_path.is_file():
            return
        conn = _open_conn(self.db_path, create=True)
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute(
                    "DELETE FROM waiters WHERE waiter_id = ? AND claimed_event_key IS NULL",
                    (str(waiter_id),),
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    def delete_waiter(self, waiter_id: str) -> None:
        """Unconditionally remove a waiter row (even if claimed), e.g. on stdout BrokenPipeError."""
        if not self.db_path.is_file():
            return
        conn = _open_conn(self.db_path, create=True)
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute("DELETE FROM waiters WHERE waiter_id = ?", (str(waiter_id),))
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    def claim_waiter_match(
        self,
        waiter_id: str,
        event_key: str,
        *,
        seat: str | None = None,
        pid: int | None = None,
        topic: str = "*",
        match_refs: dict[str, list[str]] | None = None,
        now_ts: float | None = None,
        grace_seconds: float = 3600.0,
    ) -> None:
        if not self.db_path.is_file() and seat is None:
            return
        now = time.time() if now_ts is None else float(now_ts)
        exp = now + max(1.0, float(grace_seconds))
        conn = _open_conn(self.db_path, create=True)
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cur = conn.execute(
                    "UPDATE waiters SET claimed_event_key = ?, expires_at = ? WHERE waiter_id = ?",
                    (str(event_key), exp, str(waiter_id)),
                )
                if cur.rowcount == 0 and seat is not None:
                    conn.execute(
                        "INSERT INTO waiters(waiter_id, seat, pid, topic, match_refs_json, expires_at, "
                        "claimed_event_key, created_at, min_event_ts, min_file, min_line) "
                        "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)",
                        (
                            str(waiter_id),
                            str(seat),
                            int(pid if pid is not None else os.getpid()),
                            str(topic or "*"),
                            json.dumps(match_refs or {}),
                            exp,
                            str(event_key),
                            now,
                            float(int(now)),
                        ),
                    )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    def find_matching_waiter(
        self,
        seat: str,
        event: dict[str, Any],
        *,
        now_ts: float | None = None,
        read_only: bool = False,
    ) -> dict[str, Any] | None:
        if not self.db_path.is_file():
            return None
        now = time.time() if now_ts is None else float(now_ts)
        event_key = str(event.get("idempotency_key") or "")
        conn: sqlite3.Connection | None = None
        used_immutable = read_only and ("immutable=1" in _ro_uri(self.db_path))
        try:
            try:
                conn = _open_conn(self.db_path, create=not read_only, allow_immutable=used_immutable)
            except sqlite3.DatabaseError:
                if not used_immutable:
                    return None
                conn = _open_conn(self.db_path, create=False, allow_immutable=False)
            has_table = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='waiters'"
            ).fetchone()
            if not has_table:
                return None
            if not read_only:
                conn.execute("DELETE FROM waiters WHERE expires_at <= ?", (now,))
            cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(waiters)").fetchall()}
            has_bounds = {"min_event_ts", "min_file", "min_line"}.issubset(cols)
            has_min_lines = "min_lines_json" in cols
            has_exclusive = "min_ts_exclusive" in cols
            has_start_ticks = "pid_start_ticks" in cols
            sel_cols = ", ".join([
                "waiter_id", "seat", "pid", "topic", "match_refs_json",
                "expires_at", "claimed_event_key",
                *[
                    c for c in (
                        "min_event_ts", "min_file", "min_line",
                        "min_lines_json", "min_ts_exclusive", "pid_start_ticks",
                    )
                    if c in cols
                ],
            ])
            # First check claimed waiters for this exact event key (survives fast waiter exit).
            if event_key:
                claimed_row = conn.execute(
                    f"SELECT {sel_cols} FROM waiters "
                    "WHERE seat = ? AND claimed_event_key = ? AND expires_at > ? LIMIT 1",
                    (str(seat), event_key, now),
                ).fetchone()
                if claimed_row is not None:
                    return dict(claimed_row)
            rows = conn.execute(
                f"SELECT {sel_cols} FROM waiters "
                "WHERE seat = ? AND claimed_event_key IS NULL AND expires_at > ? "
                "ORDER BY created_at DESC",
                (str(seat), now),
            ).fetchall()
            dead_ids: list[str] = []
            matched: dict[str, Any] | None = None
            ev_file = str(event.get("_source_file") or "")
            ev_line = event.get("_source_line")
            ev_ts_epoch: float | None = None
            raw_ev_ts = event.get("ts")
            if raw_ev_ts:
                try:
                    import chase
                    parsed_dt = chase.parse_ts(raw_ev_ts)
                    if parsed_dt is not None:
                        ev_ts_epoch = parsed_dt.timestamp()
                except Exception:
                    ev_ts_epoch = None
            for row in rows:
                pid = int(row["pid"])
                row_start_ticks = row["pid_start_ticks"] if has_start_ticks else None
                if row_start_ticks is not None:
                    alive = _pid_alive(pid, expected_start_ticks=int(row_start_ticks))
                else:
                    alive = _pid_alive(pid)
                if not alive:
                    dead_ids.append(str(row["waiter_id"]))
                    continue
                try:
                    match_refs = json.loads(row["match_refs_json"])
                except json.JSONDecodeError:
                    dead_ids.append(str(row["waiter_id"]))
                    continue
                if not event_matches_waiter(event, str(row["topic"]), match_refs):
                    continue
                if has_bounds:
                    w_min_lines: dict[str, Any] | None = None
                    if has_min_lines and row["min_lines_json"]:
                        try:
                            parsed_ml = json.loads(row["min_lines_json"])
                            if isinstance(parsed_ml, dict):
                                w_min_lines = parsed_ml
                        except json.JSONDecodeError:
                            w_min_lines = None
                    w_file = row["min_file"]
                    w_line = row["min_line"]
                    w_min_ts = row["min_event_ts"]
                    w_excl = bool(row["min_ts_exclusive"]) if has_exclusive else False
                    if w_min_lines is not None and ev_file and isinstance(ev_line, int):
                        sealed_before = w_min_lines.get("_sealed_before")
                        if isinstance(sealed_before, str) and ev_file < sealed_before:
                            continue
                        if ev_file in w_min_lines and ev_file != "_sealed_before" and ev_line <= int(w_min_lines[ev_file]):
                            continue
                    elif w_file and w_line is not None and ev_file and isinstance(ev_line, int):
                        if (ev_file, ev_line) <= (str(w_file), int(w_line)):
                            continue
                    elif w_min_ts is not None:
                        if ev_ts_epoch is None:
                            continue
                        if w_excl and ev_ts_epoch <= float(w_min_ts):
                            continue
                        if not w_excl and ev_ts_epoch < float(w_min_ts):
                            continue
                if matched is None:
                    matched = dict(row)
            if dead_ids and not read_only:
                conn.executemany("DELETE FROM waiters WHERE waiter_id = ?", [(wid,) for wid in dead_ids])
            return matched
        except sqlite3.Error:
            return None
        finally:
            if conn is not None:
                conn.close()

    def record_pane_affinity(
        self,
        corr_key: str,
        seat: str,
        herdr_session: str,
        pane_id: str,
        *,
        now_ts: float | None = None,
        ttl_seconds: float = 7 * 86400,
    ) -> None:
        now = time.time() if now_ts is None else float(now_ts)
        conn = _open_conn(self.db_path, create=True)
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                conn.execute("DELETE FROM pane_affinity WHERE expires_at <= ?", (now,))
                conn.execute(
                    "INSERT INTO pane_affinity(corr_key, seat, herdr_session, pane_id, updated_at, expires_at) "
                    "VALUES(?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(corr_key, seat) DO UPDATE SET "
                    "herdr_session=excluded.herdr_session, pane_id=excluded.pane_id, "
                    "updated_at=excluded.updated_at, expires_at=excluded.expires_at",
                    (str(corr_key), str(seat), str(herdr_session), str(pane_id), now, now + float(ttl_seconds)),
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()

    def lookup_pane_affinity(
        self,
        corr_keys: list[str],
        seat: str,
        *,
        now_ts: float | None = None,
    ) -> tuple[str, str] | None:
        if not corr_keys or not self.db_path.is_file():
            return None
        now = time.time() if now_ts is None else float(now_ts)
        conn: sqlite3.Connection | None = None
        used_immutable = "immutable=1" in _ro_uri(self.db_path)
        try:
            try:
                conn = _open_conn(self.db_path, create=False, allow_immutable=used_immutable)
            except sqlite3.DatabaseError:
                if not used_immutable:
                    return None
                conn = _open_conn(self.db_path, create=False, allow_immutable=False)
            has_table = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pane_affinity'"
            ).fetchone()
            if not has_table:
                return None
            placeholders = ",".join("?" for _ in corr_keys)
            row = conn.execute(
                f"SELECT herdr_session, pane_id FROM pane_affinity "
                f"WHERE seat = ? AND expires_at > ? AND corr_key IN ({placeholders}) "
                f"ORDER BY updated_at DESC LIMIT 1",
                [str(seat), now, *[str(k) for k in corr_keys]],
            ).fetchone()
            if row is None:
                return None
            return str(row["herdr_session"]), str(row["pane_id"])
        except sqlite3.Error:
            return None
        finally:
            if conn is not None:
                conn.close()
