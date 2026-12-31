#!/usr/bin/env python3
"""Independent Grok Bot webhook liveness check.

Why this exists:
  bin/bus_router.py intentionally suppresses alert.router_delivery_failed for
  Grok Bot and seats relayed through Grok Bot's webhook to avoid infinite alert
  loops. If that webhook dies, 15 seats can go silently dark.

This read-only check runs outside bus_router.py's alert loop (and is also
called by bin/bus_watchdog.py):
  1. Inspects state/router/failed.json ("entries") for active failures
     (status in retrying/dead_letter) targeting any seat silenced by
     bus_router._uses_larry_webhook.
  2. Optionally (--probe) performs a lightweight HTTP(S) reachability check
     against the configured Grok Bot webhook URL (loading ~/.config/agent-bus/router.env
     or --env-file if present, and never printing paths, tokens, or query strings).

Exit codes:
  0 = healthy (silent unless --json)
  2 = alert (Grok Bot / webhook failures detected or probe failed)
  1 = tooling / usage error
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bus_router  # noqa: E402
import chase  # noqa: E402
import router_store  # noqa: E402

DEFAULT_CONFIG = Path.home() / ".config" / "agent-bus" / "router.json"
DEFAULT_ENV_FILE = Path.home() / ".config" / "agent-bus" / "router.env"
ACTIVE_FAILURE_STATUSES = {"retrying", "dead_letter"}
DEFAULT_DEAD_LETTER_MAX_AGE_HOURS = 48.0


def _sanitize_url(url: str) -> str:
    """Return scheme://host[:port] only (strip path, query, fragment, userinfo)."""
    try:
        p = urllib.parse.urlsplit(url)
        if p.scheme not in ("http", "https") or not p.hostname:
            return "<invalid-url>"
        port = f":{p.port}" if p.port else ""
        return f"{p.scheme}://{p.hostname}{port}"
    except Exception:
        return "<invalid-url>"


def _load_env_file(path: Path | None) -> dict[str, str]:
    out: dict[str, str] = {}
    if not path or not path.is_file():
        return out
    try:
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("export "):
                line = line[7:].strip()
            if "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k:
                out[k] = v
    except OSError:
        pass
    return out


def _load_json(path: Path) -> tuple[Any, str | None]:
    if not path.exists():
        return None, None
    try:
        return json.loads(path.read_text(encoding="utf-8")), None
    except (OSError, json.JSONDecodeError) as exc:
        return None, f"{path.name}: {type(exc).__name__}"


def _entry_adapter(entry: dict[str, Any]) -> str:
    trace = entry.get("adapter_trace")
    if isinstance(trace, list) and trace:
        last = trace[-1]
        if isinstance(last, dict) and last.get("adapter"):
            return str(last["adapter"])
    if entry.get("adapter"):
        return str(entry["adapter"])
    return "webhook"


def _resolve_grok_webhook_url(
    config: dict[str, Any] | None,
    explicit_url: str | None = None,
    env: dict[str, str] | None = None,
) -> tuple[str | None, str | None]:
    """Return (url, error_if_missing) without leaking secrets."""
    lookup = dict(env or {})
    lookup.update(os.environ)
    if explicit_url:
        u = explicit_url.strip()
        p = urllib.parse.urlsplit(u)
        if p.scheme not in ("http", "https") or not p.hostname:
            return None, "probe URL must use http or https with a valid host"
        return u, None
    if not isinstance(config, dict):
        return None, "router config not found or unreadable"
    seats = config.get("seats") or {}
    gb = seats.get("Grok Bot")
    if not isinstance(gb, dict):
        return None, "Grok Bot seat not configured in router.json"
    for name, ad_cfg in bus_router.adapter_chain(bus_router._effective_config(gb, config)):
        if name != "webhook":
            continue
        if ad_cfg.get("url"):
            u = str(ad_cfg["url"]).strip()
            p = urllib.parse.urlsplit(u)
            if p.scheme not in ("http", "https") or not p.hostname:
                return None, "configured webhook URL must use http or https"
            return u, None
        env_name = ad_cfg.get("url_env")
        if env_name:
            val = lookup.get(str(env_name), "").strip()
            if val:
                p = urllib.parse.urlsplit(val)
                if p.scheme not in ("http", "https") or not p.hostname:
                    return None, f"env var {env_name} is not a valid http/https URL"
                return val, None
            return None, f"env var {env_name} is not set"
    return None, "no webhook url/url_env configured for Grok Bot"


def _entry_epoch(entry: dict[str, Any]) -> float | None:
    for field in ("updated_at", "last_attempt_at", "first_failed_at"):
        val = entry.get(field)
        if isinstance(val, (int, float)):
            return float(val)
        if isinstance(val, str) and val.strip():
            dt = chase.parse_ts(val.strip())
            if dt is not None:
                return dt.timestamp()
    return None


def inspect_failed_queue(
    failed_data: Any,
    config: dict[str, Any] | None,
    *,
    now_epoch: float | None = None,
    dead_letter_max_age_hours: float = DEFAULT_DEAD_LETTER_MAX_AGE_HOURS,
) -> list[dict[str, Any]]:
    """Return active Grok Bot / relayed-webhook failures from state/router/failed.json.

    Excludes rate-limited deferrals (alert_status == "rate_deferred", or attempts == 0
    with no adapter_trace) and dead_letter entries older than dead_letter_max_age_hours
    so old resolved outages do not alert forever.
    """
    if not isinstance(failed_data, dict):
        return []
    entries = failed_data.get("entries")
    if not isinstance(entries, dict):
        return []
    cfg = config if isinstance(config, dict) else {}
    seats_cfg = cfg.get("seats") or {}
    now_ts = time.time() if now_epoch is None else float(now_epoch)
    max_age_sec = max(0.0, float(dead_letter_max_age_hours)) * 3600.0
    hits: list[dict[str, Any]] = []
    for key, entry in entries.items():
        if not isinstance(entry, dict):
            continue
        status = str(entry.get("status") or "").strip().lower()
        if status not in ACTIVE_FAILURE_STATUSES:
            continue
        # Rate-limited wakes are healthy deferrals, not webhook failures
        if str(entry.get("alert_status") or "").strip().lower() in ("rate_deferred", "waiter_deferred"):
            continue
        attempts = entry.get("attempts", 0)
        trace = entry.get("adapter_trace")
        if status == "retrying" and attempts == 0 and not trace:
            continue
        # Bound dead_letter alerting window so historical dead letters don't alert forever
        if status == "dead_letter" and max_age_sec > 0:
            ts_val = _entry_epoch(entry)
            if ts_val is not None and (now_ts - ts_val) > max_age_sec:
                continue
        seat = str(entry.get("seat") or "")
        seat_cfg = seats_cfg.get(seat) if isinstance(seats_cfg, dict) else None
        if bus_router._uses_larry_webhook(seat, seat_cfg, cfg):
            hits.append({
                "key": key,
                "seat": seat or "<unknown>",
                "adapter": _entry_adapter(entry),
                "status": status,
                "attempts": attempts,
                "last_error": str(entry.get("last_detail") or entry.get("last_error") or entry.get("detail") or "")[:200],
                "next_retry_at": entry.get("next_retry_at"),
            })
    return hits


def probe_webhook(url: str, timeout: float = 5.0, opener=None) -> dict[str, Any]:
    """Lightweight HTTP(S) reachability probe. Accepts 2xx/3xx/401/403/405 as reachable.
    Never prints URL paths, tokens, query params, or raw exception strings containing URLs.
    """
    p = urllib.parse.urlsplit(url)
    if p.scheme not in ("http", "https") or not p.hostname:
        return {"ok": False, "status_code": None, "url": "<invalid-url>", "detail": "unsupported URL scheme"}
    safe = _sanitize_url(url)
    req = urllib.request.Request(url, method="HEAD", headers={"User-Agent": "agent-bus-webhook-health/1"})
    open_fn = opener or urllib.request.urlopen
    try:
        with open_fn(req, timeout=timeout) as resp:
            code = getattr(resp, "status", None) or resp.getcode()
            ok = 200 <= int(code) < 400
            return {"ok": ok, "status_code": int(code), "url": safe, "detail": "reachable" if ok else f"HTTP {code}"}
    except urllib.error.HTTPError as exc:
        code = int(exc.code)
        if code in (401, 403, 405):
            return {"ok": True, "status_code": code, "url": safe, "detail": f"reachable (HTTP {code})"}
        return {"ok": False, "status_code": code, "url": safe, "detail": f"HTTP {code}"}
    except urllib.error.URLError as exc:
        reason = type(exc.reason).__name__ if exc.reason is not None else "URLError"
        return {"ok": False, "status_code": None, "url": safe, "detail": f"connection failed ({reason})"}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "status_code": None, "url": safe, "detail": f"probe error ({type(exc).__name__})"}


def check_health(
    *,
    failed_path: Path,
    config_path: Path | None = None,
    env_file: Path | None = None,
    do_probe: bool = False,
    probe_url: str | None = None,
    probe_timeout: float = 5.0,
    opener=None,
    now_epoch: float | None = None,
    dead_letter_max_age_hours: float = DEFAULT_DEAD_LETTER_MAX_AGE_HOURS,
) -> dict[str, Any]:
    config, cfg_err = _load_json(config_path) if config_path else (None, None)
    sibling_db = failed_path.parent / router_store.DB_FILENAME
    if sibling_db.is_file():
        failed_data, failed_err = router_store.load_failed_snapshot(sibling_db)
    else:
        failed_data, failed_err = _load_json(failed_path)

    errors: list[str] = []
    if failed_err:
        errors.append(failed_err)
    elif failed_data is not None and (not isinstance(failed_data, dict) or not isinstance(failed_data.get("entries"), dict)):
        errors.append(f"{failed_path.name}: missing entries dict")
    if cfg_err and config_path and config_path.exists():
        errors.append(cfg_err)

    webhook_failures = inspect_failed_queue(failed_data, config, now_epoch=now_epoch, dead_letter_max_age_hours=dead_letter_max_age_hours)

    probe_result: dict[str, Any] | None = None
    if do_probe:
        file_env = _load_env_file(env_file)
        url, url_err = _resolve_grok_webhook_url(config, explicit_url=probe_url, env=file_env)
        if url_err:
            probe_result = {"ok": False, "status_code": None, "url": None, "detail": url_err}
        else:
            probe_result = probe_webhook(url, timeout=probe_timeout, opener=opener)

    ok = (not errors) and (not webhook_failures) and (probe_result is None or bool(probe_result.get("ok")))
    return {
        "ok": ok,
        "failed_path": str(failed_path),
        "webhook_failures": webhook_failures,
        "probe": probe_result,
        "errors": errors,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Independent Grok Bot webhook liveness check")
    ap.add_argument("--failed-path", help="Path to state/router/failed.json")
    ap.add_argument("--config", default=str(DEFAULT_CONFIG), help="Path to router.json")
    ap.add_argument("--env-file", default=str(DEFAULT_ENV_FILE), help="Optional router.env file for --probe")
    ap.add_argument("--probe", action="store_true", help="Also run an HTTP reachability probe against the Grok Bot webhook")
    ap.add_argument("--probe-url", help="Explicit http/https webhook URL to probe (overrides router.json)")
    ap.add_argument("--probe-timeout", type=float, default=5.0)
    ap.add_argument("--dead-letter-max-age-hours", type=float, default=DEFAULT_DEAD_LETTER_MAX_AGE_HOURS, help="ignore dead_letter entries older than N hours (default 48)")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    failed_path = Path(args.failed_path) if args.failed_path else (chase.bus_root() / "state" / "router" / "failed.json")
    config_path = Path(args.config).expanduser() if args.config else None
    env_file = Path(args.env_file).expanduser() if args.env_file else None

    try:
        rep = check_health(
            failed_path=failed_path,
            config_path=config_path,
            env_file=env_file,
            do_probe=args.probe,
            probe_url=args.probe_url,
            probe_timeout=args.probe_timeout,
            dead_letter_max_age_hours=args.dead_letter_max_age_hours,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"webhook_health error: {type(exc).__name__}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(rep, indent=2))
        return 0 if rep["ok"] else 2

    if rep["ok"]:
        return 0

    print(f"WEBHOOK HEALTH ALERT: {len(rep['webhook_failures'])} active Grok Bot webhook failures")
    for err in rep["errors"]:
        print(f"- parse error: {err}")
    for f in rep["webhook_failures"]:
        print(f"- seat={f['seat']} adapter={f['adapter']} attempts={f['attempts']} status={f['status']}: {f['last_error']}")
    if rep["probe"] and not rep["probe"]["ok"]:
        print(f"- probe failed ({rep['probe'].get('url') or 'no-url'}): {rep['probe'].get('detail')}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
