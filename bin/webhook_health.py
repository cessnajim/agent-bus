#!/usr/bin/env python3
"""Independent Grok Bot webhook liveness check.

Why this exists:
  bin/bus_router.py intentionally suppresses alert.router_delivery_failed for
  Grok Bot and seats relayed through Grok Bot's webhook to avoid infinite alert
  loops. If that webhook dies, 15 seats can go silently dark.

This read-only check runs outside bus_router.py's alert loop:
  1. Inspects state/router/failed.json for queued/failed deliveries targeting
     Grok Bot, any seat relayed through Grok Bot's webhook, or any webhook
     adapter failure.
  2. Optionally (--probe) performs a lightweight HTTP reachability check against
     the configured Grok Bot webhook URL (never printing secrets, tokens, or
     query strings).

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
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402

DEFAULT_CONFIG = Path.home() / ".config" / "agent-bus" / "router.json"


def _sanitize_url(url: str) -> str:
    """Return scheme://host[:port]/path without query string, fragment, or userinfo."""
    try:
        p = urllib.parse.urlsplit(url)
        host = p.hostname or ""
        port = f":{p.port}" if p.port else ""
        return f"{p.scheme}://{host}{port}{p.path}"
    except Exception:
        return "<invalid-url>"


def _load_json(path: Path) -> tuple[Any, str | None]:
    if not path.exists():
        return None, None
    try:
        return json.loads(path.read_text(encoding="utf-8")), None
    except (OSError, json.JSONDecodeError) as exc:
        return None, f"{path.name}: {exc}"


def _seat_uses_grok_webhook(seat: str, config: dict[str, Any] | None) -> bool:
    if seat == "Grok Bot":
        return True
    if not isinstance(config, dict):
        return False
    seats = config.get("seats") or {}
    cfg = seats.get(seat)
    if not isinstance(cfg, dict):
        return False
    if cfg.get("relay_via") == "Grok Bot":
        return True
    if cfg.get("adapter") == "webhook":
        return True
    for ad in cfg.get("adapters") or []:
        if isinstance(ad, dict) and ad.get("adapter") == "webhook":
            return True
    return False


def _resolve_grok_webhook_url(config: dict[str, Any] | None, explicit_url: str | None = None) -> tuple[str | None, str | None]:
    """Return (url, error_if_missing) without leaking secrets."""
    if explicit_url:
        return explicit_url.strip(), None
    if not isinstance(config, dict):
        return None, "router config not found or unreadable"
    seats = config.get("seats") or {}
    gb = seats.get("Grok Bot")
    if not isinstance(gb, dict):
        return None, "Grok Bot seat not configured in router.json"
    candidates = [gb] + [a for a in (gb.get("adapters") or []) if isinstance(a, dict)]
    for c in candidates:
        if c.get("adapter") == "webhook" or c.get("url") or c.get("url_env"):
            if c.get("url"):
                return str(c["url"]).strip(), None
            env_name = c.get("url_env")
            if env_name:
                val = os.environ.get(str(env_name), "").strip()
                if val:
                    return val, None
                return None, f"env var {env_name} is not set"
    return None, "no webhook url/url_env configured for Grok Bot"


def inspect_failed_queue(failed_data: Any, config: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Return Grok Bot / webhook failure entries from state/router/failed.json."""
    if not isinstance(failed_data, dict):
        return []
    items = failed_data.get("items")
    if not isinstance(items, dict):
        # Also tolerate a flat dict mapping key -> entry
        items = {k: v for k, v in failed_data.items() if isinstance(v, dict)}
    hits: list[dict[str, Any]] = []
    for key, entry in items.items():
        if not isinstance(entry, dict):
            continue
        seat = str(entry.get("seat") or "")
        adapter = str(entry.get("adapter") or "")
        if adapter == "webhook" or _seat_uses_grok_webhook(seat, config):
            hits.append({
                "key": key,
                "seat": seat or "<unknown>",
                "adapter": adapter or "webhook",
                "status": entry.get("status") or "error",
                "attempts": entry.get("attempts", 1),
                "last_error": str(entry.get("last_error") or entry.get("detail") or "")[:200],
                "next_retry_at": entry.get("next_retry_at"),
            })
    return hits


def probe_webhook(url: str, timeout: float = 5.0, opener=None) -> dict[str, Any]:
    """Lightweight reachability probe. Accepts 2xx/3xx/401/403/405 as reachable
    (webhook endpoints commonly reject unauthenticated HEAD/GET with 401/403/405).
    Treats 404, 5xx, timeouts, and connection errors as unreachable.
    """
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
        # 401/403/405 means the webhook listener is up and rejecting unauthenticated/HEAD requests
        if code in (401, 403, 405):
            return {"ok": True, "status_code": code, "url": safe, "detail": f"reachable (HTTP {code})"}
        return {"ok": False, "status_code": code, "url": safe, "detail": f"HTTP {code}"}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "status_code": None, "url": safe, "detail": str(exc)[:200]}


def check_health(
    *,
    failed_path: Path,
    config_path: Path | None = None,
    do_probe: bool = False,
    probe_url: str | None = None,
    probe_timeout: float = 5.0,
    opener=None,
) -> dict[str, Any]:
    config, cfg_err = _load_json(config_path) if config_path else (None, None)
    failed_data, failed_err = _load_json(failed_path)

    errors: list[str] = []
    if failed_err:
        errors.append(failed_err)
    if cfg_err and config_path and config_path.exists():
        errors.append(cfg_err)

    webhook_failures = inspect_failed_queue(failed_data, config)

    probe_result: dict[str, Any] | None = None
    if do_probe:
        url, url_err = _resolve_grok_webhook_url(config, explicit_url=probe_url)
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
    ap.add_argument("--probe", action="store_true", help="Also run an HTTP reachability probe against the Grok Bot webhook")
    ap.add_argument("--probe-url", help="Explicit webhook URL to probe (overrides router.json)")
    ap.add_argument("--probe-timeout", type=float, default=5.0)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    failed_path = Path(args.failed_path) if args.failed_path else (chase.bus_root() / "state" / "router" / "failed.json")
    config_path = Path(args.config).expanduser() if args.config else None

    try:
        rep = check_health(
            failed_path=failed_path,
            config_path=config_path,
            do_probe=args.probe,
            probe_url=args.probe_url,
            probe_timeout=args.probe_timeout,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"webhook_health error: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(rep, indent=2))
        return 0 if rep["ok"] else 2

    if rep["ok"]:
        return 0

    print(f"WEBHOOK HEALTH ALERT: {len(rep['webhook_failures'])} failed/queued Grok Bot webhook deliveries")
    for err in rep["errors"]:
        print(f"- parse error: {err}")
    for f in rep["webhook_failures"]:
        print(f"- seat={f['seat']} adapter={f['adapter']} attempts={f['attempts']} status={f['status']}: {f['last_error']}")
    if rep["probe"] and not rep["probe"]["ok"]:
        print(f"- probe failed ({rep['probe'].get('url') or 'no-url'}): {rep['probe'].get('detail')}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
