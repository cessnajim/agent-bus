#!/usr/bin/env python3
"""Sync, report, triage, and list PointCloudCraft bug reports on the agent-bus.

Subcommands:
  sync    Pull new/bumped reports from S3 (bugs/pcc/index.json) -> local archive + pcc.bug_reported (dry-run unless --go).
  report  File a redacted internal-agent bug report directly on the bus.
  triage  Update bug status (triaged|in_progress|fixed|duplicate|wontfix) with optional PR/issue/work_id links.
  list    Show bugs from state/pcc_bugs.json sorted by severity, occurrences, and recency.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Protocol

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402
import publish  # noqa: E402

SCHEMA_VERSION = "pcc.bug_report.v1"
DEFAULT_BUCKET = "nil-corridor-396608804448"
DEFAULT_INDEX_KEY = "bugs/pcc/index.json"
DEFAULT_REGION = "us-east-2"
SEVERITIES = ("blocker", "high", "medium", "low")
SEVERITY_RANK = {s: idx for idx, s in enumerate(SEVERITIES)}
COMPONENTS = (
    "cli",
    "mcp",
    "native_extract",
    "viewer",
    "dxf",
    "las_laz",
    "tzf",
    "x9",
    "qa",
    "license",
    "adapt",
    "batch",
    "other",
)
STATUSES = ("new", "triaged", "in_progress", "fixed", "duplicate", "wontfix")
OPEN_STATUSES = ("new", "triaged", "in_progress")
SOURCES = ("external_mcp", "external_cli", "internal_agent", "desktop_ui")

_SECRET_RE = re.compile(
    r"(?i:\bBearer\s+[A-Za-z0-9._~+/-]+=*)"
    r"|\bnilc_[A-Za-z0-9._-]+"
    r"|\bgh[po]_[A-Za-z0-9._-]+"
    r"|\bgithub_pat_[A-Za-z0-9._-]+"
    r"|\bsk_(?:live|test)_[A-Za-z0-9._-]+"
    r"|\bAKIA[A-Z0-9]{16}\b"
    r"|(?i:\b(?:api_key|apikey|token|access_token|secret)=[A-Za-z0-9._-]+)"
    r"|(?<![A-Za-z0-9])[0-9a-fA-F]{64}(?![A-Za-z0-9])"
)
_FULL_PATH_RE = re.compile(
    r"(?:(?<=^)|(?<=[\s\"'`(\[<=:,]))(?:"
    r"(?i:file://[^\s\"'`<>|;,)\]]+)"
    r"|~/[^\s\"'`<>|;,)\]]+"
    r"|/(?!(?:api/corridor(?:/|$)))[A-Za-z0-9._-]+/[^\s\"'`<>|;,)\]]+"
    r"|[A-Za-z]:[\\/][^\s\"'`<>|;,)\]]+"
    r"|\\\\[^\s\"'`<>|;,)\]]+"
    r")"
    r"(?: (?!(?:(?i:https?://|file://)|~/|[/\\]|[A-Za-z]:[\\/]))[^\s\"'`<>|;,)\]]*[/\\][^\s\"'`<>|;,)\]]+)*"
)
_DATA_EXT_RE = re.compile(
    r"(?i:(?:^|(?<=[\s\"'`(\[<=:,]))[^\s\"'`<>|;,)\]]+\.(?:las|laz|copc|ply|e57|tzf|dxf|dwg|tif|tiff|dzt|dt1|rd3|xyz|csv|nilm|onnx|json))(?=[\s\"'`<>|;,)\].:]|$)"
)
_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")


class ObjectReader(Protocol):
    def get_bytes(self, key: str) -> bytes | None: ...


class S3ObjectReader:
    def __init__(self, bucket: str, region: str = DEFAULT_REGION, client: Any = None) -> None:
        if client is None:
            import boto3

            client = boto3.client("s3", region_name=region)
        self.bucket = bucket
        self.client = client

    def get_bytes(self, key: str) -> bytes | None:
        from botocore.exceptions import ClientError

        try:
            resp = self.client.get_object(Bucket=self.bucket, Key=key)
            return bytes(resp["Body"].read())
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if code in ("NoSuchKey", "404", "NotFound") or status == 404:
                return None
            raise


def redact_text(text: str) -> tuple[str, bool, bool]:
    paths_hit = bool(_FULL_PATH_RE.search(text) or _DATA_EXT_RE.search(text))
    secrets_hit = bool(_SECRET_RE.search(text) or _EMAIL_RE.search(text))
    cleaned = _SECRET_RE.sub("<REDACTED_SECRET>", text)
    cleaned = _FULL_PATH_RE.sub(
        lambda m: "<PATH>" + (m.group(0)[-1] if m.group(0).endswith((".", ":")) else ""),
        cleaned,
    )
    cleaned = _DATA_EXT_RE.sub(
        lambda m: m.group(0)
        if m.group(0).startswith(("http://", "https://")) or m.group(0) == "<PATH>"
        else "<PATH>",
        cleaned,
    )
    cleaned = _EMAIL_RE.sub("<REDACTED_EMAIL>", cleaned)
    return cleaned, paths_hit, secrets_hit


def compute_fingerprint(component: str, title: str, command_or_tool: str | None) -> str:
    norm_title = " ".join(title.split()).lower()
    norm_cmd = " ".join((command_or_tool or "").split()).lower()
    raw = f"{component}|{norm_title}|{norm_cmd}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def bus_root() -> Path:
    return chase.bus_root()


def state_path(root: Path) -> Path:
    return root / "state" / "pcc_bugs.json"


def reports_dir(root: Path) -> Path:
    return root / "state" / "pcc_bugs" / "reports"


def bridge_state_path(root: Path) -> Path:
    return root / "state" / "pcc_bugs" / "bridge_state.json"


def _load_json(path: Path, default: dict[str, Any]) -> dict[str, Any]:
    if not path.is_file():
        return dict(default)
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else dict(default)
    except (OSError, json.JSONDecodeError):
        return dict(default)


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _publish_event(
    root: Path,
    *,
    actor: str,
    key: str,
    refs: dict[str, Any],
    note: str = "",
) -> dict[str, Any]:
    clean_refs = {k: v for k, v in refs.items() if v is not None and v != ""}
    try:
        return publish.publish_event(
            topic="pcc.bug_reported",
            actor=actor,
            key=key,
            refs=clean_refs,
            note=note[:400] if note else "",
            root=root,
        )
    except publish.PublishError as exc:
        raise RuntimeError(f"publish.py failed ({exc.exit_code}): {str(exc)[:400]}") from exc


def sync_from_reader(
    reader: ObjectReader,
    root: Path,
    *,
    index_key: str = DEFAULT_INDEX_KEY,
    go: bool = False,
) -> dict[str, Any]:
    raw_idx = reader.get_bytes(index_key)
    if raw_idx is None:
        return {"ok": True, "dry_run": not go, "index_found": False, "published": [], "skipped": 0}
    idx_doc = json.loads(raw_idx.decode("utf-8"))
    bugs = idx_doc.get("bugs") if isinstance(idx_doc, dict) else []
    if not isinstance(bugs, list):
        raise ValueError("Bug index 'bugs' field must be a list")

    bstate_file = bridge_state_path(root)
    bstate = _load_json(bstate_file, {"watermarks": {}, "synced_archives": []})
    watermarks: dict[str, int] = dict(bstate.get("watermarks") or {})
    synced_archives: list[str] = [str(k) for k in (bstate.get("synced_archives") or [])]
    existing_state = _load_json(state_path(root), {})
    existing_bugs = existing_state.get("bugs") if isinstance(existing_state.get("bugs"), dict) else {}
    rdir = reports_dir(root)
    published: list[dict[str, Any]] = []
    skipped = 0

    all_entries: list[dict[str, Any]] = []
    raw_arch_keys = idx_doc.get("archive_keys") if isinstance(idx_doc.get("archive_keys"), list) else []
    new_archives: list[str] = []
    for ak in raw_arch_keys:
        arch_key = str(ak).strip()
        if not arch_key or arch_key in synced_archives:
            continue
        raw_arch = reader.get_bytes(arch_key)
        if raw_arch is None:
            continue
        arch_doc = json.loads(raw_arch.decode("utf-8"))
        if isinstance(arch_doc, dict) and isinstance(arch_doc.get("bugs"), list):
            all_entries.extend(b for b in arch_doc["bugs"] if isinstance(b, dict))
            new_archives.append(arch_key)
    all_entries.extend(b for b in bugs if isinstance(b, dict))

    for entry in all_entries:
        if not entry.get("bug_id"):
            continue
        bug_id = str(entry["bug_id"])
        occ = int(entry.get("occurrences") or 1)
        prev_occ = int(watermarks.get(bug_id) or 0)
        if prev_occ >= occ:
            skipped += 1
            continue

        is_new = prev_occ == 0
        key = f"pcc-ext-{bug_id}-new" if is_new else f"pcc-ext-{bug_id}-occ-{occ}"
        raw_source = str(entry.get("source") or "external_cli").strip().lower()
        source = raw_source if raw_source in ("external_mcp", "external_cli", "desktop_ui") else "external_cli"
        report_keys = entry.get("report_keys") if isinstance(entry.get("report_keys"), list) else []
        s3_key = str(entry.get("s3_key") or (report_keys[-1] if report_keys else "")).strip()
        local_report_path = rdir / f"{bug_id}.json"

        report_obj: dict[str, Any] | None = None
        if go and s3_key:
            raw_rep = reader.get_bytes(s3_key)
            if raw_rep is not None:
                parsed = json.loads(raw_rep.decode("utf-8"))
                if isinstance(parsed, dict):
                    report_obj = parsed
                    _atomic_write_json(local_report_path, report_obj)

        prev_row = existing_bugs.get(bug_id) if (not is_new and isinstance(existing_bugs.get(bug_id), dict)) else {}
        prev_status = str(prev_row.get("status") or "")
        if is_new:
            action = "reported"
            status = str(entry.get("status") or "new")
            severity = str(entry.get("severity") or "medium")
        elif prev_status == "fixed":
            action = "reopened"
            status = "new"
            severity = str(prev_row.get("severity") or entry.get("severity") or "medium")
        elif prev_status in ("wontfix", "duplicate", "in_progress", "triaged"):
            action = "bumped"
            status = prev_status
            severity = str(prev_row.get("severity") or entry.get("severity") or "medium")
        else:
            action = "bumped"
            status = str(entry.get("status") or "new")
            severity = str(entry.get("severity") or "medium")
        gh_issue = prev_row.get("github_issue") or entry.get("github_issue")

        refs: dict[str, Any] = {
            "bug_id": bug_id,
            "severity": severity,
            "component": str(entry.get("component") or "other"),
            "title": str(entry.get("title") or "")[:140],
            "status": status,
            "source": source,
            "action": action,
            "occurrences": occ,
        }
        for opt in ("fingerprint", "app_version", "reporter_agent", "receipt_sha256"):
            if entry.get(opt):
                refs[opt] = str(entry[opt])
        if s3_key:
            refs["s3_key"] = s3_key
        if gh_issue:
            refs["github_issue"] = str(gh_issue)
        if local_report_path.is_file() or (go and report_obj is not None):
            refs["report_path"] = f"state/pcc_bugs/reports/{bug_id}.json"

        note = (
            f"Synced PCC bug {bug_id} ({refs['severity']}/{refs['component']}, occ={occ}): {refs['title']}"
        )[:400]

        if go:
            res = _publish_event(root, actor="pcc-bug-bridge", key=key, refs=refs, note=note)
            watermarks[bug_id] = occ
            published.append({"bug_id": bug_id, "key": key, "status": res.get("status"), "occurrences": occ})
        else:
            published.append({"bug_id": bug_id, "key": key, "status": "dry_run", "occurrences": occ})

    if go:
        bstate["watermarks"] = watermarks
        if new_archives:
            for ak in new_archives:
                if ak not in synced_archives:
                    synced_archives.append(ak)
            bstate["synced_archives"] = synced_archives[-200:]
        bstate["updated_at"] = datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        _atomic_write_json(bstate_file, bstate)

    return {
        "ok": True,
        "dry_run": not go,
        "index_found": True,
        "published": published,
        "skipped": skipped,
    }


def cmd_sync(args: argparse.Namespace) -> int:
    root = bus_root()
    reader = S3ObjectReader(args.bucket, region=args.region)
    result = sync_from_reader(
        reader,
        root,
        index_key=args.index_key,
        go=args.go,
    )
    print(json.dumps(result, indent=2))
    return 0


def cmd_report(args: argparse.Namespace) -> int:
    root = bus_root()
    title_clean, p1, s1 = redact_text(args.title.strip())
    desc_clean, p2, s2 = redact_text(args.description.strip())
    if len(title_clean) < 5:
        raise SystemExit("title must be at least 5 characters")
    if len(desc_clean) < 10:
        raise SystemExit("description must be at least 10 characters")
    title_clean = title_clean[:140]
    desc_clean = desc_clean[:4000]

    paths_redacted = p1 or p2
    secrets_redacted = s1 or s2
    repro_clean: list[str] = []
    for raw_step in args.repro[:20]:
        st, ps, ss = redact_text(raw_step.strip())
        paths_redacted |= ps
        secrets_redacted |= ss
        if st:
            repro_clean.append(st[:400])

    cmd_clean: str | None = None
    if args.command:
        ct, pc, sc = redact_text(args.command.strip())
        paths_redacted |= pc
        secrets_redacted |= sc
        cmd_clean = ct[:128] or None

    err_clean: str | None = None
    if args.error:
        ec, pe, se = redact_text(args.error.strip())
        paths_redacted |= pe
        secrets_redacted |= se
        err_clean = ec[:2000] or None

    now = datetime.now(tz=timezone.utc)
    fingerprint = compute_fingerprint(args.component, title_clean, cmd_clean)
    created_at = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    lock_path = root / "state" / "pcc_bugs" / ".claim.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        state = _load_json(state_path(root), {})
        bugs = state.get("bugs") if isinstance(state.get("bugs"), dict) else {}
        existing_id: str | None = None
        existing_row: dict[str, Any] | None = None
        for bid, row in bugs.items():
            if (
                isinstance(row, dict)
                and row.get("source") == "internal_agent"
                and row.get("fingerprint") == fingerprint
                and row.get("status") in ("new", "triaged", "in_progress", "fixed")
            ):
                existing_id = str(bid)
                existing_row = row
                break

        if existing_id is not None and existing_row is not None:
            next_occ = int(existing_row.get("occurrences") or 1) + 1
            prev_status = str(existing_row.get("status") or "new")
            bump_status = "new" if prev_status == "fixed" else prev_status
            bump_action = "reopened" if prev_status == "fixed" else "bumped"
            bump_refs: dict[str, Any] = {
                "bug_id": existing_id,
                "severity": str(existing_row.get("severity") or args.severity),
                "component": str(existing_row.get("component") or args.component),
                "title": str(existing_row.get("title") or title_clean),
                "status": bump_status,
                "source": "internal_agent",
                "action": bump_action,
                "occurrences": next_occ,
            }
            for field in (
                "fingerprint",
                "app_version",
                "reporter_agent",
                "s3_key",
                "github_issue",
                "work_id",
                "pr",
                "receipt_sha256",
                "report_path",
            ):
                if existing_row.get(field):
                    bump_refs[field] = existing_row[field]
            res = _publish_event(
                root,
                actor="pcc-bug-bridge",
                key=f"pcc-bug-{existing_id}-occ-{next_occ}",
                refs=bump_refs,
                note=f"Duplicate report by {args.actor} for {existing_id} (occ={next_occ})"[:400],
            )
            out = {
                "ok": True,
                "bug_id": existing_id,
                "fingerprint": fingerprint,
                "deduplicated": True,
                "occurrences": next_occ,
                "publish_status": res.get("status"),
            }
            print(json.dumps(out, indent=2))
            return 0

        bug_id = f"pcc-{now.strftime('%Y%m%d')}-{secrets.token_hex(4)}"
        payload: dict[str, Any] = {
            "schema_version": SCHEMA_VERSION,
            "bug_id": bug_id,
            "fingerprint": fingerprint,
            "created_at": created_at,
            "source": "internal_agent",
            "reporter_agent": args.actor,
            "product": "pointcloudcraft",
            "app_version": args.app_version,
            "severity": args.severity,
            "component": args.component,
            "title": title_clean,
            "description": desc_clean,
            "repro_steps": repro_clean,
            "command_or_tool": cmd_clean,
            "error_message": err_clean,
            "environment": {
                "os": sys.platform,
                "pcc_version": args.app_version,
            },
            "cloud_metadata": None,
            "receipt_sha256": args.receipt_sha256,
            "contact": None,
            "redaction": {
                "paths_redacted": paths_redacted,
                "secrets_redacted": secrets_redacted,
                "raw_cloud_included": False,
            },
        }
        report_rel = f"state/pcc_bugs/reports/{bug_id}.json"
        _atomic_write_json(reports_dir(root) / f"{bug_id}.json", payload)

        refs: dict[str, Any] = {
            "bug_id": bug_id,
            "severity": args.severity,
            "component": args.component,
            "title": title_clean,
            "status": "new",
            "source": "internal_agent",
            "action": "reported",
            "fingerprint": fingerprint,
            "app_version": args.app_version,
            "reporter_agent": args.actor,
            "occurrences": 1,
            "report_path": report_rel,
        }
        if args.receipt_sha256:
            refs["receipt_sha256"] = args.receipt_sha256
        if args.hop and args.hop > 0:
            refs["hop"] = int(args.hop)
        res = _publish_event(
            root,
            actor="pcc-bug-bridge",
            key=f"pcc-bug-{bug_id}-new",
            refs=refs,
            note=f"[{args.severity}/{args.component}] (by {args.actor}) {title_clean}"[:400],
        )
    out = {
        "ok": True,
        "bug_id": bug_id,
        "fingerprint": fingerprint,
        "deduplicated": False,
        "occurrences": 1,
        "report_path": str(reports_dir(root) / f"{bug_id}.json"),
        "publish_status": res.get("status"),
    }
    print(json.dumps(out, indent=2))
    return 0


def cmd_triage(args: argparse.Namespace) -> int:
    root = bus_root()
    lock_path = root / "state" / "pcc_bugs" / ".claim.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+", encoding="utf-8") as lock_fh:
        fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        sp = state_path(root)
        state = _load_json(sp, {})
        bugs = state.get("bugs") if isinstance(state.get("bugs"), dict) else {}
        existing = bugs.get(args.bug_id)
        if not isinstance(existing, dict):
            raise SystemExit(f"unknown bug_id {args.bug_id!r} in {sp}")
        now = datetime.now(tz=timezone.utc)
        lease_expired_takeover = False
        lease_renewed = False
        requested_owner = (
            (args.lease_owner or "").strip()
            or os.environ.get("AGENT_BUS_JOB_UNIT", "").strip()
            or str(args.actor).strip()
        )
        if args.renew_lease:
            if args.status != "in_progress":
                print("error: --renew-lease requires --status in_progress", file=sys.stderr)
                return 2
            if existing.get("status") != "in_progress":
                print(
                    f"error: bug {args.bug_id!r} is status={existing.get('status')!r}, not in_progress; cannot renew lease",
                    file=sys.stderr,
                )
                return 2
        if (
            args.status == "in_progress"
            and existing.get("status") == "in_progress"
            and not args.force
        ):
            raw_exp = existing.get("lease_expires_at")
            exp_dt = chase.parse_ts(raw_exp) if raw_exp else None
            existing_owner = str(existing.get("lease_owner") or "").strip()
            if args.renew_lease and existing_owner and requested_owner == existing_owner:
                lease_renewed = True
            elif args.renew_lease and existing_owner and requested_owner != existing_owner and not (exp_dt is not None and exp_dt < now):
                print(
                    f"error: cannot renew lease on {args.bug_id!r}: owner mismatch "
                    f"(held by {existing_owner!r}, requested by {requested_owner!r})",
                    file=sys.stderr,
                )
                return 2
            elif exp_dt is not None and exp_dt < now:
                lease_expired_takeover = True
            else:
                print(
                    f"error: bug {args.bug_id!r} is already claimed (status=in_progress); pass --force to override",
                    file=sys.stderr,
                )
                return 2

        target_severity = args.severity or str(existing.get("severity") or "medium")
        if (
            not args.force
            and not lease_expired_takeover
            and not lease_renewed
            and existing.get("status") == args.status
            and existing.get("severity") == target_severity
            and (not args.pr or existing.get("pr") == args.pr)
            and (not args.github_issue or existing.get("github_issue") == args.github_issue)
            and (not args.work_id or existing.get("work_id") == args.work_id)
            and (not args.note or existing.get("note") == args.note[:400])
        ):
            print(
                json.dumps(
                    {
                        "ok": True,
                        "bug_id": args.bug_id,
                        "status": args.status,
                        "publish_status": "unchanged",
                    },
                    indent=2,
                )
            )
            return 0

        refs: dict[str, Any] = {
            "bug_id": args.bug_id,
            "severity": target_severity,
            "component": str(existing.get("component") or "other"),
            "title": str(existing.get("title") or ""),
            "status": args.status,
            "source": str(existing.get("source") or "external_cli"),
            "action": "triage_update",
            "occurrences": int(existing.get("occurrences") or 1),
            "triaged_by": args.actor,
        }
        if args.status == "in_progress":
            lease_ttl = max(1, int(args.lease_ttl))
            refs["lease_owner"] = requested_owner
            refs["lease_expires_at"] = (now + timedelta(seconds=lease_ttl)).isoformat(timespec="seconds")
        for field in ("fingerprint", "app_version", "reporter_agent", "s3_key", "receipt_sha256", "report_path"):
            if existing.get(field):
                refs[field] = existing[field]
        if args.pr:
            refs["pr"] = args.pr
        if args.github_issue:
            refs["github_issue"] = args.github_issue
        if args.work_id:
            refs["work_id"] = args.work_id

        # Use pcc-triage- prefix so legacy consumers also distinguish triage updates.
        tag = f"{args.bug_id}-{args.status}"
        if args.pr:
            tag += f"-{hashlib.sha256(args.pr.encode()).hexdigest()[:6]}"
        tag += f"-{secrets.token_hex(3)}"
        default_note = f"Triage by {args.actor}: {args.bug_id} -> {args.status}"
        if lease_renewed:
            default_note += f" (renewed lease for {requested_owner})"
        elif lease_expired_takeover:
            default_note += f" (took over expired lease from {existing.get('lease_owner') or 'unknown'})"
        note = (args.note or default_note)[:400]
        res = _publish_event(root, actor="pcc-bug-bridge", key=f"pcc-triage-{tag}", refs=refs, note=note)
    if res.get("status") != "published":
        print(
            f"error: triage publish for {args.bug_id!r} returned status={res.get('status')!r}",
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "ok": True,
                "bug_id": args.bug_id,
                "status": args.status,
                "publish_status": res.get("status"),
            },
            indent=2,
        )
    )
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    root = bus_root()
    state = _load_json(state_path(root), {})
    raw_bugs = state.get("bugs") if isinstance(state.get("bugs"), dict) else {}
    rows = [r for r in raw_bugs.values() if isinstance(r, dict)]

    if args.status == "open":
        rows = [r for r in rows if r.get("status") in OPEN_STATUSES]
    elif args.status != "all":
        rows = [r for r in rows if r.get("status") == args.status]
    if args.severity:
        rows = [r for r in rows if r.get("severity") == args.severity]
    if args.component:
        rows = [r for r in rows if r.get("component") == args.component]

    rows.sort(
        key=lambda r: (
            SEVERITY_RANK.get(str(r.get("severity") or "low"), 99),
            -int(r.get("occurrences") or 1),
            str(r.get("last_seen_at") or ""),
        )
    )

    if args.json:
        print(
            json.dumps(
                {
                    "total_count": state.get("total_count", len(raw_bugs)),
                    "open_count": state.get("open_count", 0),
                    "by_severity": state.get("by_severity", {}),
                    "by_component": state.get("by_component", {}),
                    "bugs": rows,
                },
                indent=2,
            )
        )
        return 0

    if not rows:
        print("No matching PointCloudCraft bugs.")
        return 0
    for r in rows:
        print(
            f"{r.get('bug_id')}  [{r.get('severity')}] {r.get('status')}  "
            f"{r.get('component')}  x{r.get('occurrences', 1)}  {r.get('title')}"
        )
    return 0


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="PointCloudCraft bug bridge & ledger CLI")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_sync = sub.add_parser("sync", help="Sync S3 bug index into agent-bus (dry-run by default)")
    p_sync.add_argument("--bucket", default=DEFAULT_BUCKET)
    p_sync.add_argument("--index-key", default=DEFAULT_INDEX_KEY)
    p_sync.add_argument("--region", default=DEFAULT_REGION)
    p_sync.add_argument("--go", action="store_true", help="Actually archive reports and publish bus events")
    p_sync.set_defaults(func=cmd_sync)

    p_rep = sub.add_parser("report", help="File a redacted internal-agent bug report directly on the bus")
    p_rep.add_argument("--actor", default="antigravity")
    p_rep.add_argument("--title", required=True)
    p_rep.add_argument("--description", required=True)
    p_rep.add_argument("--component", choices=COMPONENTS, default="other")
    p_rep.add_argument("--severity", choices=SEVERITIES, default="medium")
    p_rep.add_argument("--repro", action="append", default=[])
    p_rep.add_argument("--command", default="")
    p_rep.add_argument("--error", default="")
    p_rep.add_argument("--app-version", default="0.6.0")
    p_rep.add_argument("--receipt-sha256", default="")
    p_rep.add_argument("--hop", type=int, default=0, help="Router hop count (pass N+1 for follow-up bugs)")
    p_rep.set_defaults(func=cmd_report)

    p_tri = sub.add_parser("triage", help="Update bug status on the bus")
    p_tri.add_argument("bug_id")
    p_tri.add_argument("--status", choices=STATUSES, required=True)
    p_tri.add_argument("--severity", choices=SEVERITIES, default=None)
    p_tri.add_argument("--actor", default="antigravity")
    p_tri.add_argument("--pr", default="")
    p_tri.add_argument("--github-issue", default="")
    p_tri.add_argument("--work-id", default="")
    p_tri.add_argument("--note", default="")
    p_tri.add_argument("--lease-owner", default="", help="Owner identifier stored when claiming in_progress")
    p_tri.add_argument("--lease-ttl", type=int, default=1200, help="Lease TTL in seconds when claiming in_progress (default 1200)")
    p_tri.add_argument("--renew-lease", action="store_true", help="Extend an existing in_progress lease owned by the same --lease-owner")
    p_tri.add_argument("--force", action="store_true", help="Allow overriding an existing in_progress claim")
    p_tri.set_defaults(func=cmd_triage)

    p_list = sub.add_parser("list", help="List tracked PointCloudCraft bugs")
    p_list.add_argument("--status", choices=("open", "all") + STATUSES, default="open")
    p_list.add_argument("--severity", choices=SEVERITIES, default=None)
    p_list.add_argument("--component", choices=COMPONENTS, default=None)
    p_list.add_argument("--json", action="store_true")
    p_list.set_defaults(func=cmd_list)

    return ap


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
