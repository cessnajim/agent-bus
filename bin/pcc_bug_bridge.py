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
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402

SCHEMA_VERSION = "pcc.bug_report.v1"
DEFAULT_BUCKET = "nil-corridor-396608804448"
DEFAULT_INDEX_KEY = "bugs/pcc/index.json"
DEFAULT_REGION = "us-east-2"
GITHUB_REPO = "northidaholabs/pointcloudcraft"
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
)
_HOME_PATH_RE = re.compile(
    r"(?:/home/[A-Za-z0-9._-]+|/Users/[A-Za-z0-9._-]+|[A-Za-z]:[\\/][Uu]sers[\\/][A-Za-z0-9._-]+)"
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
    paths_hit = bool(_HOME_PATH_RE.search(text))
    secrets_hit = bool(_SECRET_RE.search(text) or _EMAIL_RE.search(text))
    cleaned = _SECRET_RE.sub("<REDACTED_SECRET>", text)
    cleaned = _HOME_PATH_RE.sub("<HOME>", cleaned)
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
    cmd = [
        sys.executable,
        str(root / "bin" / "publish.py"),
        "--topic",
        "pcc.bug_reported",
        "--actor",
        actor,
        "--key",
        key,
    ]
    for k, v in refs.items():
        if v is None or v == "":
            continue
        cmd.append(f"--ref={k}={v}")
    if note:
        cmd.append(f"--note={note[:400]}")
    env = dict(os.environ, AGENT_BUS_ROOT=str(root))
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=30, env=env)
    if proc.returncode != 0:
        raise RuntimeError(
            f"publish.py failed ({proc.returncode}): {(proc.stderr or proc.stdout).strip()[:400]}"
        )
    return json.loads(proc.stdout)


def _maybe_create_github_issue(entry: dict[str, Any], report: dict[str, Any] | None) -> str | None:
    title = f"[Bug]: {str(entry.get('title') or '')[:120]}"
    body_lines = [
        f"**Bug ID:** `{entry.get('bug_id')}`",
        f"**Severity:** `{entry.get('severity')}`",
        f"**Component:** `{entry.get('component')}`",
        f"**App Version:** `{entry.get('app_version') or 'unknown'}`",
        f"**Source:** `{entry.get('source')}`",
        f"**Occurrences:** `{entry.get('occurrences', 1)}`",
        "",
        "## Description",
        str((report or {}).get("description") or entry.get("title") or ""),
    ]
    if report and report.get("repro_steps"):
        body_lines.extend(["", "## Reproduction Steps"])
        for idx, step in enumerate(report["repro_steps"], 1):
            body_lines.append(f"{idx}. {step}")
    if report and report.get("error_message"):
        body_lines.extend(["", "## Error Message", "```", str(report["error_message"]), "```"])
    proc = subprocess.run(
        [
            "gh",
            "issue",
            "create",
            "-R",
            GITHUB_REPO,
            "--label",
            "bug",
            "--label",
            "agent-reported",
            "--title",
            title,
            "--body",
            "\n".join(body_lines),
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if proc.returncode != 0:
        return None
    url = (proc.stdout or "").strip().splitlines()[-1].strip() if proc.stdout.strip() else ""
    return url if url.startswith("https://") else None


def sync_from_reader(
    reader: ObjectReader,
    root: Path,
    *,
    index_key: str = DEFAULT_INDEX_KEY,
    go: bool = False,
    create_github_issue: bool = False,
    issue_creator: Any = None,
) -> dict[str, Any]:
    raw_idx = reader.get_bytes(index_key)
    if raw_idx is None:
        return {"ok": True, "dry_run": not go, "index_found": False, "published": [], "skipped": 0}
    idx_doc = json.loads(raw_idx.decode("utf-8"))
    bugs = idx_doc.get("bugs") if isinstance(idx_doc, dict) else []
    if not isinstance(bugs, list):
        raise ValueError("Bug index 'bugs' field must be a list")

    bstate_file = bridge_state_path(root)
    bstate = _load_json(bstate_file, {"watermarks": {}})
    watermarks: dict[str, int] = dict(bstate.get("watermarks") or {})
    rdir = reports_dir(root)
    published: list[dict[str, Any]] = []
    skipped = 0

    for entry in bugs:
        if not isinstance(entry, dict) or not entry.get("bug_id"):
            continue
        bug_id = str(entry["bug_id"])
        occ = int(entry.get("occurrences") or 1)
        prev_occ = int(watermarks.get(bug_id) or 0)
        if prev_occ >= occ:
            skipped += 1
            continue

        is_new = prev_occ == 0
        key = f"pcc-bug-{bug_id}-new" if is_new else f"pcc-bug-{bug_id}-occ-{occ}"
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

        gh_issue = entry.get("github_issue")
        if go and is_new and create_github_issue and not gh_issue:
            fn = issue_creator or _maybe_create_github_issue
            gh_issue = fn(entry, report_obj)

        refs: dict[str, Any] = {
            "bug_id": bug_id,
            "severity": str(entry.get("severity") or "medium"),
            "component": str(entry.get("component") or "other"),
            "title": str(entry.get("title") or "")[:140],
            "status": str(entry.get("status") or "new"),
            "source": str(entry.get("source") or "external_cli"),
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
        create_github_issue=args.create_github_issue,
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
    bug_id = f"pcc-{now.strftime('%Y%m%d')}-{secrets.token_hex(4)}"
    fingerprint = compute_fingerprint(args.component, title_clean, cmd_clean)
    created_at = now.strftime("%Y-%m-%dT%H:%M:%SZ")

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
        "fingerprint": fingerprint,
        "app_version": args.app_version,
        "reporter_agent": args.actor,
        "occurrences": 1,
        "report_path": report_rel,
    }
    if args.receipt_sha256:
        refs["receipt_sha256"] = args.receipt_sha256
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
        "report_path": str(reports_dir(root) / f"{bug_id}.json"),
        "publish_status": res.get("status"),
    }
    print(json.dumps(out, indent=2))
    return 0


def cmd_triage(args: argparse.Namespace) -> int:
    root = bus_root()
    sp = state_path(root)
    state = _load_json(sp, {})
    bugs = state.get("bugs") if isinstance(state.get("bugs"), dict) else {}
    existing = bugs.get(args.bug_id)
    if not isinstance(existing, dict):
        raise SystemExit(f"unknown bug_id {args.bug_id!r} in {sp}")

    refs: dict[str, Any] = {
        "bug_id": args.bug_id,
        "severity": args.severity or str(existing.get("severity") or "medium"),
        "component": str(existing.get("component") or "other"),
        "title": str(existing.get("title") or ""),
        "status": args.status,
        "source": str(existing.get("source") or "external_cli"),
        "occurrences": int(existing.get("occurrences") or 1),
    }
    for field in ("fingerprint", "app_version", "reporter_agent", "s3_key", "receipt_sha256", "report_path"):
        if existing.get(field):
            refs[field] = existing[field]
    if args.pr:
        refs["pr"] = args.pr
    if args.github_issue:
        refs["github_issue"] = args.github_issue
    if args.work_id:
        refs["work_id"] = args.work_id

    tag = f"{args.bug_id}-status-{args.status}"
    if args.pr:
        tag += f"-{hashlib.sha256(args.pr.encode()).hexdigest()[:6]}"
    note = (args.note or f"Triage by {args.actor}: {args.bug_id} -> {args.status}")[:400]
    res = _publish_event(root, actor="pcc-bug-bridge", key=f"pcc-bug-{tag}", refs=refs, note=note)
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
    p_sync.add_argument("--create-github-issue", action="store_true", help="Create labeled GH issues for new bugs")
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
