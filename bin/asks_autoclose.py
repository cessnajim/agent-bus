#!/usr/bin/env python3
"""Auto-close jim-asks rows when the bus shows the PR merged or the site deployed.

Jim 2026-12-17 ("Let's do it"): completed items like latah-dispatch #13 should close
themselves in the jim-asks queue instead of drifting onto Jim's cards.

  python3 bin/asks_autoclose.py --queue /workspace/jim-asks/queue.jsonl            # dry run (default)
  python3 bin/asks_autoclose.py --queue /workspace/jim-asks/queue.jsonl --apply    # append closing rows
  python3 bin/asks_autoclose.py --queue Q --events-dir DIR                          # bus events copied elsewhere

Outcomes read from the bus (events/*.jsonl):
  - site.deployed (a deploy is from a merged commit)
  - work.done with refs.outcome=done (proof of a merge or commit)
  - any event whose refs.merged is true
A row matches an outcome when
  (a) the outcome names the ask: refs.ask_id / refs.jim_ask_id / refs.ask_key == row id or key, or
  (b) same repo AND same PR number. PR numbers come from github.com/<owner>/<repo>/pull/<n>,
      'PR #n', '#n' next to a repo name, and 'pr<n>' in ids/keys. Repo names come from the
      same places plus refs.repo. A PR number with no repo on either side never matches.
A valid jim.answer (quote, where, ts_said, scope, owner) also answers an open row when
its ask_id names the row or its scope equals the row's scope (or meta.scope), or the
row's full question/ask, ignoring case and whitespace. jim.answer never matches by PR.

Only rows whose latest status is open / pending / waiting* are closed. The queue is
append-only: closing rows are appended, nothing is rewritten. Last row per id wins;
a partial closing row is merged over the earlier rows of that id by readers that fold
rows, and the status is what the cards check.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import chase  # noqa: E402

OPEN_STATES = ("open", "pending", "waiting", "waiting-essays")
DEFAULT_QUEUE = Path("/workspace/jim-asks/queue.jsonl")

PR_URL = re.compile(r"github\.com/([\w.-]+)/([\w.-]+)/pull/(\d+)", re.I)
PR_HASH = re.compile(r"(?:\bPR\s*#?|\bpull/|#)(\d{1,5})\b", re.I)
PR_ID = re.compile(r"(?:^|[-_])pr(\d{1,5})(?:[-_]|$)", re.I)
REPO_WORD = re.compile(r"\b(northidaholabs|latah-dispatch|weather-brief|naturenet-site|naturenetdatahub|oawj-shop|agent-bus|trimble-x9-bridge)\b", re.I)


def _strings(obj):
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for v in obj.values():
            yield from _strings(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from _strings(v)
    elif isinstance(obj, (int, float)) and not isinstance(obj, bool):
        yield str(obj)


def pr_refs(obj, id_hint: str = "") -> set[tuple[str, int]]:
    """{(repo_name, pr_number)} found in a row or event."""
    out: set[tuple[str, int]] = set()
    repos: set[str] = set()
    nums: set[int] = set()
    for s in _strings(obj):
        for _owner, repo, n in PR_URL.findall(s):
            out.add((repo.lower(), int(n)))
            repos.add(repo.lower())
        for m in REPO_WORD.findall(s):
            repos.add(m.lower())
    refs = obj.get("refs") if isinstance(obj, dict) else None
    if isinstance(refs, dict) and refs.get("repo"):
        repos.add(str(refs["repo"]).split("/")[-1].lower())
    if isinstance(refs, dict) and refs.get("pr") not in (None, ""):
        p = str(refs["pr"]).strip()
        if p.isdigit():
            nums.add(int(p))
    for s in _strings(obj):
        if PR_URL.search(s):
            continue
        for n in PR_HASH.findall(s):
            nums.add(int(n))
    for n in PR_ID.findall(id_hint or ""):
        nums.add(int(n))
    if len(repos) == 1:
        repo = next(iter(repos))
        for n in nums:
            out.add((repo, n))
    elif nums and repos:
        # several repos named: only trust explicit URL pairs (already added)
        pass
    return out


def read_queue(path: Path) -> list[dict]:
    rows = []
    for line in path.read_text().splitlines():
        if line.strip():
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(r, dict):
                rows.append(r)
    return rows


def latest_rows(rows: list[dict]) -> dict[str, dict]:
    """Fold rows by id/key; later rows override earlier fields (partial updates)."""
    folded: dict[str, dict] = {}
    idfield: dict[str, str] = {}
    for r in rows:
        if r.get("id"):
            i, f = str(r["id"]), "id"
        elif r.get("key"):
            i, f = str(r["key"]), "key"
        else:
            continue
        folded[i] = {**folded.get(i, {}), **r}
        idfield.setdefault(i, f)
        folded[i]["_idfield"] = idfield[i]
    return folded


def is_open(row: dict) -> bool:
    st = str(row.get("status") or "").strip().lower()
    head = re.split(r"[:\s]", st, maxsplit=1)[0]
    return head in OPEN_STATES or head.startswith("waiting")


def load_events(events_dir: Path) -> list[dict]:
    out = []
    for f in sorted(events_dir.glob("*.jsonl")):
        out.extend(chase.read_jsonl(f))
    return out


def outcomes(events: list[dict]) -> list[dict]:
    out = []
    for e in events:
        refs = e.get("refs") or {}
        t = e.get("topic")
        if t == "site.deployed":
            out.append(e)
        elif t == "work.done" and str(refs.get("outcome", "done")).lower() == "done":
            out.append(e)
        elif refs.get("merged") in (True, "true", "yes"):
            out.append(e)
    return out


def ask_ids_named(e: dict) -> set[str]:
    refs = e.get("refs") or {}
    ids = set()
    for k in ("ask_id", "jim_ask_id", "ask_key", "jim_ask_key"):
        v = refs.get(k)
        if v:
            ids.update(x.strip() for x in str(v).split(",") if x.strip())
    return ids


def _norm(value) -> str:
    if value is None:
        return ""
    return " ".join(str(value).casefold().split())


def jim_answers(events: list[dict], events_dir: Path | None = None) -> list[dict]:
    """Only complete verbatim decisions count; legacy events without quotes do not."""
    here = Path(__file__).resolve().parent.parent / "catalog" / "topics.json"
    candidates = [here]
    if events_dir is not None:
        candidates.insert(0, events_dir.expanduser().resolve().parent / "catalog" / "topics.json")
    catalog = None
    for c in candidates:
        if c.is_file():
            catalog = json.loads(c.read_text())
            break
    out = []
    for e in events:
        if e.get("topic") != "jim.answer":
            continue
        refs = e.get("refs") or {}
        if not all(refs.get(k) is not None and str(refs.get(k)).strip() for k in
                   ("quote", "where", "ts_said", "scope", "owner")):
            continue
        if chase.parse_ts(str(refs["ts_said"])) is None:
            continue
        if catalog is not None:
            pubs = (catalog.get("topics", {}).get("jim.answer") or {}).get("publishers", [])
            canon = chase.canonical_name(e.get("actor"), catalog)
            if canon not in [chase.canonical_name(a, catalog) for a in pubs]:
                continue
        elif _norm(e.get("actor")) not in {
            # Standalone box copy has no catalog; publish.py stores canonical actors.
            "grok bot", "larry", "admin", "job search", "consulting",
            "antigravity", "claude code", "grok cli",
        }:
            continue
        out.append(e)
    out.sort(key=lambda e: chase.ts_sort_key(str(e["refs"]["ts_said"])), reverse=True)
    return out


def jim_answer_match(i: str, row: dict, e: dict) -> str | None:
    refs = e["refs"]
    ids = {i}
    for k in ("id", "ask_id", "key"):
        if row.get(k):
            ids.add(str(row[k]))
    if refs.get("ask_id") is not None and str(refs["ask_id"]).strip():
        if ask_ids_named(e) & ids:
            return f"linked ask id {i}"
    scope = _norm(refs.get("scope"))
    meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
    candidates = [row.get("scope"), meta.get("scope")]
    # If the row declares a scope, only that declared scope counts.
    if not any(_norm(c) for c in candidates):
        candidates = [row.get("question"), row.get("ask"), row.get("q")]
    if scope and any(scope == _norm(c) for c in candidates):
        return f"matching scope: {refs['scope']}"
    return None


def plan(queue_rows: list[dict], events: list[dict], events_dir: Path | None = None) -> list[dict]:
    folded = latest_rows(queue_rows)
    # Only decisions published as a dedicated outcome use the generic PR matcher.
    outs = [e for e in outcomes(events) if e.get("topic") != "jim.answer"]
    answers = jim_answers(events, events_dir)
    plans = []
    for i, row in folded.items():
        if not is_open(row):
            continue
        want = pr_refs(row, i)
        answered = False
        for e in answers:
            why = jim_answer_match(i, row, e)
            if why:
                plans.append({"id": i, "idfield": row.get("_idfield", "id"), "why": why,
                              "topic": "jim.answer", "bus_key": e.get("idempotency_key"),
                              "bus_ts": e.get("ts"), "answer": e["refs"]["quote"],
                              "ts_said": e["refs"]["ts_said"],
                              "ask": str(row.get("ask") or row.get("q") or row.get("question") or "")[:100]})
                answered = True
                break
        if answered:
            continue
        ask_ts = chase.parse_ts(str(row.get("created") or row.get("ts") or ""))
        for e in outs:
            # An outcome from before the ask was filed cannot be that ask's completion.
            # 2027-01-01: work.done of a retracted assist at 13:42 cited PR #126 and
            # closed ask-pcc-v142-release-20270101, filed at 13:44, while the PR stayed open.
            ev_ts = chase.parse_ts(str(e.get("ts") or ""))
            if ask_ts is not None and ev_ts is not None and ev_ts < ask_ts:
                continue
            why = None
            if i in ask_ids_named(e):
                why = f"linked ask id {i}"
            else:
                hit = want & pr_refs(e, str(e.get("idempotency_key") or ""))
                if hit:
                    repo, n = sorted(hit)[0]
                    why = f"{repo} PR #{n}"
            if why:
                plans.append({"id": i, "idfield": row.get("_idfield", "id"), "why": why,
                              "topic": e.get("topic"), "bus_key": e.get("idempotency_key"), "bus_ts": e.get("ts"),
                              "ask": str(row.get("ask") or row.get("q") or "")[:100]})
                break
    return plans


def closing_row(p: dict, now: datetime) -> dict:
    row = {
        p["idfield"]: p["id"],
        "ts": now.isoformat(timespec="seconds"),
        "status": f"closed: auto-closed on bus {p['topic']} ({p['why']})",
        "closed_by": "agent-bus asks-autoclose",
        "closed_at": now.isoformat(timespec="seconds"),
        "bus_topic": p["topic"],
        "bus_key": p["bus_key"],
        "bus_ts": p["bus_ts"],
    }
    if p.get("topic") == "jim.answer":
        row.update(status="answered", answer=p["answer"], answered_at=p["ts_said"])
    return row


def append_rows(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    data = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)
    with open(path, "a", encoding="utf-8") as fh:
        # keep line boundaries if the file does not end with a newline
        with open(path, "rb") as rd:
            rd.seek(0, os.SEEK_END)
            if rd.tell() > 0:
                rd.seek(-1, os.SEEK_END)
                if rd.read(1) != b"\n":
                    data = "\n" + data
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--queue", default=str(DEFAULT_QUEUE))
    ap.add_argument("--events-dir", default=str(chase.bus_root() / "events"))
    ap.add_argument("--apply", action="store_true", help="append closing rows (default: dry run)")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    q = Path(a.queue).expanduser()
    if not q.exists():
        print(json.dumps({"status": "queue_missing", "queue": str(q)}))
        return 0 if not a.apply else 1
    rows = read_queue(q)
    events_path = Path(a.events_dir).expanduser()
    plans = plan(rows, load_events(events_path), events_dir=events_path)
    now = datetime.now().astimezone()
    result = {"mode": "apply" if a.apply else "dry-run", "queue": str(q), "would_close": plans}
    if a.apply and plans:
        append_rows(q, [closing_row(p, now) for p in plans])
        result["appended"] = len(plans)
    if a.json:
        print(json.dumps(result, indent=2, ensure_ascii=False))
    else:
        print(f"asks-autoclose {result['mode']}: {len(plans)} row(s) {'closed' if a.apply else 'would close'} in {q}")
        for p in plans:
            print(f"  - {p['id']}: {p['why']} via {p['topic']} {p['bus_key']} ({p['bus_ts']})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
