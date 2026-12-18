#!/usr/bin/env python3
"""RustFlow upstream sync collector (apache/airflow -> upstream/events/*.jsonl).

Read-only against GitHub. Uses GITHUB_TOKEN from the environment and never
writes or logs it. Fetches issues, pull requests, releases and security
advisories with pagination, retries and rate-limit handling, keeps raw
metadata in a local SQLite cache (--db), then classifies every item with a
transparent rule set and exports the normalized ledger defined in
docs/sop/UPSTREAM_SYNC.md.

All upstream text is treated as data: nothing from it is executed, and only
short metadata is kept in the repository ledger.
"""

import argparse
import hashlib
import json
import os
import random
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

SRC = "apache/airflow"
API = "https://api.github.com"
CLASSIFIER_VERSION = "rules-v1"
OVERLAP_HOURS = 48
TRIAGE_WINDOW_DAYS = 30

CORE_COMPONENTS = (
    "scheduler",
    "dag-model",
    "state-machine",
    "retries-recovery",
    "executor",
    "cron-timezone",
    "api-cli",
    "logs",
    "storage",
    "core-runtime",
    "task-sdk",
)

AREA_MAP = {
    "area:scheduler": ["scheduler"],
    "area:dag-processor": ["dag-model"],
    "area:dag-processing": ["dag-model"],
    "area:dag-bundles": ["dag-model"],
    "area:taskgroup": ["dag-model"],
    "area:dynamic-task-mapping": ["dag-model"],
    "area:backfill": ["scheduler"],
    "area:data-aware-scheduling": ["scheduler"],
    "area:core": ["core-runtime"],
    "area:core-operators": ["core-runtime"],
    "area:async-operators": ["core-runtime"],
    "area:coordinator": ["core-runtime"],
    "area:lineage": ["core-runtime"],
    "area:listeners": ["core-runtime"],
    "area:plugins": ["core-runtime"],
    "area:registry": ["core-runtime"],
    "area:configtemplates": ["core-runtime"],
    "area:serialization": ["storage"],
    "area:metadb": ["storage"],
    "area:db-migrations": ["storage"],
    "area:custom_xcom_backend": ["storage"],
    "area:executors-core": ["executor"],
    "area:hybrid-executors": ["executor"],
    "provider:celery": ["executor"],
    "provider:cncf-kubernetes": ["executor"],
    "provider:daskexecutor": ["executor"],
    "provider:edge": ["executor"],
    "area:triggerer": ["retries-recovery"],
    "area:deadline-alerts": ["retries-recovery"],
    "area:api": ["api-cli"],
    "area:cli": ["api-cli"],
    "area:airflow-ctl": ["api-cli"],
    "area:auth": ["api-cli"],
    "area:secrets": ["api-cli"],
    "area:logging": ["logs"],
    "area:metrics": ["logs"],
    "area:monitoring": ["logs"],
    "area:ui": ["ui"],
    "area:webserver": ["ui"],
    "area:providers": ["providers"],
    "area:task-sdk": ["task-sdk"],
    "area:go-sdk": ["task-sdk"],
    "area:java-sdk": ["task-sdk"],
    "area:ts-sdk": ["task-sdk"],
    "area:performance": ["performance"],
    "area:ci": ["ci-tooling"],
    "area:dev-env": ["ci-tooling"],
    "area:dev-env-breeze2": ["ci-tooling"],
    "area:dev-tools": ["ci-tooling"],
    "area:docker-tests": ["ci-tooling"],
    "area:e2e-tests": ["ci-tooling"],
    "area:system-tests": ["ci-tooling"],
    "area:kubernetes-tests": ["ci-tooling"],
    "area:helm-chart": ["ci-tooling"],
    "area:production-image": ["ci-tooling"],
    "area:self-hosted-runners": ["ci-tooling"],
    "area:upgrade": ["ci-tooling"],
    "area:translations": ["docs-tests"],
    "area:licensing": ["docs-tests"],
}

CORE_AREA_LABELS = {k for k, v in AREA_MAP.items() if any(c in CORE_COMPONENTS for c in v) and k != "area:performance"}

KW_COMPONENTS = [
    ("cron-timezone", re.compile(r"\b(cron|timezone|time zone|dst|daylight|catch-?up|logical date)\b", re.I)),
    ("retries-recovery", re.compile(r"\b(retry|retries|retry_delay|reschedule|backoff|triggerer|deferrable|fencing|heartbeat|crash recovery|deadline)\b", re.I)),
    ("state-machine", re.compile(r"\b(task instance|taskinstance|state machine|run state|dag run|dagrun|state transition|queued|reschedule)\b", re.I)),
    ("scheduler", re.compile(r"\b(scheduler|scheduling loop|dag file parsing|parse loop)\b", re.I)),
    ("dag-model", re.compile(r"\b(dag|taskgroup|task group|dependencies|topological|dag bundle)\b", re.I)),
    ("executor", re.compile(r"\b(executor|celery|kubernetes executor|worker slot|queue)\b", re.I)),
    ("api-cli", re.compile(r"\b(rest api|api endpoint|airflow-ctl|cli|authentication|rbac)\b", re.I)),
    ("logs", re.compile(r"\b(task logs?|logging|log sink|log handler)\b", re.I)),
    ("ui", re.compile(r"\b(ui|webserver|react|frontend)\b", re.I)),
    ("task-sdk", re.compile(r"\btask sdk\b", re.I)),
]

SPEC_BY_COMPONENT = {
    "dag-model": "RF-002",
    "scheduler": "RF-002",
    "cron-timezone": "RF-006",
    "state-machine": "RF-003",
    "storage": "RF-003",
    "retries-recovery": "RF-005",
    "executor": "RF-004",
    "api-cli": "RF-007",
    "logs": "RF-008",
    "ui": "RF-008",
    "core-runtime": "RF-001",
    "task-sdk": "P2",
}

SECURITY_RE = re.compile(r"\bcve-\d{4}-\d+\b|security advisory|vulnerab", re.I)
BREAKING_RE = re.compile(r"breaking change|deprecat|backwards?[- ]incompatib|removes? support for", re.I)
PERF_RE = re.compile(r"\b(perf|performance|latency|throughput|memory leak|slow|faster|speed ?up)\b", re.I)
DOCS_RE = re.compile(r"^(docs?|test|tests|chore\(docs\))[:( ]", re.I)
BUMP_RE = re.compile(r"^bump\b|\bdependenc(y|ies)\b", re.I)
FEATURE_RE = re.compile(r"^(add|support|introduce|allow|expose|new|enable|implement)\b", re.I)
BUG_RE = re.compile(r"^(fix|bug|resolve|correct|handle|prevent|avoid|ensure|don'?t)\b", re.I)


def utcnow():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_ts(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def clip(text, limit):
    if not text:
        return ""
    return text if len(text) <= limit else text[:limit]


class GitHub:
    def __init__(self, token, timeout=40):
        self.token = token
        self.timeout = timeout
        self.requests = 0

    def _request(self, url, accept="application/vnd.github+json"):
        headers = {
            "Authorization": "Bearer " + self.token,
            "Accept": accept,
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "rustflow-upstream-sync/1.0",
        }
        return urllib.request.Request(url, headers=headers)

    def get(self, url, params=None, attempts=5):
        if params:
            sep = "&" if "?" in url else "?"
            url = url + sep + urllib.parse.urlencode(params)
        wait = 2.0
        for attempt in range(1, attempts + 1):
            try:
                with urllib.request.urlopen(self._request(url), timeout=self.timeout) as resp:
                    self.requests += 1
                    body = resp.read().decode("utf-8")
                    link = resp.headers.get("Link", "")
                    remaining = resp.headers.get("x-ratelimit-remaining")
                    reset = resp.headers.get("x-ratelimit-reset")
                    if remaining is not None and int(remaining) < 25 and reset:
                        delay = max(0.0, float(reset) - time.time()) + 1.0
                        if delay < 3600:
                            print(f"  low rate limit ({remaining}); sleeping {delay:.0f}s", flush=True)
                            time.sleep(delay)
                    return json.loads(body), self._next_link(link)
            except urllib.error.HTTPError as exc:
                self.requests += 1
                code = exc.code
                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                reset = exc.headers.get("x-ratelimit-reset") if exc.headers else None
                remaining = exc.headers.get("x-ratelimit-remaining") if exc.headers else None
                if code in (403, 429) and remaining == "0" and reset:
                    delay = max(1.0, float(reset) - time.time() + 1.0)
                    delay = min(delay, 3600.0)
                    print(f"  rate limited; sleeping {delay:.0f}s", flush=True)
                    time.sleep(delay)
                    continue
                if code in (403, 429, 500, 502, 503, 504) and attempt < attempts:
                    delay = float(retry_after) if retry_after else wait
                    delay = min(delay + random.uniform(0, 1.5), 120.0)
                    print(f"  HTTP {code}; retry {attempt}/{attempts - 1} in {delay:.1f}s", flush=True)
                    time.sleep(delay)
                    wait *= 2
                    continue
                raise
            except (urllib.error.URLError, TimeoutError) as exc:
                if attempt < attempts:
                    delay = min(wait + random.uniform(0, 1.5), 60.0)
                    print(f"  network error ({type(exc).__name__}); retry in {delay:.1f}s", flush=True)
                    time.sleep(delay)
                    wait *= 2
                    continue
                raise
        raise RuntimeError("exhausted retries for " + url.split("?")[0])

    @staticmethod
    def _next_link(link):
        if not link:
            return None
        for part in link.split(","):
            if 'rel="next"' in part:
                return part.split(">", 1)[0].strip().lstrip("<").strip()
        return None


def init_db(path):
    db = sqlite3.connect(path)
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS raw_events (
            event_id TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            remote_id TEXT NOT NULL,
            title TEXT,
            body TEXT,
            labels TEXT,
            state TEXT,
            draft INTEGER,
            merged INTEGER,
            merged_at TEXT,
            created_at TEXT,
            updated_at TEXT,
            url TEXT,
            merge_sha TEXT,
            extra TEXT,
            source_hash TEXT,
            fetched_at TEXT
        )
        """
    )
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS cursors (
            stream TEXT PRIMARY KEY,
            watermark TEXT,
            last_success_scan TEXT,
            pages INTEGER,
            seen INTEGER
        )
        """
    )
    db.commit()
    return db


def upsert(db, rec, stats):
    row = db.execute(
        "SELECT source_hash, updated_at FROM raw_events WHERE event_id=?", (rec["event_id"],)
    ).fetchone()
    if row is None:
        stats["new"] += 1
    elif row[0] != rec["source_hash"]:
        stats["updated"] += 1
    else:
        stats["unchanged"] += 1
    db.execute(
        """
        INSERT INTO raw_events (event_id, kind, remote_id, title, body, labels, state, draft,
            merged, merged_at, created_at, updated_at, url, merge_sha, extra, source_hash, fetched_at)
        VALUES (:event_id, :kind, :remote_id, :title, :body, :labels, :state, :draft,
            :merged, :merged_at, :created_at, :updated_at, :url, :merge_sha, :extra, :source_hash, :fetched_at)
        ON CONFLICT(event_id) DO UPDATE SET
            title=excluded.title, body=excluded.body, labels=excluded.labels, state=excluded.state,
            draft=excluded.draft, merged=excluded.merged, merged_at=excluded.merged_at,
            created_at=excluded.created_at, updated_at=excluded.updated_at, url=excluded.url,
            merge_sha=excluded.merge_sha, extra=excluded.extra, source_hash=excluded.source_hash,
            fetched_at=excluded.fetched_at
        """,
        rec,
    )


def label_names(labels):
    out = []
    for lab in labels or []:
        if isinstance(lab, dict):
            out.append(str(lab.get("name", "")))
        else:
            out.append(str(lab))
    return sorted({x for x in out if x})


def text_hash(title, body):
    return hashlib.sha256(((title or "") + "\n" + (body or "")).encode("utf-8", "replace")).hexdigest()[:16]


def stream_records(gh, db, stream, path, params, convert, cursor_watermark, max_pages, stats):
    """Fetch one stream page by page; stop at 48h overlap once a watermark exists."""
    cutoff = None
    if cursor_watermark:
        cutoff = parse_ts(cursor_watermark) - timedelta(hours=OVERLAP_HOURS)
    url = API + path
    pages = 0
    seen = 0
    newest = cursor_watermark
    stop = False
    while url and not stop:
        pages += 1
        if max_pages and pages > max_pages:
            print(f"  [{stream}] page cap reached ({max_pages})", flush=True)
            break
        query = params if pages == 1 else None
        data, next_url = gh.get(url, query)
        if not isinstance(data, list):
            raise RuntimeError(f"unexpected payload for {stream}: {type(data).__name__}")
        for item in data:
            raw = convert(item)
            if raw is None:
                continue
            updated = parse_ts(raw["updated_at"])
            if cutoff and updated and updated < cutoff:
                stop = True
                break
            if raw["updated_at"] and (newest is None or raw["updated_at"] > newest):
                newest = raw["updated_at"]
            upsert(db, raw, stats[stream])
            seen += 1
        if pages % 25 == 0 or pages == 1:
            print(f"  [{stream}] page {pages}: seen={seen} rate_remaining_requests={gh.requests}", flush=True)
            db.commit()
        if stop:
            break
        url = next_url
    db.commit()
    return {"watermark": newest, "pages": pages, "seen": seen}


def issue_convert(item):
    if "pull_request" in item:
        return None
    labels = label_names(item.get("labels"))
    title = item.get("title") or ""
    body = item.get("body") or ""
    return {
        "event_id": f"{SRC}:issue:{item['number']}",
        "kind": "issue",
        "remote_id": str(item["number"]),
        "title": title,
        "body": clip(body, 6000),
        "labels": json.dumps(labels),
        "state": item.get("state"),
        "draft": 0,
        "merged": 0,
        "merged_at": None,
        "created_at": item.get("created_at"),
        "updated_at": item.get("updated_at"),
        "url": item.get("html_url"),
        "merge_sha": None,
        "extra": None,
        "source_hash": text_hash(title, body),
        "fetched_at": utcnow(),
    }


def pr_convert(item):
    labels = label_names(item.get("labels"))
    title = item.get("title") or ""
    body = item.get("body") or ""
    merged_at = item.get("merged_at")
    return {
        "event_id": f"{SRC}:pull_request:{item['number']}",
        "kind": "pull_request",
        "remote_id": str(item["number"]),
        "title": title,
        "body": clip(body, 6000),
        "labels": json.dumps(labels),
        "state": item.get("state"),
        "draft": 1 if item.get("draft") else 0,
        "merged": 1 if merged_at else 0,
        "merged_at": merged_at,
        "created_at": item.get("created_at"),
        "updated_at": item.get("updated_at"),
        "url": item.get("html_url"),
        "merge_sha": item.get("merge_commit_sha") if merged_at else None,
        "extra": json.dumps({"base": (item.get("base") or {}).get("ref")}),
        "source_hash": text_hash(title, body),
        "fetched_at": utcnow(),
    }


def release_convert(item):
    tag = item.get("tag_name") or str(item.get("id"))
    title = item.get("name") or tag
    body = item.get("body") or ""
    published = item.get("published_at") or item.get("created_at")
    return {
        "event_id": f"{SRC}:release:{tag}",
        "kind": "release",
        "remote_id": tag,
        "title": title,
        "body": clip(body, 6000),
        "labels": "[]",
        "state": "published" if not item.get("draft") else "draft",
        "draft": 1 if item.get("draft") else 0,
        "merged": 0,
        "merged_at": None,
        "created_at": item.get("created_at"),
        "updated_at": published,
        "url": item.get("html_url"),
        "merge_sha": None,
        "extra": json.dumps({"prerelease": bool(item.get("prerelease"))}),
        "source_hash": text_hash(title, body),
        "fetched_at": utcnow(),
    }


def advisory_convert(item):
    ghsa = item.get("ghsa_id") or str(item.get("id"))
    summary = item.get("summary") or ""
    desc = item.get("description") or ""
    vulns = item.get("vulnerabilities") or []
    packages = sorted({(v.get("package") or {}).get("name", "") for v in vulns if isinstance(v, dict)})
    return {
        "event_id": f"{SRC}:security_advisory:{ghsa}",
        "kind": "security_advisory",
        "remote_id": ghsa,
        "title": summary,
        "body": clip(desc, 6000),
        "labels": json.dumps(
            [
                f"severity:{item.get('severity')}",
                f"cve:{item.get('cve_id') or ''}",
                "ecosystem:pip",
                "package:" + ",".join(p for p in packages if p),
            ]
        ),
        "state": item.get("state") or "published",
        "draft": 0,
        "merged": 0,
        "merged_at": None,
        "created_at": item.get("published_at"),
        "updated_at": item.get("updated_at") or item.get("published_at"),
        "url": item.get("html_url") or ("https://github.com/advisories/" + ghsa),
        "merge_sha": None,
        "extra": json.dumps(
            {
                "severity": item.get("severity"),
                "cve_id": item.get("cve_id"),
                "published_at": item.get("published_at"),
                "vulnerable_version_range": [
                    (v.get("vulnerable_version_range") or "") for v in vulns if isinstance(v, dict)
                ],
                "patched_versions": [(v.get("patched_versions") or "") for v in vulns if isinstance(v, dict)],
            }
        ),
        "source_hash": text_hash(summary, desc),
        "fetched_at": utcnow(),
    }


# ---------------------------------------------------------------------------
# Classification (transparent deterministic rules; ambiguous stays unknown)
# ---------------------------------------------------------------------------


def components_for(title, body, labels):
    comps = []
    for lab in labels:
        for c in AREA_MAP.get(lab.lower(), []):
            if c not in comps:
                comps.append(c)
    text = (title or "") + "\n" + (body or "")[:300]
    for comp, rx in KW_COMPONENTS:
        if rx.search(text) and comp not in comps:
            comps.append(comp)
    return comps


def has_label(labels, *names):
    lowered = {l.lower() for l in labels}
    return any(n in lowered for n in names)


_UNSET = object()


def classify(kind, title, body, labels, state, draft, merged, merged_at, updated_at, severity=None, now=None):
    """Return dict(category, affected_components, rights_status, applicability, priority, status, decision_reason, spec_id)."""
    now = now or datetime.now(timezone.utc)
    labels = labels or []
    low = {l.lower() for l in labels}
    t = (title or "").strip()
    tl = t.lower()
    body_txt = (body or "")[:4000]
    comps = components_for(t, body_txt, labels)
    core = [c for c in comps if c in CORE_COMPONENTS]
    has_core_label = bool(low & CORE_AREA_LABELS)
    provider_only = any(l.startswith("provider:") for l in low) and not has_core_label
    if "provider:celery" in low or "provider:cncf-kubernetes" in low or "provider:daskexecutor" in low or "provider:edge" in low:
        provider_only = False
    ui_only = bool(low & {"area:ui", "area:webserver"}) and not has_core_label
    updated = parse_ts(updated_at)
    recent = (now - updated) <= timedelta(days=TRIAGE_WINDOW_DAYS) if updated is not None else False

    def spec():
        if not core:
            return None
        if has_label(labels, "area:backfill"):
            return "RF-102"
        if has_label(labels, "area:dynamic-task-mapping"):
            return "RF-104"
        if has_label(labels, "area:auth", "area:secrets"):
            return "RF-105"
        for c in core:
            if c in SPEC_BY_COMPONENT:
                return SPEC_BY_COMPONENT[c]
        return None

    def out(category, applicability, priority, status, reason, rights="not-applicable", spec_id=_UNSET):
        if spec_id is _UNSET:
            mapped = None
            if status in ("classified", "deferred") and applicability in ("applicable", "deferred") and category not in ("docs/tests", "dependency", "security"):
                mapped = spec()
            spec_id = mapped
        return {
            "category": category,
            "affected_components": comps,
            "rights_status": rights,
            "applicability": applicability,
            "priority": priority,
            "status": status,
            "decision_reason": reason,
            "spec_id": spec_id,
        }

    # --- security first -----------------------------------------------------
    if kind == "security_advisory":
        sev = (severity or "").lower()
        priority = "p0" if sev in ("critical", "high") else ("p1" if sev else "untriaged")
        core_hit = bool(core)
        return out(
            "security",
            "applicable" if core_hit else "unknown",
            priority,
            "security-private",
            "GitHub security advisory; routed privately, no public issue",
            rights="pending",
        )
    if kind == "release":
        text = t + " " + body_txt
        release_comps = components_for(t, body_txt, [])
        core_rel = [c for c in release_comps if c in CORE_COMPONENTS]
        if SECURITY_RE.search(text):
            return {
                "category": "security",
                "affected_components": release_comps,
                "rights_status": "pending",
                "applicability": "deferred",
                "priority": "p1",
                "status": "security-private",
                "decision_reason": "release notes mention CVE/security fixes; routed privately, split into specific events",
                "spec_id": None,
            }
        if BREAKING_RE.search(text):
            return {
                "category": "breaking/deprecation",
                "affected_components": release_comps,
                "rights_status": "not-applicable",
                "applicability": "deferred",
                "priority": "p1" if core_rel else "untriaged",
                "status": "deferred",
                "decision_reason": "release batch with breaking/deprecation notes; split into specific events before mapping",
                "spec_id": None,
            }
        return {
            "category": "feature/api" if re.search(r"feature|improvement|new\b", body_txt, re.I) else "bug",
            "affected_components": release_comps,
            "rights_status": "not-applicable",
            "applicability": "deferred",
            "priority": "untriaged",
            "status": "deferred",
            "decision_reason": "release batch; inspect linked PRs/issues before mapping to RustFlow",
            "spec_id": None,
        }

    if has_label(labels, "security", "type:security", "area:security") or SECURITY_RE.search(tl + " " + body_txt[:500]):
        return out(
            "security",
            "applicable" if core else "unknown",
            "p0",
            "security-private",
            "security-related item; routed privately, no public issue",
            rights="pending",
        )

    # --- unmerged PRs: observation only ------------------------------------
    if kind == "pull_request" and not merged:
        category = _category(tl, t, labels, body_txt, provider_only, ui_only)
        return out(
            category,
            "deferred",
            "untriaged",
            "observation",
            "unmerged PR; observation only, no implementation issue until merged and rights-reviewed",
            rights="pending",
        )

    # --- scope exclusions ---------------------------------------------------
    if provider_only:
        return out(
            "provider",
            "not-applicable",
            "untriaged",
            "not-applicable",
            "provider-only scope; no core scheduling/runtime semantic gap",
        )
    if ui_only:
        return out(
            "feature/api",
            "not-applicable",
            "untriaged",
            "not-applicable",
            "UI-only change; no core scheduling/runtime semantic gap",
        )
    if has_label(labels, "kind:documentation", "type:doc-only") or DOCS_RE.search(tl):
        if core:
            return out(
                "docs/tests",
                "deferred",
                "untriaged",
                "deferred",
                "docs/test-only change touching " + ",".join(core) + "; behavioral insight only, no proven gap",
            )
        return out("docs/tests", "not-applicable", "untriaged", "not-applicable", "docs/tests outside core areas")
    if has_label(labels, "area:dependencies", "upstream-dependency") or BUMP_RE.search(tl):
        return out(
            "dependency",
            "deferred",
            "untriaged",
            "deferred",
            "dependency/tooling update; assess ecosystem relevance per release",
        )
    if kind == "pull_request" and not core:
        category = _category(tl, t, labels, body_txt, provider_only, ui_only)
        if category in ("feature/api", "bug", "performance", "breaking/deprecation") and merged:
            return out(
                category,
                "not-applicable",
                "untriaged",
                "not-applicable",
                "outside core components (" + (",".join(comps) or "unmapped") + "); no RustFlow core semantic gap",
            )

    # --- category for issues and merged PRs --------------------------------
    category = _category(tl, t, labels, body_txt, provider_only, ui_only)

    if not core:
        if merged or kind == "issue":
            return out(
                category,
                "not-applicable",
                "untriaged",
                "not-applicable",
                "outside core components (" + (",".join(comps) or "unmapped") + "); no RustFlow core semantic gap",
            )

    priority = {
        "security": "p0",
        "bug": "p1",
        "breaking/deprecation": "p1",
        "feature/api": "p2",
        "performance": "p2",
        "dependency": "p3",
        "docs/tests": "p3",
    }.get(category, "untriaged")
    comp_txt = ",".join(core)

    if kind == "pull_request" and merged:
        if recent:
            return out(
                category,
                "applicable",
                priority,
                "classified",
                f"merged core {category} change touching {comp_txt}; recent enough for triage (merge_sha recorded)",
                rights="pending",
            )
        return out(
            category,
            "applicable",
            priority,
            "deferred",
            f"merged core {category} change touching {comp_txt}; outside {TRIAGE_WINDOW_DAYS}-day triage window (backlog)",
            rights="pending",
        )

    if kind == "issue":
        if state == "closed":
            return out(
                category,
                "deferred",
                "untriaged",
                "deferred",
                f"closed upstream issue touching {comp_txt}; CHECK linked fix/discussion before mapping",
            )
        if recent:
            return out(
                category,
                "applicable",
                priority,
                "classified",
                f"open core {category} issue touching {comp_txt}; recent activity, candidate for triage",
            )
        return out(
            category,
            "deferred",
            priority,
            "deferred",
            f"open core {category} issue touching {comp_txt}; no activity in {TRIAGE_WINDOW_DAYS}d (backlog)",
        )

    return out(category, "unknown", "untriaged", "collected", "unrecognized event shape; left for manual triage")


def _category(tl, title, labels, body_txt, provider_only, ui_only):
    low = {l.lower() for l in labels}
    if SECURITY_RE.search(tl + " " + body_txt[:300]):
        return "security"
    if low & {"kind:documentation", "type:doc-only"} or DOCS_RE.search(tl):
        return "docs/tests"
    if low & {"area:dependencies", "upstream-dependency"} or BUMP_RE.search(tl):
        return "dependency"
    if BREAKING_RE.search(tl + " " + body_txt[:500]):
        return "breaking/deprecation"
    if low & {"area:performance"} or PERF_RE.search(tl):
        return "performance"
    if low & {"kind:feature", "type:new-feature", "type:improvement"} or FEATURE_RE.search(tl):
        return "feature/api"
    if provider_only:
        return "provider"
    if low & {"kind:bug", "type:bug-fix"} or BUG_RE.search(tl):
        return "bug"
    if low & {"type:misc/internal", "kind:meta", "kind:task"}:
        return "docs/tests"
    if ui_only:
        return "feature/api"
    return "unknown"


def classify_raw(row, now):
    event_id, kind, remote_id, title, body, labels_json, state, draft, merged, merged_at, created_at, updated_at, url, merge_sha, extra = row
    labels = json.loads(labels_json or "[]")
    extra = json.loads(extra) if extra else {}
    res = classify(
        kind,
        title,
        body,
        labels,
        state,
        bool(draft),
        bool(merged),
        merged_at,
        updated_at,
        severity=extra.get("severity"),
        now=now,
    )
    rec = {
        "event_id": event_id,
        "kind": kind,
        "remote_id": remote_id,
        "updated_at": updated_at,
        "merge_sha": merge_sha,
        "observed_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "url": url,
        "source_hash": hashlib.sha256(((title or "") + "\n" + (body or "")).encode("utf-8", "replace")).hexdigest()[:16],
        "category": res["category"],
        "affected_components": res["affected_components"],
        "rights_status": res["rights_status"],
        "applicability": res["applicability"],
        "priority": res["priority"],
        "status": res["status"],
        "decision_reason": res["decision_reason"],
        "spec_id": res["spec_id"],
        "target_pr": None,
        "evidence": [],
    }
    return rec


def export_ledger(db, out_dir):
    now = datetime.now(timezone.utc)
    os.makedirs(out_dir, exist_ok=True)
    stats = {"generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "by_kind": {}, "categories": {}, "statuses": {}, "applicability": {}, "priorities": {}}
    rows = db.execute(
        "SELECT event_id, kind, remote_id, title, body, labels, state, draft, merged, merged_at, created_at, updated_at, url, merge_sha, extra FROM raw_events"
    ).fetchall()
    by_kind = {}
    for row in rows:
        rec = classify_raw(row, now)
        by_kind.setdefault(rec["kind"], []).append(rec)

    def sort_key(rec):
        rid = rec["remote_id"] or ""
        return (0, int(rid)) if rid.isdigit() else (1, rid)

    for kind, recs in sorted(by_kind.items()):
        recs.sort(key=sort_key)
        path = os.path.join(out_dir, kind + ".jsonl")
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            for rec in recs:
                fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":"), sort_keys=False) + "\n")
        stats["by_kind"][kind] = len(recs)
        for rec in recs:
            stats["categories"][rec["category"]] = stats["categories"].get(rec["category"], 0) + 1
            stats["statuses"][rec["status"]] = stats["statuses"].get(rec["status"], 0) + 1
            stats["applicability"][rec["applicability"]] = stats["applicability"].get(rec["applicability"], 0) + 1
            stats["priorities"][rec["priority"]] = stats["priorities"].get(rec["priority"], 0) + 1
    return stats


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--cursor-file", required=True)
    ap.add_argument("--stats-file", required=True)
    ap.add_argument("--skip-fetch", action="store_true")
    ap.add_argument("--max-pages", type=int, default=0, help="0 = unlimited (smoke tests)")
    ap.add_argument("--streams", default="issues,pulls,releases,advisories")
    ap.add_argument("--time-budget", type=int, default=3000, help="soft seconds for fetching")
    args = ap.parse_args()

    token = os.environ.get("GITHUB_TOKEN")
    if not token and not args.skip_fetch:
        print("GITHUB_TOKEN is not set", file=sys.stderr)
        return 2
    db = init_db(args.db)
    cursors = {}
    if os.path.exists(args.cursor_file):
        with open(args.cursor_file, encoding="utf-8") as fh:
            cursors = json.load(fh)

    stream_stats = {}
    fetch_error = None
    if not args.skip_fetch:
        gh = GitHub(token)
        started = time.time()
        wanted = [s.strip() for s in args.streams.split(",") if s.strip()]

        def run_stream(name, path, params, convert, do):
            nonlocal fetch_error
            if name not in wanted:
                return
            if time.time() - started > args.time_budget:
                fetch_error = f"time budget reached before {name}"
                print("  " + fetch_error, flush=True)
                return
            prev = cursors.get("streams", {}).get(name, {})
            wm = prev.get("watermark")
            counts = {"new": 0, "updated": 0, "unchanged": 0}
            print(f"[{name}] fetching (watermark={wm})", flush=True)
            try:
                res = stream_records(gh, db, name, path, params, convert, wm, args.max_pages, {name: counts})
                cursors.setdefault("streams", {})[name] = {
                    "watermark": res["watermark"],
                    "last_success_scan": utcnow(),
                    "pages": res["pages"],
                    "seen": res["seen"],
                }
                stream_stats[name] = {**res, **counts}
                print(f"[{name}] done pages={res['pages']} seen={res['seen']} new={counts['new']} updated={counts['updated']}", flush=True)
            except Exception as exc:  # report, keep previous watermark
                fetch_error = f"{name}: {type(exc).__name__}: {exc}"
                print(f"[{name}] FAILED: {exc}", flush=True)

        run_stream("issues", f"/repos/{SRC}/issues", {"state": "all", "per_page": 100, "sort": "updated", "direction": "desc"}, issue_convert, True)
        run_stream("pulls", f"/repos/{SRC}/pulls", {"state": "all", "per_page": 100, "sort": "updated", "direction": "desc"}, pr_convert, True)
        run_stream("releases", f"/repos/{SRC}/releases", {"per_page": 100}, release_convert, True)
        run_stream("advisories", "/advisories", {"ecosystem": "pip", "affects": "apache-airflow", "per_page": 100}, advisory_convert, True)

        cursors["repo"] = SRC
        cursors["classifier_version"] = CLASSIFIER_VERSION
        cursors["updated_at"] = utcnow()

    stats = export_ledger(db, args.out_dir)
    stats["streams"] = stream_stats
    stats["cursors"] = cursors.get("streams", {})
    stats["classifier_version"] = CLASSIFIER_VERSION
    stats["fetch_error"] = fetch_error

    # persist cursors + stats only after the ledger export succeeded
    os.makedirs(os.path.dirname(os.path.abspath(args.cursor_file)), exist_ok=True)
    with open(args.cursor_file, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(cursors, fh, indent=2, sort_keys=True)
        fh.write("\n")
    with open(args.stats_file, "w", encoding="utf-8") as fh:
        json.dump(stats, fh, indent=2, sort_keys=True)
    print(json.dumps({"by_kind": stats["by_kind"], "statuses": stats["statuses"], "fetch_error": fetch_error}, ensure_ascii=False))
    return 0 if not fetch_error else 1


if __name__ == "__main__":
    sys.exit(main())
