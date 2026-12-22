import logging
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from django.db import connections, router, transaction

from shared.django_apps.upload_breadcrumbs.models import (
    Errors,
    Milestones,
    UploadBreadcrumb,
)
from shared.notification_health import (
    BUCKET_SECONDS,
    MAX_REPOS_PER_OWNER,
    MIN_SENT_FOR_SLOWEST_OWNER,
    MIN_SENT_FOR_SLOWEST_REPO,
    MIN_UNSUCCESSFUL_FOR_FAILING,
    TOP_N,
    WINDOW_BUCKETS,
    NotificationStats,
    Outcome,
    quantiles,
)

log = logging.getLogger(__name__)

# Another job or a retry will still send (or fail) the notification, so these
# don't decide a commit's outcome.
NON_TERMINAL_ERRORS = (
    Errors.INTERNAL_OTHER_JOB.value,
    Errors.INTERNAL_LOCK_ERROR.value,
    Errors.INTERNAL_RETRYING.value,
    Errors.INTERNAL_APP_RATE_LIMITED.value,
)

# How far before a bucket to look for a commit's first upload.
FIRST_UPLOAD_LOOKBACK = timedelta(hours=2)

BUCKET_COMMITS_SQL = """
WITH bucket_commits AS (
    SELECT DISTINCT repo_id, commit_sha
    FROM upload_breadcrumbs_uploadbreadcrumb
    WHERE created_at >= %(start)s AND created_at < %(end)s
      AND breadcrumb_data->>'milestone' = %(upload_milestone)s
      AND breadcrumb_data->>'error' IS NULL
),
crumbs AS (
    SELECT b.repo_id, b.commit_sha, b.created_at,
           b.breadcrumb_data->>'milestone' = %(upload_milestone)s
               AND b.breadcrumb_data->>'error' IS NULL AS is_upload,
           b.breadcrumb_data->>'milestone' = %(notify_milestone)s
               AND (b.breadcrumb_data->>'error' IS NULL
                    OR b.breadcrumb_data->>'error' <> ALL(%(non_terminal)s))
               AS is_notify,
           b.breadcrumb_data->>'milestone' = %(complete_milestone)s
               AND b.breadcrumb_data->>'error' IS NULL AS is_complete,
           b.breadcrumb_data->>'milestone' = %(trigger_milestone)s AS is_trigger,
           b.breadcrumb_data->>'error' AS error
    FROM upload_breadcrumbs_uploadbreadcrumb b
    JOIN bucket_commits c
      ON c.repo_id = b.repo_id AND c.commit_sha = b.commit_sha
    WHERE b.created_at >= %(lookback)s AND b.created_at < %(now)s
      AND b.breadcrumb_data->>'milestone' IN (
          %(upload_milestone)s,
          %(notify_milestone)s,
          %(complete_milestone)s,
          %(trigger_milestone)s
      )
),
ranked AS (
    SELECT *,
           max(created_at) FILTER (WHERE is_upload)
               OVER (PARTITION BY repo_id, commit_sha) AS last_upload_at
    FROM crumbs
),
commits AS (
    SELECT repo_id,
           min(created_at) FILTER (WHERE is_upload) AS first_upload_at,
           max(last_upload_at) AS last_upload_at,
           min(created_at) FILTER (
               WHERE is_notify AND error IS NULL AND created_at >= last_upload_at
           ) AS sent_at,
           (array_agg(error ORDER BY created_at DESC) FILTER (
               WHERE is_notify AND error IS NOT NULL AND created_at >= last_upload_at
           ))[1] AS last_error,
           bool_or(is_complete AND created_at >= last_upload_at) AS completed,
           bool_or(is_trigger AND created_at >= last_upload_at) AS triggered
    FROM ranked
    GROUP BY repo_id, commit_sha
    HAVING max(last_upload_at) < %(end)s
)
SELECT c.repo_id,
       r.ownerid,
       extract(epoch FROM c.sent_at - c.last_upload_at) AS latency,
       extract(epoch FROM c.sent_at - c.first_upload_at) AS first_upload_latency,
       c.last_error,
       c.completed,
       c.triggered
FROM commits c
LEFT JOIN repos r ON r.repoid = c.repo_id
"""

UPLOAD_ATTEMPTS_SQL = """
SELECT r.ownerid,
       coalesce(b.breadcrumb_data->>'error', 'none') AS error,
       count(*) AS attempts
FROM upload_breadcrumbs_uploadbreadcrumb b
LEFT JOIN repos r ON r.repoid = b.repo_id
WHERE b.created_at >= %(start)s AND b.created_at < %(end)s
  AND b.breadcrumb_data->>'endpoint' IS NOT NULL
  AND (b.breadcrumb_data->>'error' IS NOT NULL
       OR b.breadcrumb_data->>'milestone' = %(upload_milestone)s)
GROUP BY 1, 2
"""

REPO_NAMES_SQL = """
SELECT r.repoid, r.name, o.ownerid, o.username, o.service
FROM repos r
JOIN owners o ON o.ownerid = r.ownerid
WHERE r.repoid = ANY(%(ids)s)
"""

OWNER_NAMES_SQL = """
SELECT ownerid, username, service FROM owners WHERE ownerid = ANY(%(ids)s)
"""


@dataclass(frozen=True)
class EntityName:
    service: str
    owner: str
    repo: str = ""


def classify(
    latency: float | None,
    last_error: str | None,
    completed: bool = False,
    triggered: bool = False,
) -> Outcome:
    if latency is not None:
        return Outcome.SENT
    if last_error == Errors.SKIPPED_NOTIFICATIONS.value:
        return Outcome.SKIPPED
    if last_error:
        return Outcome.FAILED
    # The finisher skips notify without a breadcrumb when uploads are still
    # pending or the yaml defers it (manual_trigger, after_n_builds).
    if completed and not triggered:
        return Outcome.NOT_TRIGGERED
    return Outcome.NOT_NOTIFIED


def _read_alias() -> str:
    return router.db_for_read(UploadBreadcrumb)


def _fetch(sql: str, params: dict[str, Any], statement_timeout_ms: int) -> list[tuple]:
    alias = _read_alias()
    with transaction.atomic(using=alias):
        with connections[alias].cursor() as cursor:
            cursor.execute(
                "SELECT set_config('statement_timeout', %s, true)",
                [str(statement_timeout_ms)],
            )
            cursor.execute(sql, params)
            return cursor.fetchall()


def _seconds(value) -> float | None:
    return None if value is None else round(float(value), 1)


def compute_bucket(
    start: datetime, now: datetime, *, statement_timeout_ms: int
) -> dict[str, Any]:
    """Aggregate commits whose last upload falls in ``[start, start + BUCKET)``."""
    end = start + timedelta(seconds=BUCKET_SECONDS)
    params = {
        "start": start,
        "end": end,
        "lookback": start - FIRST_UPLOAD_LOOKBACK,
        "now": now,
        "upload_milestone": Milestones.WAITING_FOR_COVERAGE_UPLOAD.value,
        "notify_milestone": Milestones.NOTIFICATIONS_SENT.value,
        "complete_milestone": Milestones.UPLOAD_COMPLETE.value,
        "trigger_milestone": Milestones.NOTIFICATIONS_TRIGGERED.value,
        "non_terminal": list(NON_TERMINAL_ERRORS),
    }
    repos: dict[int, NotificationStats] = {}
    repo_owner: dict[int, int | None] = {}
    first_upload_latencies: list[float] = []
    for (
        repo_id,
        ownerid,
        latency,
        first_latency,
        last_error,
        completed,
        triggered,
    ) in _fetch(BUCKET_COMMITS_SQL, params, statement_timeout_ms):
        latency = _seconds(latency)
        outcome = classify(latency, last_error, bool(completed), bool(triggered))
        repos.setdefault(repo_id, NotificationStats()).add(outcome, last_error, latency)
        repo_owner[repo_id] = ownerid
        if outcome == Outcome.SENT and first_latency is not None:
            first_upload_latencies.append(_seconds(first_latency))

    upload_errors: dict[str, int] = defaultdict(int)
    owner_upload_errors: dict[int, dict[str, int]] = defaultdict(dict)
    for ownerid, error, attempts in _fetch(
        UPLOAD_ATTEMPTS_SQL, params, statement_timeout_ms
    ):
        upload_errors[error] += attempts
        if ownerid is not None and error != "none":
            owner_upload_errors[ownerid][error] = attempts

    return {
        "start": int(start.timestamp()),
        "evaluated_at": int(now.timestamp()),
        "repos": {
            str(repo_id): {"o": repo_owner[repo_id], **stats.to_bucket()}
            for repo_id, stats in repos.items()
        },
        "first_upload_latencies": first_upload_latencies,
        "uploads": {
            "errors": dict(upload_errors),
            "owners": {str(o): errors for o, errors in owner_upload_errors.items()},
        },
    }


def resolve_names(
    repo_ids: Iterable[int], owner_ids: Iterable[int], *, statement_timeout_ms: int
) -> tuple[dict[int, EntityName], dict[int, EntityName]]:
    repo_ids, owner_ids = sorted(set(repo_ids)), sorted(set(owner_ids))
    repos: dict[int, EntityName] = {}
    owners: dict[int, EntityName] = {}
    if repo_ids:
        for repoid, name, _, username, service in _fetch(
            REPO_NAMES_SQL, {"ids": repo_ids}, statement_timeout_ms
        ):
            repos[repoid] = EntityName(str(service), username or "", name or "")
    if owner_ids:
        for ownerid, username, service in _fetch(
            OWNER_NAMES_SQL, {"ids": owner_ids}, statement_timeout_ms
        ):
            owners[ownerid] = EntityName(str(service), username or "")
    return repos, owners


def _top(
    entities: dict[int, NotificationStats],
    summaries: dict[int, dict[str, Any]],
    *,
    slowest_min_sent: int,
) -> tuple[list[int], list[int]]:
    slowest = sorted(
        (i for i, s in entities.items() if s.sent >= slowest_min_sent),
        key=lambda i: summaries[i]["p95"] or 0,
        reverse=True,
    )[:TOP_N]
    failing = sorted(
        (
            i
            for i, s in entities.items()
            if s.unsuccessful >= MIN_UNSUCCESSFUL_FOR_FAILING
        ),
        key=lambda i: (entities[i].unsuccessful, entities[i].attempted),
        reverse=True,
    )[:TOP_N]
    return slowest, failing


def build_snapshot(
    buckets: dict[int, dict[str, Any]],
    *,
    window_start: int,
    window_end: int,
    generated_at: int,
    statement_timeout_ms: int,
) -> tuple[dict[str, Any], dict[int, dict[str, Any]], dict[int, dict[str, Any]]]:
    """Merge bucket aggregates into the window summary and per-entity stats."""
    repos: dict[int, NotificationStats] = {}
    repo_owner: dict[int, int | None] = {}
    first_upload_latencies: list[float] = []
    upload_attempts: dict[str, int] = defaultdict(int)
    owner_upload_errors: dict[int, dict[str, int]] = defaultdict(
        lambda: defaultdict(int)
    )

    for bucket in buckets.values():
        for repo_id, data in bucket["repos"].items():
            repo_id = int(repo_id)
            repos.setdefault(repo_id, NotificationStats()).merge(
                NotificationStats.from_bucket(data)
            )
            repo_owner[repo_id] = data.get("o")
        first_upload_latencies.extend(bucket.get("first_upload_latencies", []))
        uploads = bucket.get("uploads", {})
        for error, count in uploads.get("errors", {}).items():
            upload_attempts[error] += count
        for ownerid, errors in uploads.get("owners", {}).items():
            for error, count in errors.items():
                owner_upload_errors[int(ownerid)][error] += count

    owners: dict[int, NotificationStats] = {}
    owner_repos: dict[int, list[int]] = defaultdict(list)
    totals = NotificationStats()
    for repo_id, stats in repos.items():
        totals.merge(stats)
        ownerid = repo_owner.get(repo_id)
        if ownerid is None:
            continue
        owners.setdefault(ownerid, NotificationStats()).merge(stats)
        owner_repos[ownerid].append(repo_id)

    repo_summaries = {
        repo_id: {"ownerid": repo_owner.get(repo_id), **stats.to_summary()}
        for repo_id, stats in repos.items()
    }
    owner_summaries: dict[int, dict[str, Any]] = {}
    for ownerid in set(owners) | set(owner_upload_errors):
        stats = owners.get(ownerid, NotificationStats())
        repo_list = sorted(
            owner_repos.get(ownerid, []),
            key=lambda r: repos[r].commits,
            reverse=True,
        )
        owner_summaries[ownerid] = {
            **stats.to_summary(),
            "repo_count": len(repo_list),
            "repos": repo_list[:MAX_REPOS_PER_OWNER],
            "upload_errors": dict(owner_upload_errors.get(ownerid, {})),
        }

    slowest_repos, failing_repos = _top(
        repos, repo_summaries, slowest_min_sent=MIN_SENT_FOR_SLOWEST_REPO
    )
    slowest_owners, failing_owners = _top(
        owners, owner_summaries, slowest_min_sent=MIN_SENT_FOR_SLOWEST_OWNER
    )
    upload_error_owners = sorted(
        owner_upload_errors,
        key=lambda o: sum(owner_upload_errors[o].values()),
        reverse=True,
    )[:TOP_N]

    repo_names, owner_names = resolve_names(
        slowest_repos + failing_repos,
        slowest_owners + failing_owners + upload_error_owners,
        statement_timeout_ms=statement_timeout_ms,
    )

    def repo_entry(repo_id: int) -> dict[str, Any]:
        name = repo_names.get(repo_id, EntityName("", ""))
        return {
            "repoid": repo_id,
            "ownerid": repo_owner.get(repo_id),
            "service": name.service,
            "owner": name.owner,
            "repo": name.repo,
            **_top_fields(repo_summaries[repo_id]),
        }

    def owner_entry(ownerid: int) -> dict[str, Any]:
        name = owner_names.get(ownerid, EntityName("", ""))
        return {
            "ownerid": ownerid,
            "service": name.service,
            "owner": name.owner,
            **_top_fields(owner_summaries[ownerid]),
        }

    summary = {
        "generated_at": generated_at,
        "window_start": window_start,
        "window_end": window_end,
        "buckets": len(buckets),
        "expected_buckets": WINDOW_BUCKETS,
        "totals": totals.to_summary(),
        "latency_seconds": {
            "last_upload": quantiles(totals.latencies),
            "first_upload": quantiles(first_upload_latencies),
        },
        "upload_attempts": dict(upload_attempts),
        "top": {
            "slowest_repos": [repo_entry(r) for r in slowest_repos],
            "failing_repos": [repo_entry(r) for r in failing_repos],
            "slowest_owners": [owner_entry(o) for o in slowest_owners],
            "failing_owners": [owner_entry(o) for o in failing_owners],
            "upload_error_owners": [
                {
                    **owner_entry(o),
                    "upload_errors": dict(owner_upload_errors[o]),
                }
                for o in upload_error_owners
            ],
        },
    }
    summary["totals"].pop("errors", None)
    summary["failure_errors"] = totals.errors
    return summary, repo_summaries, owner_summaries


def _top_fields(stats: dict[str, Any]) -> dict[str, Any]:
    return {
        key: stats[key] for key in ("sent", "attempted", "unsuccessful", "p50", "p95")
    }


def bucket_starts(latest_end: int, count: int = WINDOW_BUCKETS) -> list[int]:
    return list(range(latest_end - count * BUCKET_SECONDS, latest_end, BUCKET_SECONDS))


def latest_settled_bucket_end(now: datetime, settle_seconds: int) -> int:
    settled = int(now.timestamp()) - settle_seconds
    return settled - settled % BUCKET_SECONDS


def as_datetime(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, tz=UTC)
