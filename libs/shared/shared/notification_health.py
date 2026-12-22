"""Notification health snapshot stored in Redis.

The worker's ``NotificationHealthSnapshotTask`` aggregates upload breadcrumbs
into one bucket per ``BUCKET_SECONDS`` and merges the last ``WINDOW_BUCKETS``
buckets into a snapshot. Readers (Django admin, parasol) only touch the
snapshot keys, so a page view or a Prometheus scrape never queries Postgres.

Keys (all under ``KEY_PREFIX``):

- ``bucket:<start_ts>``: JSON aggregates for one bucket, kept for
  ``BUCKET_TTL_SECONDS`` so a window can be rebuilt without re-querying.
- ``cursor``: end timestamp of the newest bucket already aggregated.
- ``summary``: JSON with global counts, latency quantiles and the top lists.
- ``repos`` / ``owners``: HASH of id -> JSON stats for the window.
- ``repos:by:<field>`` / ``owners:by:<field>``: ZSETs scoring every id by
  ``SORT_FIELDS`` so readers can paginate without loading the whole HASH.
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Literal

from redis import Redis

KEY_PREFIX = "notification_health"
SUMMARY_KEY = f"{KEY_PREFIX}:summary"
CURSOR_KEY = f"{KEY_PREFIX}:cursor"
BUCKET_KEY_PREFIX = f"{KEY_PREFIX}:bucket"

BUCKET_SECONDS = 300
WINDOW_BUCKETS = 12
BUCKET_TTL_SECONDS = 3 * 60 * 60
SNAPSHOT_TTL_SECONDS = 30 * 60

QUANTILES = (0.5, 0.9, 0.95, 0.99)
TOP_N = 25
MIN_SENT_FOR_SLOWEST_REPO = 3
MIN_SENT_FOR_SLOWEST_OWNER = 5
MIN_UNSUCCESSFUL_FOR_FAILING = 2
MAX_REPOS_PER_OWNER = 100

SORT_FIELDS = ("commits", "unsuccessful", "p95")

EntityKind = Literal["repos", "owners"]


class Outcome(StrEnum):
    SENT = "sent"
    FAILED = "failed"
    NOT_NOTIFIED = "not_notified"
    # Processing finished but the finisher chose not to notify (pending
    # uploads, manual_trigger, after_n_builds, ...).
    NOT_TRIGGERED = "not_triggered"
    SKIPPED = "skipped"


def bucket_key(start_ts: int) -> str:
    return f"{BUCKET_KEY_PREFIX}:{start_ts}"


def entity_key(kind: EntityKind) -> str:
    return f"{KEY_PREFIX}:{kind}"


def sort_key(kind: EntityKind, sort_field: str) -> str:
    return f"{KEY_PREFIX}:{kind}:by:{sort_field}"


def quantile(sorted_values: list[float], q: float) -> float | None:
    """Linear-interpolated quantile, matching Postgres ``percentile_cont``."""
    if not sorted_values:
        return None
    position = (len(sorted_values) - 1) * q
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return sorted_values[lower]
    weight = position - lower
    return sorted_values[lower] * (1 - weight) + sorted_values[upper] * weight


def quantiles(values: Iterable[float]) -> dict[str, float | None]:
    ordered = sorted(values)
    return {str(q): quantile(ordered, q) for q in QUANTILES}


@dataclass
class NotificationStats:
    sent: int = 0
    failed: int = 0
    not_notified: int = 0
    not_triggered: int = 0
    skipped: int = 0
    errors: dict[str, int] = field(default_factory=dict)
    latencies: list[float] = field(default_factory=list)

    def add(self, outcome: Outcome, error: str | None, latency: float | None) -> None:
        match outcome:
            case Outcome.SENT:
                self.sent += 1
                if latency is not None:
                    self.latencies.append(latency)
            case Outcome.FAILED:
                self.failed += 1
            case Outcome.NOT_NOTIFIED:
                self.not_notified += 1
            case Outcome.NOT_TRIGGERED:
                self.not_triggered += 1
            case Outcome.SKIPPED:
                self.skipped += 1
        if outcome == Outcome.FAILED and error:
            self.errors[error] = self.errors.get(error, 0) + 1

    def merge(self, other: NotificationStats) -> None:
        self.sent += other.sent
        self.failed += other.failed
        self.not_notified += other.not_notified
        self.not_triggered += other.not_triggered
        self.skipped += other.skipped
        for error, count in other.errors.items():
            self.errors[error] = self.errors.get(error, 0) + count
        self.latencies.extend(other.latencies)

    @property
    def commits(self) -> int:
        return (
            self.sent
            + self.failed
            + self.not_notified
            + self.not_triggered
            + self.skipped
        )

    @property
    def attempted(self) -> int:
        return self.sent + self.failed + self.not_notified

    @property
    def unsuccessful(self) -> int:
        return self.failed + self.not_notified

    @property
    def success_rate(self) -> float | None:
        return self.sent / self.attempted if self.attempted else None

    def to_bucket(self) -> dict[str, Any]:
        return {
            "s": self.sent,
            "f": self.failed,
            "n": self.not_notified,
            "t": self.not_triggered,
            "k": self.skipped,
            "e": self.errors,
            "l": self.latencies,
        }

    @classmethod
    def from_bucket(cls, data: Mapping[str, Any]) -> NotificationStats:
        return cls(
            sent=data.get("s", 0),
            failed=data.get("f", 0),
            not_notified=data.get("n", 0),
            not_triggered=data.get("t", 0),
            skipped=data.get("k", 0),
            errors=dict(data.get("e", {})),
            latencies=list(data.get("l", [])),
        )

    def to_summary(self) -> dict[str, Any]:
        latency = quantiles(self.latencies)
        return {
            "commits": self.commits,
            "sent": self.sent,
            "failed": self.failed,
            "not_notified": self.not_notified,
            "not_triggered": self.not_triggered,
            "skipped": self.skipped,
            "attempted": self.attempted,
            "unsuccessful": self.unsuccessful,
            "success_rate": self.success_rate,
            "errors": self.errors,
            "p50": latency["0.5"],
            "p90": latency["0.9"],
            "p95": latency["0.95"],
            "p99": latency["0.99"],
        }


def write_bucket(redis: Redis, start_ts: int, bucket: Mapping[str, Any]) -> None:
    redis.set(bucket_key(start_ts), json.dumps(bucket), ex=BUCKET_TTL_SECONDS)


def read_buckets(redis: Redis, starts: list[int]) -> dict[int, dict[str, Any]]:
    if not starts:
        return {}
    raw = redis.mget([bucket_key(start) for start in starts])
    return {
        start: json.loads(value)
        for start, value in zip(starts, raw)
        if value is not None
    }


def write_snapshot(
    redis: Redis,
    summary: Mapping[str, Any],
    repos: Mapping[int, Mapping[str, Any]],
    owners: Mapping[int, Mapping[str, Any]],
    *,
    generation: str,
    chunk_size: int = 1000,
) -> None:
    """Write the window snapshot, swapping it in atomically.

    Hashes and ZSETs are first built under generation-suffixed temporary keys
    (which can take many round trips for large windows), then renamed in one
    MULTI so readers never see a half-written snapshot.
    """
    renames: list[tuple[str, str]] = []
    for kind, entities in (("repos", repos), ("owners", owners)):
        final_keys = [entity_key(kind)] + [sort_key(kind, f) for f in SORT_FIELDS]
        tmp = {key: f"{key}:tmp:{generation}" for key in final_keys}
        items = list(entities.items())
        for offset in range(0, len(items), chunk_size):
            chunk = items[offset : offset + chunk_size]
            pipe = redis.pipeline(transaction=False)
            pipe.hset(
                tmp[entity_key(kind)],
                mapping={str(i): json.dumps(stats) for i, stats in chunk},
            )
            for sort_field in SORT_FIELDS:
                pipe.zadd(
                    tmp[sort_key(kind, sort_field)],
                    {str(i): stats.get(sort_field) or 0 for i, stats in chunk},
                )
            for key in tmp.values():
                pipe.expire(key, SNAPSHOT_TTL_SECONDS)
            pipe.execute()
        for key in final_keys:
            if items:
                renames.append((tmp[key], key))
            else:
                renames.append(("", key))

    pipe = redis.pipeline(transaction=True)
    for source, target in renames:
        if source:
            pipe.rename(source, target)
            pipe.expire(target, SNAPSHOT_TTL_SECONDS)
        else:
            pipe.delete(target)
    pipe.set(SUMMARY_KEY, json.dumps(summary), ex=SNAPSHOT_TTL_SECONDS)
    pipe.execute()


def read_summary(redis: Redis) -> dict[str, Any] | None:
    raw = redis.get(SUMMARY_KEY)
    return json.loads(raw) if raw else None


def count_entities(redis: Redis, kind: EntityKind) -> int:
    return redis.hlen(entity_key(kind))


def get_entities(
    redis: Redis, kind: EntityKind, ids: Iterable[int]
) -> list[tuple[int, dict[str, Any]]]:
    ids = [int(i) for i in ids]
    if not ids:
        return []
    raw = redis.hmget(entity_key(kind), [str(i) for i in ids])
    return [(i, json.loads(value)) for i, value in zip(ids, raw) if value is not None]


def page_entities(
    redis: Redis,
    kind: EntityKind,
    *,
    sort_field: str,
    descending: bool,
    start: int,
    stop: int,
) -> list[tuple[int, dict[str, Any]]]:
    """Entities ``[start, stop)`` ordered by ``sort_field`` (one of ``SORT_FIELDS``)."""
    if sort_field not in SORT_FIELDS:
        raise ValueError(f"Unsupported sort field: {sort_field}")
    if stop <= start:
        return []
    key = sort_key(kind, sort_field)
    if descending:
        ids = redis.zrevrange(key, start, stop - 1)
    else:
        ids = redis.zrange(key, start, stop - 1)
    return get_entities(redis, kind, [int(i) for i in ids])
