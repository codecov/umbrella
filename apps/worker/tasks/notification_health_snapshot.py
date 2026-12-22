import logging
import uuid
from datetime import UTC, datetime

from app import celery_app
from services.notification_health import (
    as_datetime,
    bucket_starts,
    build_snapshot,
    compute_bucket,
    latest_settled_bucket_end,
)
from shared.celery_config import notification_health_snapshot_task_name
from shared.config import get_config
from shared.helpers.redis import get_redis_connection
from shared.notification_health import (
    BUCKET_SECONDS,
    CURSOR_KEY,
    WINDOW_BUCKETS,
    read_buckets,
    write_bucket,
    write_snapshot,
)
from tasks.crontasks import CodecovCronTask

log = logging.getLogger(__name__)


def _config(key: str, default: int) -> int:
    return int(get_config("setup", "notification_health", key, default=default))


class NotificationHealthSnapshotTask(
    CodecovCronTask, name=notification_health_snapshot_task_name
):
    """
    Aggregates upload breadcrumbs into a Flue-style notification health
    snapshot for all customers and stores it in Redis.

    Each run only queries the buckets that settled since the last run
    (normally one 5-minute bucket), then rebuilds the window from the bucket
    aggregates already in Redis.
    """

    @classmethod
    def get_min_seconds_interval_between_executions(cls):
        return 240

    def run_cron_task(self, db_session, *args, **kwargs):
        redis = get_redis_connection()
        now = datetime.now(UTC)
        settle_seconds = _config("settle_seconds", 900)
        statement_timeout_ms = _config("statement_timeout_ms", 60_000)
        max_buckets_per_run = _config("max_buckets_per_run", 4)

        latest_end = latest_settled_bucket_end(now, settle_seconds)
        window = bucket_starts(latest_end)
        cursor = int(redis.get(CURSOR_KEY) or 0)
        pending = [start for start in window if start >= cursor][-max_buckets_per_run:]

        for start in pending:
            bucket = compute_bucket(
                as_datetime(start), now, statement_timeout_ms=statement_timeout_ms
            )
            write_bucket(redis, start, bucket)
            redis.set(CURSOR_KEY, start + BUCKET_SECONDS)

        buckets = read_buckets(redis, window)
        summary, repos, owners = build_snapshot(
            buckets,
            window_start=window[0],
            window_end=latest_end,
            generated_at=int(now.timestamp()),
            statement_timeout_ms=statement_timeout_ms,
        )
        write_snapshot(
            redis,
            summary,
            repos,
            owners,
            generation=f"{latest_end}-{uuid.uuid4().hex[:8]}",
        )
        log.info(
            "Wrote notification health snapshot",
            extra={
                "buckets_computed": len(pending),
                "buckets_in_window": len(buckets),
                "expected_buckets": WINDOW_BUCKETS,
                "repos": len(repos),
                "owners": len(owners),
            },
        )
        return {
            "buckets_computed": len(pending),
            "buckets_in_window": len(buckets),
            "repos": len(repos),
            "owners": len(owners),
        }


RegisteredNotificationHealthSnapshotTask = celery_app.register_task(
    NotificationHealthSnapshotTask()
)
notification_health_snapshot_task = celery_app.tasks[
    RegisteredNotificationHealthSnapshotTask.name
]
