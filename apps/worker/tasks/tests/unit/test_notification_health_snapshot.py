from datetime import UTC, datetime, timedelta

import fakeredis
import pytest
from freezegun import freeze_time

import services.notification_health as service
import tasks.notification_health_snapshot as task_module
from celery_config import _beat_schedule
from shared.celery_config import notification_health_snapshot_task_name
from shared.django_apps.codecov_auth.tests.factories import OwnerFactory
from shared.django_apps.core.tests.factories import RepositoryFactory
from shared.django_apps.upload_breadcrumbs.models import UploadBreadcrumb
from shared.notification_health import (
    CURSOR_KEY,
    page_entities,
    read_buckets,
    read_summary,
)
from tasks.notification_health_snapshot import NotificationHealthSnapshotTask

pytestmark = pytest.mark.django_db

NOW = datetime(2026, 12, 21, 13, 17, 30, tzinfo=UTC)
# 15-minute settle delay -> newest settled bucket is [12:55, 13:00).
LATEST_END = int(datetime(2026, 12, 21, 13, 0, tzinfo=UTC).timestamp())


@pytest.fixture
def redis(mocker):
    server = fakeredis.FakeStrictRedis()
    mocker.patch.object(task_module, "get_redis_connection", return_value=server)
    return server


def _crumb(repo, sha, at, milestone, error=None):
    data = {"milestone": milestone, "endpoint": "du"}
    if error:
        data["error"] = error
    created = UploadBreadcrumb.objects.create(
        commit_sha=sha, repo_id=repo.repoid, breadcrumb_data=data
    )
    UploadBreadcrumb.objects.filter(id=created.id).update(created_at=at)


def test_min_interval():
    assert (
        NotificationHealthSnapshotTask.get_min_seconds_interval_between_executions()
        == 240
    )


def test_first_run_backfills_a_bounded_number_of_buckets(redis, mocker):
    repo = RepositoryFactory(author=OwnerFactory(), name="r")
    bucket_start = datetime.fromtimestamp(LATEST_END - 300, tz=UTC)
    _crumb(repo, "c1", bucket_start + timedelta(seconds=10), "wfcu")
    _crumb(repo, "c1", bucket_start + timedelta(seconds=70), "ns")
    spy = mocker.spy(task_module, "compute_bucket")

    with freeze_time(NOW):
        result = NotificationHealthSnapshotTask().run_cron_task(None)
        summary = read_summary(redis)
        top_by_p95 = page_entities(
            redis, "repos", sort_field="p95", descending=True, start=0, stop=10
        )

    assert result == {
        "buckets_computed": 4,
        "buckets_in_window": 4,
        "repos": 1,
        "owners": 1,
    }
    assert [call.args[0].timestamp() for call in spy.call_args_list] == [
        LATEST_END - 1200,
        LATEST_END - 900,
        LATEST_END - 600,
        LATEST_END - 300,
    ]
    assert int(redis.get(CURSOR_KEY)) == LATEST_END
    assert summary["window_end"] == LATEST_END
    assert summary["window_start"] == LATEST_END - 3600
    assert summary["buckets"] == 4
    assert summary["totals"]["sent"] == 1
    assert summary["latency_seconds"]["last_upload"]["0.95"] == 60.0
    assert top_by_p95[0][0] == repo.repoid


def test_next_run_only_computes_new_bucket(redis, mocker):
    with freeze_time(NOW):
        NotificationHealthSnapshotTask().run_cron_task(None)
    spy = mocker.spy(task_module, "compute_bucket")

    with freeze_time(NOW + timedelta(minutes=5)):
        result = NotificationHealthSnapshotTask().run_cron_task(None)

    assert [call.args[0].timestamp() for call in spy.call_args_list] == [LATEST_END]
    assert result["buckets_in_window"] == 5
    assert int(redis.get(CURSOR_KEY)) == LATEST_END + 300

    with freeze_time(NOW + timedelta(minutes=6)):
        result = NotificationHealthSnapshotTask().run_cron_task(None)
    assert result["buckets_computed"] == 0
    assert result["buckets_in_window"] == 5


def test_missing_buckets_outside_window_are_not_backfilled(redis, mocker):
    redis.set(CURSOR_KEY, LATEST_END - 10 * 3600)
    mocker.patch.object(
        task_module,
        "_config",
        side_effect=lambda key, default: 100
        if key == "max_buckets_per_run"
        else default,
    )
    with freeze_time(NOW):
        result = NotificationHealthSnapshotTask().run_cron_task(None)
        stored = read_buckets(redis, list(range(LATEST_END - 36000, LATEST_END, 300)))
    assert result["buckets_computed"] == 12
    assert sorted(stored) == list(range(LATEST_END - 3600, LATEST_END, 300))


def test_query_uses_statement_timeout(redis, mocker):
    execute = mocker.spy(service, "_fetch")
    with freeze_time(NOW):
        NotificationHealthSnapshotTask().run_cron_task(None)
    assert {call.args[2] for call in execute.call_args_list} == {60_000}


def test_beat_schedule_is_opt_in(mocker):
    assert "notification_health_snapshot" not in _beat_schedule()

    enabled = {("setup", "notification_health", "enabled")}
    real_get_config = task_module.get_config

    def fake_get_config(*path, default=None):
        if path in enabled:
            return True
        return real_get_config(*path, default=default)

    mocker.patch("celery_config.get_config", side_effect=fake_get_config)
    entry = _beat_schedule()["notification_health_snapshot"]
    assert entry["task"] == notification_health_snapshot_task_name
    assert entry["options"] == {"expires": 240}
