import fakeredis
import pytest

from database.models import CommitReport, Repository
from database.tests.factories import CommitFactory
from services.manual_trigger_marker import mark_manual_trigger_fired
from tasks.test_results_finisher import TestResultsFinisherTask
from tasks.tests.utils import ensure_hard_time_limit_task_is_numeric

MANUAL_TRIGGER_ON = {"codecov": {"notify": {"manual_trigger": True}}}
MANUAL_TRIGGER_OFF = {"codecov": {"notify": {"manual_trigger": False}}}


@pytest.fixture
def marker_redis(mocker):
    redis = fakeredis.FakeRedis()
    mocker.patch(
        "services.manual_trigger_marker.get_redis_connection", return_value=redis
    )
    return redis


class TestTestResultsFinisherTask:
    @pytest.mark.django_db
    def test_upload_finisher_ta_finish_upload(self, mocker, dbsession):
        ta_finish_upload = mocker.patch(
            "tasks.test_results_finisher.ta_finish_upload",
            return_value={
                "notify_attempted": True,
                "notify_succeeded": True,
                "queue_notify": False,
            },
        )

        commit = CommitFactory.create(
            message="hello world",
            commitid="cd76b0821854a780b60012aed85af0a8263004ad",
            repository__author__unencrypted_oauth_token="test-token",
            repository__author__username="test-user",
            repository__author__service="github",
            repository__name="test-repo",
        )
        dbsession.add(commit)
        dbsession.flush()

        current_report_row = CommitReport(
            commit_id=commit.id_, report_type="test_results"
        )
        dbsession.add(current_report_row)
        dbsession.flush()

        task = TestResultsFinisherTask()
        result = task.run_impl(
            dbsession,
            False,
            repoid=commit.repoid,
            commitid=commit.commitid,
            commit_yaml={},
        )

        assert result == {
            "notify_attempted": True,
            "notify_succeeded": True,
            "queue_notify": False,
        }

        assert ta_finish_upload.call_count == 1
        repo = dbsession.query(Repository).filter_by(repoid=commit.repoid).first()
        assert (
            dbsession,
            repo,
            commit,
            mocker.ANY,
        ) == ta_finish_upload.call_args[0]

    @pytest.mark.django_db
    @pytest.mark.parametrize(
        "commit_yaml,fired_for,queues_notify",
        [
            pytest.param({}, None, True, id="unset"),
            pytest.param(MANUAL_TRIGGER_OFF, None, True, id="false"),
            pytest.param(MANUAL_TRIGGER_ON, None, False, id="not-fired"),
            pytest.param(MANUAL_TRIGGER_ON, "this-commit", True, id="fired"),
            pytest.param(
                MANUAL_TRIGGER_ON, "other-commit", False, id="fired-for-other-commit"
            ),
        ],
    )
    def test_manual_trigger_controls_notify(
        self,
        mocker,
        dbsession,
        mock_redis,
        marker_redis,
        commit_yaml,
        fired_for,
        queues_notify,
    ):
        commit = CommitFactory.create()
        dbsession.add(commit)
        dbsession.flush()
        if fired_for:
            sha = commit.commitid if fired_for == "this-commit" else "0" * 40
            mark_manual_trigger_fired(commit.repoid, sha)

        notify = self._run_finisher(mocker, dbsession, commit, commit_yaml)

        assert notify.call_count == int(queues_notify)

    @pytest.mark.django_db
    @pytest.mark.parametrize("fires", ["inside-lock", "at-lock-release"])
    def test_manual_trigger_fires_while_finisher_holds_lock(
        self, mocker, dbsession, mock_redis, marker_redis, fires
    ):
        commit = CommitFactory.create()
        dbsession.add(commit)
        dbsession.flush()

        def fire(*args):
            mark_manual_trigger_fired(commit.repoid, commit.commitid)

        lock = mock_redis.lock.return_value
        if fires == "at-lock-release":
            lock.__exit__.side_effect = fire

        notify = self._run_finisher(
            mocker,
            dbsession,
            commit,
            MANUAL_TRIGGER_ON,
            during_finish=fire if fires == "inside-lock" else None,
        )

        lock.__exit__.assert_called_once()
        notify.assert_called_once()

    def _run_finisher(self, mocker, dbsession, commit, commit_yaml, during_finish=None):
        def finish(*args):
            if during_finish:
                during_finish()
            return {
                "notify_attempted": False,
                "notify_succeeded": True,
                "queue_notify": True,
            }

        mocker.patch("tasks.test_results_finisher.ta_finish_upload", side_effect=finish)
        mocked_app = mocker.patch.object(
            TestResultsFinisherTask,
            "app",
            tasks={"app.tasks.notify.Notify": mocker.MagicMock()},
        )
        task = TestResultsFinisherTask()
        ensure_hard_time_limit_task_is_numeric(mocker, task)
        task.run_impl(
            dbsession,
            False,
            repoid=commit.repoid,
            commitid=commit.commitid,
            commit_yaml=commit_yaml,
        )
        return mocked_app.tasks["app.tasks.notify.Notify"].apply_async
