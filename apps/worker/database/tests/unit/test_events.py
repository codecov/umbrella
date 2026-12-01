import gc
import json
import logging
import os

import pytest
from sqlalchemy.orm import Session

import database.events  # noqa: F401
from database.tests.factories import OwnerFactory, RepositoryFactory
from services.repository import upsert_author
from shared.plan.constants import DEFAULT_FREE_PLAN, PlanName
from tasks.github_marketplace import SyncPlansTask
from tasks.sync_repos import SyncReposTask


def _plan_change_records(caplog):
    return [r for r in caplog.records if r.message == "Owner plan changed"]


def _published_ids(publish, sync_type):
    messages = [json.loads(call.args[1]) for call in publish.call_args_list]
    return [m["id"] for m in messages if m["type"] == sync_type]


@pytest.fixture
def shelter_publish(mock_configuration, mocker, monkeypatch):
    # this prevents the pubsub SDK from trying to load credentials
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "localhost")
    mock_configuration.set_params(
        {
            "setup": {
                "shelter": {
                    "pubsub_project_id": "test-project-id",
                    "sync_repo_topic_id": "test-topic-id",
                    "enabled": True,
                }
            }
        }
    )
    return mocker.patch("google.cloud.pubsub_v1.PublisherClient.publish")


@pytest.fixture
def committing_session(engine):
    """Session whose commits end its root transaction, unlike `dbsession`."""
    connection = engine.connect()
    transaction = connection.begin()
    session = Session(bind=connection)
    yield session
    session.close()
    transaction.rollback()
    connection.close()


def test_shelter_repo_sync(dbsession, shelter_publish):
    repo = RepositoryFactory(
        repoid=91728376,
        name="test-123",
        author=OwnerFactory(ownerid=123),
        private=False,
    )
    dbsession.add(repo)
    dbsession.commit()

    # Synchronize object flush for history.deleted to be perceived by sqlalchemy
    dbsession.refresh(repo)

    # this triggers the publish via SQLAlchemy events (after_update)
    repo.name = "test-456"
    dbsession.commit()
    dbsession.refresh(repo)
    shelter_publish.assert_called_once_with(
        "projects/test-project-id/topics/test-topic-id",
        b'{"type": "repo", "sync": "one", "id": 91728376}',
    )

    # Does not trigger another publish with untracked field
    repo.message = "foo"
    dbsession.commit()
    dbsession.refresh(repo)
    assert len(_published_ids(shelter_publish, "repo")) == 1

    # Triggers call when owner is changed
    repo.author = OwnerFactory(ownerid=456)
    dbsession.commit()
    dbsession.refresh(repo)
    assert len(_published_ids(shelter_publish, "repo")) == 2

    # Triggers call when private is changed
    repo.private = True
    dbsession.commit()
    dbsession.refresh(repo)
    assert len(_published_ids(shelter_publish, "repo")) == 3


def test_shelter_repo_insert_sync_waits_for_commit(committing_session, shelter_publish):
    committing_session.add(
        RepositoryFactory(repoid=91728380, author=OwnerFactory(ownerid=790))
    )
    committing_session.flush()
    assert _published_ids(shelter_publish, "repo") == []

    committing_session.commit()
    shelter_publish.assert_any_call(
        "projects/test-project-id/topics/test-topic-id",
        b'{"type": "repo", "sync": "one", "id": 91728380}',
    )
    assert _published_ids(shelter_publish, "repo") == [91728380]


def test_shelter_repo_insert_sync_after_repo_is_garbage_collected(
    committing_session, shelter_publish
):
    committing_session.add(
        RepositoryFactory(repoid=91728381, author=OwnerFactory(ownerid=791))
    )
    committing_session.flush()
    gc.collect()

    committing_session.commit()
    assert _published_ids(shelter_publish, "repo") == [91728381]


def test_shelter_repo_insert_sync_skipped_on_rollback(
    committing_session, shelter_publish
):
    committing_session.add(
        RepositoryFactory(repoid=91728382, author=OwnerFactory(ownerid=792))
    )
    committing_session.flush()
    committing_session.rollback()
    committing_session.commit()

    assert _published_ids(shelter_publish, "repo") == []


def test_shelter_repo_insert_sync_skipped_on_savepoint_rollback(
    committing_session, shelter_publish
):
    owner = OwnerFactory(ownerid=793)
    committing_session.add(RepositoryFactory(repoid=91728383, author=owner))
    savepoint = committing_session.begin_nested()
    committing_session.add(RepositoryFactory(repoid=91728384, author=owner))
    committing_session.flush()
    savepoint.rollback()
    committing_session.commit()

    assert _published_ids(shelter_publish, "repo") == [91728383]


def test_shelter_owner_insert_sync_waits_for_commit(
    committing_session, shelter_publish
):
    committing_session.add(OwnerFactory(ownerid=777, username="new-org"))
    committing_session.flush()
    assert _published_ids(shelter_publish, "owner") == []

    committing_session.commit()
    shelter_publish.assert_called_once_with(
        "projects/test-project-id/topics/test-topic-id",
        b'{"type": "owner", "sync": "one", "id": 777}',
    )


def test_shelter_owner_insert_sync_waits_for_outer_commit(
    committing_session, shelter_publish
):
    owner = upsert_author(committing_session, "github", "7780", "upserted-org")
    assert _published_ids(shelter_publish, "owner") == []

    committing_session.commit()
    assert _published_ids(shelter_publish, "owner") == [owner.ownerid]


def test_shelter_owner_insert_sync_after_owner_is_garbage_collected(
    committing_session, shelter_publish
):
    ownerid = SyncReposTask().upsert_owner(
        committing_session, "github", "7781", "collected-org"
    )
    gc.collect()

    committing_session.commit()
    assert _published_ids(shelter_publish, "owner") == [ownerid]


def test_shelter_owner_insert_sync_skipped_on_rollback(
    committing_session, shelter_publish
):
    committing_session.add(OwnerFactory(ownerid=778, username="rolled-back-org"))
    committing_session.flush()
    committing_session.rollback()
    committing_session.commit()

    shelter_publish.assert_not_called()


def test_shelter_owner_insert_sync_skipped_on_savepoint_rollback(
    committing_session, shelter_publish
):
    committing_session.add(OwnerFactory(ownerid=779, username="kept-org"))
    savepoint = committing_session.begin_nested()
    committing_session.add(OwnerFactory(ownerid=780, username="savepoint-org"))
    committing_session.flush()
    savepoint.rollback()
    committing_session.commit()

    assert _published_ids(shelter_publish, "owner") == [779]


def test_shelter_owner_insert_without_username_is_skipped(
    committing_session, shelter_publish
):
    committing_session.add(OwnerFactory(ownerid=781, username=None))
    committing_session.commit()

    shelter_publish.assert_not_called()


def test_shelter_owner_insert_when_shelter_disabled(
    committing_session, shelter_publish, mock_configuration
):
    mock_configuration.set_params({"setup": {"shelter": {"enabled": False}}})

    committing_session.add(OwnerFactory(ownerid=782, username="other-org"))
    committing_session.commit()

    shelter_publish.assert_not_called()


def test_shelter_owner_username_set_after_expiry(dbsession, shelter_publish):
    owner = OwnerFactory(ownerid=783, username=None)
    dbsession.add(owner)
    dbsession.commit()

    owner.username = "late-org"
    dbsession.commit()

    assert _published_ids(shelter_publish, "owner") == [783]


def test_shelter_owner_username_unchanged_is_skipped(dbsession, shelter_publish):
    owner = OwnerFactory(ownerid=785, username="same-org")
    dbsession.add(owner)
    dbsession.commit()
    dbsession.refresh(owner)

    owner.username = "same-org"
    owner.name = "renamed"
    dbsession.commit()

    shelter_publish.assert_not_called()


def test_shelter_owner_username_cleared_is_skipped(dbsession, shelter_publish):
    owner = OwnerFactory(ownerid=784, username="taken-org")
    dbsession.add(owner)
    dbsession.commit()
    dbsession.refresh(owner)

    owner.username = None
    dbsession.commit()

    shelter_publish.assert_not_called()


def test_shelter_owner_username_sync(dbsession, mock_configuration, mocker):
    os.environ["PUBSUB_EMULATOR_HOST"] = "localhost"
    publish = mocker.patch("google.cloud.pubsub_v1.PublisherClient.publish")

    mock_configuration.set_params(
        {
            "setup": {
                "shelter": {
                    "pubsub_project_id": "test-project-id",
                    "sync_repo_topic_id": "test-topic-id",
                    "enabled": True,
                }
            }
        }
    )

    owner = OwnerFactory(ownerid=123, username="old-org", service="github")
    repos = [
        RepositoryFactory(
            repoid=91728378,
            name="example-repo-a",
            author=owner,
            private=False,
        ),
        RepositoryFactory(
            repoid=91728379,
            name="example-repo-b",
            author=owner,
            private=False,
        ),
    ]
    dbsession.add(owner)
    for repo in repos:
        dbsession.add(repo)
    dbsession.commit()
    publish.reset_mock()

    dbsession.refresh(owner)
    owner.username = "new-org"
    dbsession.commit()

    publish.assert_any_call(
        "projects/test-project-id/topics/test-topic-id",
        b'{"type": "owner", "sync": "one", "id": 123}',
    )
    repo_messages = {
        call.args[1]
        for call in publish.call_args_list
        if call.args[1].startswith(b'{"type": "repo"')
    }
    assert repo_messages == {
        b'{"type": "repo", "sync": "one", "id": 91728378}',
        b'{"type": "repo", "sync": "one", "id": 91728379}',
    }


def test_repo_sync_when_shelter_disabled(
    committing_session, mock_configuration, mocker
):
    # this prevents the pubsub SDK from trying to load credentials
    os.environ["PUBSUB_EMULATOR_HOST"] = "localhost"

    mock_configuration.set_params(
        {
            "setup": {
                "shelter": {
                    "pubsub_project_id": "test-project-id",
                    "sync_repo_topic_id": "test-topic-id",
                    "enabled": False,
                }
            }
        }
    )

    publish = mocker.patch("google.cloud.pubsub_v1.PublisherClient.publish")

    # Create new repo with shelter disabled
    repo = RepositoryFactory(repoid=91728377, name="test-789")
    committing_session.add(repo)
    committing_session.commit()

    # Verify no publish was called when shelter is disabled
    publish.assert_not_called()


def test_logs_github_marketplace_purchase(dbsession, mocker, caplog):
    owner = OwnerFactory(
        service="github",
        service_id="98765",
        plan=DEFAULT_FREE_PLAN,
        plan_user_count=1,
        stripe_customer_id="cus_123",
        stripe_subscription_id="sub_123",
    )
    dbsession.add(owner)
    dbsession.commit()
    dbsession.refresh(owner)
    mocker.patch("tasks.github_marketplace.stripe.Subscription.cancel")
    caplog.set_level(logging.INFO, logger="shared.plan.change_log")

    SyncPlansTask().create_or_update_plan(
        dbsession, mocker.MagicMock(), "98765", {"unit_count": 10}
    )
    dbsession.flush()

    (record,) = _plan_change_records(caplog)
    assert record.ownerid == owner.ownerid
    assert record.previous_plan == DEFAULT_FREE_PLAN
    assert record.new_plan == PlanName.GHM_PLAN_NAME.value
    assert record.previous_plan_user_count == 1
    assert record.new_plan_user_count == 10
    assert record.billing_provider == "github_marketplace"
    assert record.github_marketplace_account_id == "98765"
    assert record.stripe_customer_id == "cus_123"
    assert record.previous_stripe_subscription_id == "sub_123"
    assert record.new_stripe_subscription_id is None


def test_logs_github_marketplace_cancellation(dbsession, mocker, caplog):
    owner = OwnerFactory(
        service="github",
        service_id="98766",
        plan=PlanName.GHM_PLAN_NAME.value,
        plan_provider="github",
        plan_user_count=10,
    )
    dbsession.add(owner)
    dbsession.commit()
    dbsession.refresh(owner)
    caplog.set_level(logging.INFO, logger="shared.plan.change_log")

    SyncPlansTask().create_or_update_to_free_plan(
        dbsession, mocker.MagicMock(), "98766"
    )
    dbsession.flush()

    (record,) = _plan_change_records(caplog)
    assert record.previous_plan == PlanName.GHM_PLAN_NAME.value
    assert record.new_plan == DEFAULT_FREE_PLAN
    assert record.new_plan_user_count == 1
    assert record.billing_provider == "github_marketplace"
    assert record.github_marketplace_account_id == "98766"


def test_logs_github_marketplace_purchase_by_new_owner(dbsession, mocker, caplog):
    ghm_service = mocker.MagicMock()
    ghm_service.get_user.return_value = {
        "login": "new-org",
        "name": "New Org",
        "email": None,
    }
    caplog.set_level(logging.INFO, logger="shared.plan.change_log")

    SyncPlansTask().create_or_update_plan(
        dbsession, ghm_service, "98767", {"unit_count": 10}
    )
    dbsession.flush()

    (record,) = _plan_change_records(caplog)
    assert record.username == "new-org"
    assert record.previous_plan == DEFAULT_FREE_PLAN
    assert record.new_plan == PlanName.GHM_PLAN_NAME.value
    assert record.previous_plan_user_count == 1
    assert record.new_plan_user_count == 10
    assert record.github_marketplace_account_id == "98767"


def test_plan_log_uses_db_values_for_expired_attributes(dbsession, caplog):
    owner = OwnerFactory(plan=DEFAULT_FREE_PLAN, plan_user_count=4)
    dbsession.add(owner)
    dbsession.commit()
    caplog.set_level(logging.INFO, logger="shared.plan.change_log")

    owner.plan = DEFAULT_FREE_PLAN
    owner.plan_user_count = 4
    dbsession.commit()
    assert _plan_change_records(caplog) == []

    owner.plan_user_count = 6
    dbsession.commit()
    (record,) = _plan_change_records(caplog)
    assert record.previous_plan_user_count == 4
    assert record.new_plan_user_count == 6


def test_no_plan_log_for_unrelated_owner_update(dbsession, caplog):
    owner = OwnerFactory(plan=DEFAULT_FREE_PLAN)
    dbsession.add(owner)
    dbsession.commit()
    dbsession.refresh(owner)
    caplog.set_level(logging.INFO, logger="shared.plan.change_log")

    owner.name = "new name"
    owner.plan = DEFAULT_FREE_PLAN
    dbsession.flush()

    assert _plan_change_records(caplog) == []


def test_shelter_publish_failure_is_logged_as_error(
    committing_session, mock_configuration, mocker, monkeypatch, caplog
):
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "localhost")
    mock_configuration.set_params(
        {
            "setup": {
                "shelter": {
                    "pubsub_project_id": "test-project-id",
                    "sync_repo_topic_id": "test-topic-id",
                    "enabled": True,
                }
            }
        }
    )
    mocker.patch(
        "google.cloud.pubsub_v1.PublisherClient.publish",
        side_effect=RuntimeError("unavailable"),
    )
    caplog.set_level(logging.ERROR, logger="database.events")

    committing_session.add(
        RepositoryFactory(repoid=91728385, name="test-publish-failure")
    )
    committing_session.commit()

    assert any(
        r.message == "Failed to publish shelter sync message"
        and r.levelno == logging.ERROR
        for r in caplog.records
    )
