import hmac
import json
import uuid
from hashlib import sha1, sha256
from unittest.mock import call, patch

import pytest
from freezegun import freeze_time
from rest_framework import status
from rest_framework.reverse import reverse
from rest_framework.test import APITestCase

from billing.tests.mocks import mock_all_plans_and_tiers
from codecov_auth.models import (
    GITHUB_APP_INSTALLATION_DEFAULT_NAME,
    GithubAppInstallation,
    Owner,
    Service,
)
from core.models import Repository
from shared.django_apps.codecov_auth.tests.factories import (
    AccountFactory,
    GithubAppInstallationFactory,
)
from shared.django_apps.core.tests.factories import (
    BranchFactory,
    CommitFactory,
    OwnerFactory,
    PullFactory,
    RepositoryFactory,
)
from shared.plan.constants import PlanName
from shared.utils.test_utils import mock_config_helper
from webhook_handlers.constants import (
    GitHubHTTPHeaders,
    GitHubWebhookEvents,
    WebhookHandlerErrorMessages,
)


class MockedSubscription:
    def __init__(self, status, plan_name, quantity):
        self.status = status
        self.plan = {
            "name": plan_name,
        }
        self.quantity = quantity

    def __getitem__(self, key):
        return getattr(self, key)


WEBHOOK_SECRET = b"testixik8qdauiab1yiffydimvi72ekq"
DEFAULT_APP_ID = 1234
AI_FEATURES_GH_APP_ID = 9999


class GithubWebhookHandlerTests(APITestCase):
    @pytest.fixture(scope="function", autouse=True)
    def inject_mocker(request, mocker):
        request.mocker = mocker

    @pytest.fixture(autouse=True)
    def mock_webhook_secret(self, mocker):
        mock_config_helper(mocker, configs={"github.webhook_secret": WEBHOOK_SECRET})

    @pytest.fixture(autouse=True)
    def mock_ai_features_app_id(self, mocker):
        mock_config_helper(
            mocker, configs={"github.ai_features_app_id": AI_FEATURES_GH_APP_ID}
        )

    @pytest.fixture(autouse=True)
    def mock_default_app_id(self, mocker):
        mock_config_helper(mocker, configs={"github.integration.id": DEFAULT_APP_ID})

    def _post_event_data(self, event, data={}, app_id=DEFAULT_APP_ID):
        return self.client.post(
            reverse("github-webhook"),
            **{
                GitHubHTTPHeaders.EVENT: event,
                GitHubHTTPHeaders.DELIVERY_TOKEN: uuid.UUID(int=5),
                GitHubHTTPHeaders.HOOK_INSTALLATION_TARGET_ID: app_id,
                GitHubHTTPHeaders.SIGNATURE_256: "sha256="
                + hmac.new(
                    WEBHOOK_SECRET,
                    json.dumps(data, separators=(",", ":")).encode("utf-8"),
                    digestmod=sha256,
                ).hexdigest(),
            },
            data=data,
            format="json",
        )

    def setUp(self):
        self.repo = RepositoryFactory(
            author=OwnerFactory(service=Service.GITHUB.value),
            service_id=12345,
            active=True,
        )

    def test_get_repo_paths_dont_crash(self):
        with self.subTest("with ownerid success"):
            self._post_event_data(
                event=GitHubWebhookEvents.REPOSITORY,
                data={
                    "action": "publicized",
                    "repository": {
                        "id": self.repo.service_id,
                        "owner": {"id": self.repo.author.service_id},
                    },
                },
            )

        with self.subTest("with not found owner"):
            self._post_event_data(
                event=GitHubWebhookEvents.REPOSITORY,
                data={
                    "action": "publicized",
                    "repository": {
                        "id": self.repo.service_id,
                        "owner": {"id": -239450},
                    },
                },
            )

        with self.subTest("with not found owner and not found repo"):
            self._post_event_data(
                event=GitHubWebhookEvents.REPOSITORY,
                data={
                    "action": "publicized",
                    "repository": {"id": -1948503, "owner": {"id": -239450}},
                },
            )

        with self.subTest("with owner and not found repo"):
            self._post_event_data(
                event=GitHubWebhookEvents.REPOSITORY,
                data={
                    "action": "publicized",
                    "repository": {
                        "id": -1948503,
                        "owner": {"id": self.repo.author.service_id},
                    },
                },
            )

    def test_ping_returns_pong_and_200(self):
        response = self._post_event_data(event=GitHubWebhookEvents.PING)
        assert response.status_code == status.HTTP_200_OK

    def test_repository_publicized_sets_private_false_and_activated_true(self):
        self.repo.private = True
        self.repo.activated = False
        self.repo.active = True
        self.repo.save()

        response = self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={"action": "publicized", "repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK

        self.repo.refresh_from_db()

        assert self.repo.private is False
        assert self.repo.activated is True
        assert self.repo.active is True

    def test_repository_privatized_sets_private_true_and_leaves_activated(self):
        self.repo.private = False
        self.repo.activated = True
        self.repo.active = True
        self.repo.save()

        response = self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={"action": "privatized", "repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK

        self.repo.refresh_from_db()

        assert self.repo.private is True
        assert self.repo.activated is True
        assert self.repo.active is True

    def test_repository_deleted_sets_deleted_activated_and_active(self):
        response = self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={"action": "deleted", "repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        assert self.repo.deleted is True
        assert self.repo.active is False
        assert self.repo.activated is False

    def _post_transfer(self, owner_id, login, name=None, repo_id=None):
        data = {
            "action": "transferred",
            "repository": {
                "id": repo_id if repo_id is not None else self.repo.service_id,
                "name": name or self.repo.name,
                "owner": {"id": owner_id, "login": login},
            },
        }
        return self._post_event_data(event=GitHubWebhookEvents.REPOSITORY, data=data)

    @patch("utils.shelter.ShelterPubsub.publish")
    def test_repository_transferred_moves_repo_to_new_owner(self, publish):
        new_owner = OwnerFactory(service=Service.GITHUB.value, service_id=999)
        old_ownerid = self.repo.author_id

        response = self._post_transfer(999, new_owner.username)

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        assert self.repo.author_id == new_owner.ownerid
        assert self.repo.author_id != old_ownerid
        publish.assert_called_with(
            {"type": "repo", "sync": "one", "id": self.repo.repoid}
        )

    @patch("utils.shelter.ShelterPubsub.publish")
    def test_repository_transferred_creates_unknown_new_owner(self, publish):
        response = self._post_transfer(4201409, "midea-lan")

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        assert self.repo.author.service_id == "4201409"
        assert self.repo.author.username == "midea-lan"
        publish.assert_any_call(
            {"type": "owner", "sync": "one", "id": self.repo.author_id}
        )
        publish.assert_any_call({"type": "repo", "sync": "one", "id": self.repo.repoid})

    def test_repository_transferred_applies_new_name(self):
        new_owner = OwnerFactory(service=Service.GITHUB.value, service_id=999)

        response = self._post_transfer(999, new_owner.username, name="renamed")

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        assert self.repo.author_id == new_owner.ownerid
        assert self.repo.name == "renamed"

    def test_repository_transferred_picks_oldest_source_repo(self):
        new_owner = OwnerFactory(service=Service.GITHUB.value, service_id=999)
        stale = RepositoryFactory(
            author=OwnerFactory(service=Service.GITHUB.value),
            service_id=self.repo.service_id,
        )

        response = self._post_transfer(999, new_owner.username)

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        stale.refresh_from_db()
        assert self.repo.author_id == new_owner.ownerid
        assert stale.author_id != new_owner.ownerid

    @patch("utils.shelter.ShelterPubsub.publish")
    def test_repository_transferred_replaces_empty_duplicate(self, publish):
        new_owner = OwnerFactory(service=Service.GITHUB.value, service_id=999)
        duplicate = RepositoryFactory(
            author=new_owner, name=self.repo.name, service_id=self.repo.service_id
        )
        publish.reset_mock()

        response = self._post_transfer(999, new_owner.username)

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        duplicate.refresh_from_db()
        assert self.repo.author_id == new_owner.ownerid
        assert duplicate.deleted is True
        assert duplicate.service_id != self.repo.service_id
        assert duplicate.name != self.repo.name
        publish.assert_any_call({"type": "repo", "sync": "one", "id": duplicate.repoid})
        publish.assert_any_call({"type": "repo", "sync": "one", "id": self.repo.repoid})

    @patch("utils.shelter.ShelterPubsub.publish")
    def test_repository_transferred_reports_duplicate_with_commits(self, publish):
        new_owner = OwnerFactory(service=Service.GITHUB.value, service_id=999)
        duplicate = RepositoryFactory(
            author=new_owner, name="duplicate", service_id=self.repo.service_id
        )
        CommitFactory(repository=duplicate)
        old_ownerid = self.repo.author_id
        publish.reset_mock()

        with self.assertLogs("webhook_handlers.views.github", "WARNING") as logs:
            response = self._post_transfer(999, new_owner.username)

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        assert self.repo.author_id == old_ownerid
        assert logs.records[0].colliding_repoids == [duplicate.repoid]
        publish.assert_not_called()

    def test_repository_transferred_replaces_empty_name_collision(self):
        new_owner = OwnerFactory(service=Service.GITHUB.value, service_id=999)
        stale = RepositoryFactory(author=new_owner, name=self.repo.name, service_id=1)

        response = self._post_transfer(999, new_owner.username)

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        stale.refresh_from_db()
        assert self.repo.author_id == new_owner.ownerid
        assert stale.deleted is True
        assert stale.name != self.repo.name

    @patch("utils.shelter.ShelterPubsub.publish")
    def test_repository_transferred_already_moved_is_noop(self, publish):
        new_owner = self.repo.author

        response = self._post_transfer(new_owner.service_id, new_owner.username)

        assert response.status_code == status.HTTP_200_OK
        publish.assert_not_called()

    def test_repository_transferred_updates_stale_owner_username(self):
        new_owner = OwnerFactory(
            service=Service.GITHUB.value, service_id=999, username="old-login"
        )

        response = self._post_transfer(999, "new-login")

        assert response.status_code == status.HTTP_200_OK
        new_owner.refresh_from_db()
        self.repo.refresh_from_db()
        assert new_owner.username == "new-login"
        assert self.repo.author_id == new_owner.ownerid

    def test_repository_transferred_clears_username_of_stale_owner(self):
        new_owner = OwnerFactory(
            service=Service.GITHUB.value, service_id=999, username="old-login"
        )
        stale_owner = OwnerFactory(service=Service.GITHUB.value, username="new-login")

        response = self._post_transfer(999, "new-login")

        assert response.status_code == status.HTTP_200_OK
        new_owner.refresh_from_db()
        stale_owner.refresh_from_db()
        self.repo.refresh_from_db()
        assert new_owner.username == "new-login"
        assert stale_owner.username is None
        assert self.repo.author_id == new_owner.ownerid

    def test_repository_transferred_ignores_deleted_repo(self):
        self.repo.deleted = True
        self.repo.save()
        old_ownerid = self.repo.author_id

        self._post_transfer(999, "newowner")

        self.repo.refresh_from_db()
        assert self.repo.author_id == old_ownerid

    def test_repository_transferred_creates_repo_new_to_codecov(self):
        new_owner = OwnerFactory(
            service=Service.GITHUB.value, service_id=999, integration_id=1
        )
        data = {
            "action": "transferred",
            "repository": {
                "id": 54321,
                "name": "brand-new",
                "private": False,
                "owner": {"id": 999, "login": new_owner.username},
            },
        }

        response = self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY, data=data
        )

        assert response.status_code == status.HTTP_200_OK
        assert Repository.objects.filter(
            author=new_owner, service_id="54321", name="brand-new"
        ).exists()

    def test_repository_transferred_unknown_repo_returns_not_found(self):
        response = self._post_transfer(999, "newowner", name="missing", repo_id=-1)

        assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_repository_transferred_invalid_payload(self):
        response = self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={"action": "transferred", "repository": {"id": 1}},
        )

        assert response.status_code == status.HTTP_400_BAD_REQUEST

    def test_repository_delete_renames_repo(self):
        self.repo.name = "testing"
        self.repo.save()
        assert self.repo.deleted == False

        other_repo = RepositoryFactory(
            name="testing",
            author=OwnerFactory(service=Service.GITHUB.value),
            service_id=67890,
            active=True,
        )

        response = self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={"action": "deleted", "repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        assert self.repo.deleted is True
        assert self.repo.name == "testing-deleted"

        # renaming the deleted repo allows the other repo to potentially be moved to a
        # new owner (uniqueness constraints would have prevented this otherwise)
        other_repo.author = self.repo.author
        other_repo.save()

    def test_delete_event_deletes_branch(self):
        branch = BranchFactory(repository=self.repo)

        response = self._post_event_data(
            event=GitHubWebhookEvents.DELETE,
            data={
                "ref": "refs/heads/" + branch.name,
                "ref_type": "branch",
                "repository": {"id": self.repo.service_id},
            },
        )

        assert response.status_code == status.HTTP_200_OK
        assert not self.repo.branches.filter(name=branch.name).exists()

    def test_http_delete_does_not_delete_branch(self):
        branch = BranchFactory(repository=self.repo)

        response = self.client.delete(
            reverse("github-webhook"),
            data={
                "ref": "refs/heads/" + branch.name,
                "ref_type": "branch",
                "repository": {"id": self.repo.service_id},
            },
            format="json",
        )

        assert response.status_code == status.HTTP_405_METHOD_NOT_ALLOWED
        assert self.repo.branches.filter(name=branch.name).exists()

    def test_public_sets_repo_private_false_and_activated_true(self):
        self.repo.private = True
        self.repo.activated = False
        self.repo.active = True
        self.repo.save()

        response = self._post_event_data(
            event=GitHubWebhookEvents.PUBLIC,
            data={"repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        assert self.repo.private is False
        assert self.repo.activated is True
        assert self.repo.active is True

    @patch("redis.Redis.sismember", lambda x, y, z: False)
    def test_push_updates_only_unmerged_commits_with_branch_name(self):
        commit1 = CommitFactory(merged=False, repository=self.repo)
        commit2 = CommitFactory(merged=False, repository=self.repo)

        merged_branch_name = "merged"
        unmerged_branch_name = "unmerged"

        merged_commit = CommitFactory(
            merged=True, repository=self.repo, branch=merged_branch_name
        )

        self._post_event_data(
            event=GitHubWebhookEvents.PUSH,
            data={
                "ref": "refs/heads/" + unmerged_branch_name,
                "repository": {"id": self.repo.service_id},
                "commits": [
                    {"id": commit1.commitid, "message": commit1.message},
                    {"id": commit2.commitid, "message": commit2.message},
                    {"id": merged_commit.commitid, "message": merged_commit.message},
                ],
            },
        )

        commit1.refresh_from_db()
        commit2.refresh_from_db()
        merged_commit.refresh_from_db()

        assert not commit1.merged
        assert not commit2.merged

        assert merged_commit.branch == merged_branch_name

    @patch("redis.Redis.sismember", lambda x, y, z: False)
    def test_push_updates_commit_on_default_branch(self):
        commit1 = CommitFactory(
            merged=False, repository=self.repo, branch="feature-branch"
        )
        commit2 = CommitFactory(
            merged=False, repository=self.repo, branch="feature-branch"
        )

        merged_branch_name = "merged"
        repo_branch = self.repo.branch

        merged_commit = CommitFactory(
            merged=True, repository=self.repo, branch=merged_branch_name
        )

        self._post_event_data(
            event=GitHubWebhookEvents.PUSH,
            data={
                "ref": "refs/heads/" + repo_branch,
                "repository": {"id": self.repo.service_id},
                "commits": [
                    {"id": commit1.commitid, "message": commit1.message},
                    {"id": commit2.commitid, "message": commit2.message},
                    {"id": merged_commit.commitid, "message": merged_commit.message},
                ],
            },
        )

        commit1.refresh_from_db()
        commit2.refresh_from_db()
        merged_commit.refresh_from_db()

        assert commit1.branch == repo_branch
        assert commit2.branch == repo_branch
        assert commit1.merged
        assert commit2.merged

        assert merged_commit.branch == merged_branch_name

    def test_push_exits_early_with_200_if_repo_not_active(self):
        self.repo.active = False
        self.repo.save()
        unmerged_commit = CommitFactory(repository=self.repo, merged=False)
        branch_name = "new-branch-name"

        response = self._post_event_data(
            event=GitHubWebhookEvents.PUSH,
            data={
                "ref": "refs/heads/" + branch_name,
                "repository": {"id": self.repo.service_id},
                "commits": [
                    {"id": unmerged_commit.commitid, "message": unmerged_commit.message}
                ],
            },
        )

        assert response.status_code == status.HTTP_200_OK

        unmerged_commit.refresh_from_db()
        assert unmerged_commit.branch != branch_name

    @patch("webhook_handlers.views.github.get_config")
    def test_push_exits_early_with_200_if_repo_name_is_ignored(self, get_config_mock):
        get_config_mock.side_effect = [WEBHOOK_SECRET.decode("utf-8"), [self.repo.name]]

        self.repo.save()
        unmerged_commit = CommitFactory(repository=self.repo, merged=False)
        branch_name = "new-branch-name"

        response = self._post_event_data(
            event=GitHubWebhookEvents.PUSH,
            data={
                "ref": "refs/heads/" + branch_name,
                "repository": {"id": self.repo.service_id},
                "commits": [
                    {"id": unmerged_commit.commitid, "message": unmerged_commit.message}
                ],
            },
        )

        assert response.status_code == status.HTTP_200_OK

        unmerged_commit.refresh_from_db()

        assert unmerged_commit.branch != branch_name

    def test_push_with_most_recent_commit(self):
        commit1 = CommitFactory(merged=False, repository=self.repo)
        commit2 = CommitFactory(merged=False, repository=self.repo)
        unmerged_branch_name = "unmerged"

        response = self._post_event_data(
            event=GitHubWebhookEvents.PUSH,
            data={
                "ref": "refs/heads/" + unmerged_branch_name,
                "repository": {"id": self.repo.service_id},
                "commits": [
                    {"id": commit1.commitid, "message": commit1.message},
                    {"id": commit2.commitid, "message": commit2.message},
                ],
            },
        )

        assert response.status_code == 200

    def test_push_when_repo_not_part_of_beta_set(self):
        commit1 = CommitFactory(merged=False, repository=self.repo)

        response = self._post_event_data(
            event=GitHubWebhookEvents.PUSH,
            data={
                "ref": "refs/heads/" + "derp",
                "repository": {"id": self.repo.service_id},
                "commits": [{"id": commit1.commitid, "message": commit1.message}],
            },
        )

        assert response.status_code == 200

    def test_push_when_ci_skipped(self):
        commit1 = CommitFactory(merged=False, repository=self.repo, message="[ci skip]")

        response = self._post_event_data(
            event=GitHubWebhookEvents.PUSH,
            data={
                "ref": "refs/heads/" + "derp",
                "repository": {"id": self.repo.service_id},
                "commits": [{"id": commit1.commitid, "message": commit1.message}],
            },
        )

        assert response.status_code == status.HTTP_200_OK
        assert response.data is None

    def test_status_exits_early_if_repo_not_active(self):
        self.repo.active = False
        self.repo.save()

        response = self._post_event_data(
            event=GitHubWebhookEvents.STATUS,
            data={"repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK
        assert response.data == WebhookHandlerErrorMessages.SKIP_NOT_ACTIVE

    def test_status_exits_early_for_codecov_statuses(self):
        response = self._post_event_data(
            event=GitHubWebhookEvents.STATUS,
            data={"context": "codecov/", "repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK
        assert response.data == WebhookHandlerErrorMessages.SKIP_CODECOV_STATUS

    def test_status_exits_early_for_pending_statuses(self):
        response = self._post_event_data(
            event=GitHubWebhookEvents.STATUS,
            data={"state": "pending", "repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK
        assert response.data == WebhookHandlerErrorMessages.SKIP_PENDING_STATUSES

    def test_status_exits_early_if_commit_not_complete(self):
        response = self._post_event_data(
            event=GitHubWebhookEvents.STATUS,
            data={
                "repository": {"id": self.repo.service_id},
                "sha": CommitFactory(repository=self.repo, state="pending").commitid,
            },
        )

        assert response.status_code == status.HTTP_200_OK
        assert response.data == WebhookHandlerErrorMessages.SKIP_PROCESSING

    @patch("services.task.TaskService.notify")
    def test_status_triggers_notify_task(self, notify_mock):
        commit = CommitFactory(repository=self.repo)
        response = self._post_event_data(
            event=GitHubWebhookEvents.STATUS,
            data={"repository": {"id": self.repo.service_id}, "sha": commit.commitid},
        )

        assert response.status_code == status.HTTP_200_OK
        notify_mock.assert_called_once_with(
            repoid=self.repo.repoid, commitid=commit.commitid
        )

    def test_pull_request_exits_early_if_repo_not_active(self):
        self.repo.active = False
        self.repo.save()

        response = self._post_event_data(
            event=GitHubWebhookEvents.PULL_REQUEST,
            data={"repository": {"id": self.repo.service_id}},
        )

        assert response.status_code == status.HTTP_200_OK
        assert response.data == WebhookHandlerErrorMessages.SKIP_NOT_ACTIVE

    @patch("services.task.TaskService.pulls_sync")
    def test_pull_request_triggers_pulls_sync_task_for_valid_actions(
        self, pulls_sync_mock
    ):
        pull = PullFactory(repository=self.repo)

        valid_actions = ["opened", "closed", "reopened", "synchronize"]

        for action in valid_actions:
            self._post_event_data(
                event=GitHubWebhookEvents.PULL_REQUEST,
                data={
                    "repository": {"id": self.repo.service_id},
                    "action": action,
                    "number": pull.pullid,
                },
            )

        pulls_sync_mock.assert_has_calls(
            [call(repoid=self.repo.repoid, pullid=pull.pullid)] * len(valid_actions)
        )

    @patch("services.task.TaskService.pulls_sync")
    def test_pull_request_ready_for_review_triggers_pulls_sync(self, pulls_sync_mock):
        pull = PullFactory(repository=self.repo)
        self._post_event_data(
            event=GitHubWebhookEvents.PULL_REQUEST,
            data={
                "repository": {"id": self.repo.service_id},
                "action": "ready_for_review",
                "number": pull.pullid,
            },
        )
        pulls_sync_mock.assert_called_once_with(
            repoid=self.repo.repoid, pullid=pull.pullid
        )

    def test_pull_request_updates_title_if_edited(self):
        pull = PullFactory(repository=self.repo)
        new_title = "brand new dang title"
        response = self._post_event_data(
            event=GitHubWebhookEvents.PULL_REQUEST,
            data={
                "repository": {"id": self.repo.service_id},
                "action": "edited",
                "number": pull.pullid,
                "pull_request": {"title": new_title},
            },
        )

        assert response.status_code == status.HTTP_200_OK

        pull.refresh_from_db()
        assert pull.title == new_title

    @freeze_time("2024-03-28T00:00:00")
    @patch("services.task.TaskService.refresh")
    def test_installation_creates_new_owner_if_dne_default_app(self, mock_refresh):
        username, service_id = "newuser", 123456

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": 4,
                    "repository_selection": "selected",
                    "account": {"id": service_id, "login": username},
                    "app_id": DEFAULT_APP_ID,
                },
                "repositories": [
                    {"id": "12321", "node_id": "R_kgDOG2tZYQ"},
                    {"id": "12343", "node_id": "R_kgDOG2tABC"},
                ],
                "sender": {"type": "User"},
            },
        )

        owner_set = Owner.objects.filter(
            service="github", service_id=service_id, username=username
        )

        assert owner_set.exists()

        owner = owner_set.first()
        assert owner.createstamp.isoformat() == "2024-03-28T00:00:00+00:00"

        ghapp_installations_set = GithubAppInstallation.objects.filter(
            owner_id=owner.ownerid
        )
        assert ghapp_installations_set.count() == 1
        installation = ghapp_installations_set.first()
        assert installation.installation_id == 4
        assert installation.app_id == DEFAULT_APP_ID
        assert installation.name == GITHUB_APP_INSTALLATION_DEFAULT_NAME
        assert installation.repository_service_ids == ["12321", "12343"]

        assert mock_refresh.call_count == 1
        _, kwargs = mock_refresh.call_args_list[0]
        # Because we throw these into a set we need to order them here
        # In practice it doesn't matter, but for the test it does.
        kwargs["repos_affected"].sort()
        assert kwargs == {
            "ownerid": owner.ownerid,
            "username": username,
            "sync_teams": False,
            "sync_repos": True,
            "using_integration": True,
            "repos_affected": [("12321", "R_kgDOG2tZYQ"), ("12343", "R_kgDOG2tABC")],
        }

    @patch("shared.events.amplitude.AmplitudeEventPublisher.publish")
    @patch("services.task.TaskService.refresh")
    def test_installation_publishes_amplitude_event_without_installer(
        self, mock_refresh, mock_amplitude_publish
    ):
        username, service_id = "newuser", 123456

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": 4,
                    "repository_selection": "selected",
                    "account": {"id": service_id, "login": username},
                    "app_id": DEFAULT_APP_ID,
                },
                "repositories": [
                    {"id": "12321", "node_id": "R_kgDOG2tZYQ"},
                    {"id": "12343", "node_id": "R_kgDOG2tABC"},
                ],
                "sender": {"type": "User"},
            },
        )

        owner_set = Owner.objects.filter(
            service="github", service_id=service_id, username=username
        )
        assert owner_set.exists()
        owner = owner_set.first()

        mock_amplitude_publish.assert_called_with(
            "App Installed",
            {
                "user_ownerid": owner.ownerid,
                "ownerid": owner.ownerid,
            },
        )

    @patch("shared.events.amplitude.AmplitudeEventPublisher.publish")
    @patch("services.task.TaskService.refresh")
    def test_installation_publishes_amplitude_event_with_installer(
        self, mock_refresh, mock_amplitude_publish
    ):
        installer = OwnerFactory(service="github", username="installer_username")

        username, service_id = "newuser", 123456

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": 4,
                    "repository_selection": "selected",
                    "account": {"id": service_id, "login": username},
                    "app_id": DEFAULT_APP_ID,
                },
                "repositories": [
                    {"id": "12321", "node_id": "R_kgDOG2tZYQ"},
                    {"id": "12343", "node_id": "R_kgDOG2tABC"},
                ],
                "sender": {"type": "User", "login": "installer_username"},
            },
        )

        owner_set = Owner.objects.filter(
            service="github", service_id=service_id, username=username
        )
        assert owner_set.exists()
        owner = owner_set.first()

        mock_amplitude_publish.assert_called_with(
            "App Installed",
            {
                "user_ownerid": installer.ownerid,
                "ownerid": owner.ownerid,
            },
        )

    @patch(
        "services.task.TaskService.refresh",
        lambda self,
        ownerid,
        username,
        sync_teams,
        sync_repos,
        using_integration,
        repos_affected: None,
    )
    def test_installation_creates_new_owner_if_dne_all_repos_non_default_app(self):
        username, service_id = "newuser", 123456

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": 4,
                    "repository_selection": "all",
                    "account": {"id": service_id, "login": username},
                    "app_id": 15,
                },
                "repositories": [
                    {"id": "12321", "node_id": "R_kgDOG2tZYQ"},
                    {"id": "12343", "node_id": "R_kgDOG2tABC"},
                ],
                "sender": {"type": "User"},
            },
        )

        owner_set = Owner.objects.filter(
            service="github", service_id=service_id, username=username
        )

        assert owner_set.exists()

        owner = owner_set.first()

        ghapp_installations_set = GithubAppInstallation.objects.filter(
            owner_id=owner.ownerid
        )
        assert ghapp_installations_set.count() == 1
        installation = ghapp_installations_set.first()
        assert installation.installation_id == 4
        assert installation.app_id == 15
        assert installation.name == "unconfigured_app"
        assert installation.repository_service_ids is None

    @patch(
        "services.task.TaskService.refresh",
        lambda self,
        ownerid,
        username,
        sync_teams,
        sync_repos,
        using_integration,
        repos_affected: None,
    )
    def test_installation_repositories_creates_new_owner_if_dne(self):
        username, service_id = "newuser", 123456

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION_REPOSITORIES,
            data={
                "installation": {
                    "id": 4,
                    "account": {"id": service_id, "login": username},
                    "app_id": 15,
                },
                "repository_selection": "all",
                "sender": {"type": "User"},
            },
        )

        owner_set = Owner.objects.filter(service="github", service_id=service_id)

        assert owner_set.exists()

        owner = owner_set.first()

        ghapp_installations_set = GithubAppInstallation.objects.filter(
            owner_id=owner.ownerid
        )
        assert ghapp_installations_set.count() == 1
        installation = ghapp_installations_set.first()
        assert installation.installation_id == 4
        assert installation.app_id == 15
        assert installation.name == "unconfigured_app"
        assert installation.repository_service_ids is None

    @patch(
        "services.task.TaskService.refresh",
        lambda self,
        ownerid,
        username,
        sync_teams,
        sync_repos,
        using_integration,
        repos_affected: None,
    )
    def test_installation_update_repos_existing_ghapp_installation(self):
        owner = OwnerFactory(service=Service.GITHUB.value)
        owner.save()
        installation = GithubAppInstallationFactory(
            owner=owner,
            repository_service_ids=["repo1", "repo2"],
            installation_id=4,
            app_id=15,
        )
        assert owner.github_app_installations.count() == 1

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": 4,
                    "repository_selection": "selected",
                    "account": {"id": owner.service_id, "login": owner.username},
                    "app_id": 15,
                },
                "repositories": [
                    {"id": "repo1", "node_id": "R_node1"},
                    {"id": "repo2", "node_id": "R_node2"},
                    {"id": "repo3", "node_id": "R_node3"},
                ],
                "sender": {"type": "User"},
            },
        )

        owner.refresh_from_db()
        installation.refresh_from_db()

        assert (
            owner.github_app_installations.count() == 1
        )  # no new installations created
        installation = owner.github_app_installations.first()
        assert installation.installation_id == 4
        # This installation changed names because it's not configured
        # AND doesn't have the default app id
        assert installation.name == "unconfigured_app"
        assert installation.repository_service_ids == ["repo1", "repo2", "repo3"]

    def test_installation_with_deleted_action_nulls_values(self):
        # Should set integration_id to null for owner,
        # and set using_integration=False and bot=null for repos
        owner = OwnerFactory(service=Service.GITHUB.value, integration_id=12)
        repo1 = RepositoryFactory(author=owner, using_integration=True, bot=owner)
        repo2 = RepositoryFactory(author=owner, using_integration=True, bot=owner)

        ghapp_installation = GithubAppInstallationFactory(
            installation_id=25,
            repository_service_ids=[repo1.service_id, repo2.service_id],
            owner=owner,
            app_id=DEFAULT_APP_ID,
        )
        ghapp_installation.save()

        assert owner.github_app_installations.exists()

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": 25,
                    "repository_selection": "selected",
                    "account": {"id": owner.service_id, "login": owner.username},
                    "app_id": DEFAULT_APP_ID,
                },
                "repositories": [
                    {"id": "12321", "node_id": "R_kgDOG2tZYQ"},
                    {"id": "12343", "node_id": "R_kgDOG2tABC"},
                ],
                "action": "deleted",
                "sender": {"type": "User"},
            },
        )

        owner.refresh_from_db()
        repo1.refresh_from_db()
        repo2.refresh_from_db()

        assert owner.integration_id is None
        assert repo1.using_integration == False
        assert repo2.using_integration == False

        assert repo1.bot is None
        assert repo2.bot is None

        assert not owner.github_app_installations.exists()

    @patch(
        "services.task.TaskService.refresh",
        lambda self,
        ownerid,
        username,
        sync_teams,
        sync_repos,
        using_integration,
        repos_affected: None,
    )
    def test_installation_repositories_update_existing_ghapp(self):
        owner = OwnerFactory(service=Service.GITHUB.value)
        repo1 = RepositoryFactory(author=owner)
        repo2 = RepositoryFactory(author=owner)
        installation = GithubAppInstallationFactory(
            owner=owner,
            repository_service_ids=[repo1.service_id],
            installation_id=12,
            pem_path="some_path",
        )
        owner.save()
        repo1.save()
        repo2.save()

        assert owner.github_app_installations.exists()
        assert installation.is_repo_covered_by_integration(repo2) is False

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION_REPOSITORIES,
            data={
                "installation": {
                    "id": installation.installation_id,
                    "repository_selection": "selected",
                    "account": {"id": owner.service_id, "login": owner.username},
                    "app_id": installation.app_id,
                },
                "repositories_added": [
                    {"id": repo2.service_id, "node_id": "R_xDOGxCAT"}
                ],
                "repositories_removed": [
                    {"id": repo1.service_id, "node_id": "R_xCATxCAT"}
                ],
                "repository_selection": "selected",
                "action": "added",
                "sender": {"type": "User"},
            },
        )

        installation.refresh_from_db()
        assert installation.installation_id == 12
        # This app is not the default app, but it's configured
        # So it should keep its name
        assert installation.app_id != DEFAULT_APP_ID
        assert (
            installation.name == GITHUB_APP_INSTALLATION_DEFAULT_NAME
        )  ### isn't this false?
        assert installation.repository_service_ids == [repo2.service_id]
        assert installation.is_repo_covered_by_integration(repo2) is True

    @patch(
        "services.task.TaskService.refresh",
        lambda self,
        ownerid,
        username,
        sync_teams,
        sync_repos,
        repos_affected,
        using_integration: None,
    )
    def test_installation_repositories_update_existing_ghapp_all_repos(self):
        owner = OwnerFactory(service=Service.GITHUB.value)
        repo1 = RepositoryFactory(author=owner)
        repo2 = RepositoryFactory(author=owner)
        installation = GithubAppInstallationFactory(
            owner=owner,
            repository_service_ids=[repo1.service_id],
            installation_id=12,
            app_id=DEFAULT_APP_ID,
        )

        assert owner.github_app_installations.exists()

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION_REPOSITORIES,
            data={
                "installation": {
                    "id": 12,
                    "repository_selection": "all",
                    "account": {"id": owner.service_id, "login": owner.username},
                    "app_id": DEFAULT_APP_ID,
                },
                "repositories_added": [
                    {"id": repo2.service_id, "node_id": "R_xCATxCAT"}
                ],
                "repositories_removed": [],
                "repository_selection": "all",
                "action": "added",
                "sender": {"type": "User"},
            },
        )

        installation.refresh_from_db()
        assert installation.installation_id == 12
        assert installation.repository_service_ids is None

    @patch(
        "services.task.TaskService.refresh",
        lambda self,
        ownerid,
        username,
        sync_teams,
        sync_repos,
        using_integration,
        repos_affected: None,
    )
    def test_installation_with_other_actions_does_not_set_owner_integration_id_if_none(
        self,
    ):
        installation_id = 44
        owner = OwnerFactory(service=Service.GITHUB.value, integration_id=None)

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": installation_id,
                    "repository_selection": "selected",
                    "account": {"id": owner.service_id, "login": owner.username},
                    "app_id": DEFAULT_APP_ID,
                },
                "repositories": [
                    {"id": "12321", "node_id": "R_kgDOG2tZYQ"},
                    {"id": "12343", "node_id": "R_kgDOG2tABC"},
                ],
                "action": "suspend",
                "sender": {"type": "User"},
            },
        )

        owner.refresh_from_db()
        assert owner.integration_id is None  # no longer set this during install

        ghapp_installations_set = GithubAppInstallation.objects.filter(
            owner_id=owner.ownerid
        )
        assert ghapp_installations_set.count() == 1
        installation = ghapp_installations_set.first()
        assert installation.installation_id == installation_id
        assert installation.app_id == DEFAULT_APP_ID
        assert installation.name == GITHUB_APP_INSTALLATION_DEFAULT_NAME
        assert installation.is_suspended == True
        assert installation.repository_service_ids == ["12321", "12343"]

    @patch("services.task.TaskService.refresh")
    def test_installation_trigger_refresh_with_other_actions(self, refresh_mock):
        owner = OwnerFactory(service=Service.GITHUB.value)

        self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": 11,
                    "repository_selection": "selected",
                    "account": {"id": owner.service_id, "login": owner.username},
                    "app_id": 15,
                },
                "action": "added",
                "sender": {"type": "User"},
                "repositories": [
                    {"id": "12321", "node_id": "R_kgDOG2tZYQ"},
                    {"id": "12343", "node_id": "R_kgDOG2tABC"},
                ],
            },
        )

        assert refresh_mock.call_count == 1
        _, kwargs = refresh_mock.call_args_list[0]
        # Because we throw these into a set we need to order them here
        # In practice it doesn't matter, but for the test it does.
        kwargs["repos_affected"].sort()
        assert kwargs == {
            "ownerid": owner.ownerid,
            "username": owner.username,
            "sync_teams": False,
            "sync_repos": True,
            "using_integration": True,
            "repos_affected": [("12321", "R_kgDOG2tZYQ"), ("12343", "R_kgDOG2tABC")],
        }

    @patch("sentry_sdk.capture_exception")
    @patch("services.task.TaskService.refresh")
    def test_installation_repositories_edge_case_add(self, mock_refresh, mock_sentry):
        username, service_id = "newuser", 123456

        existing_install = GithubAppInstallationFactory(
            app_id=DEFAULT_APP_ID,
            owner=OwnerFactory(service=Service.GITHUB.value),
        )
        owner_id_on_install = existing_install.owner_id

        # post from existing install on new Owner
        response = self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION_REPOSITORIES,
            data={
                "installation": {
                    "id": existing_install.installation_id,
                    "repository_selection": "all",
                    "account": {"id": service_id, "login": username},
                    "app_id": DEFAULT_APP_ID,
                },
                "repositories_added": [],
                "repositories_removed": [],
                "repository_selection": "all",
                "action": "added",
                "sender": {"type": "User"},
            },
        )

        # new owner is added to db
        owner_set = Owner.objects.filter(service="github", service_id=service_id)
        assert owner_set.exists()
        new_owner = owner_set.first()

        ghapp_installations_set = GithubAppInstallation.objects.filter(
            installation_id=existing_install.installation_id, app_id=DEFAULT_APP_ID
        )
        assert ghapp_installations_set.count() == 1
        installation = ghapp_installations_set.first()

        # existing_install is unchanged
        assert installation.owner_id == owner_id_on_install
        assert installation.owner_id != new_owner.ownerid
        # because of owner mismatch, exits early
        assert response.status_code == 200
        assert mock_refresh.call_count == 0

    @patch("services.task.TaskService.refresh")
    def test_organization_with_removed_action_removes_user_from_org_and_activated_user_list(
        self,
        mock_refresh,
    ):
        org = OwnerFactory(service_id="4321", service=Service.GITHUB.value)
        user = OwnerFactory(
            organizations=[org.ownerid], service_id="12", service=Service.GITHUB.value
        )
        org.plan_activated_users = [user.ownerid]
        org.save()

        self._post_event_data(
            event=GitHubWebhookEvents.ORGANIZATION,
            data={
                "action": "member_removed",
                "membership": {"user": {"id": user.service_id}},
                "organization": {"id": org.service_id},
            },
        )

        user.refresh_from_db()
        org.refresh_from_db()

        mock_refresh.assert_called_with(
            ownerid=user.ownerid,
            username=user.username,
            sync_teams=True,
            sync_repos=True,
            using_integration=False,
        )
        assert user.ownerid not in org.plan_activated_users

    @patch("services.task.TaskService.refresh")
    def test_organization_with_removed_action_removes_user_from_account(
        self,
        mock_refresh,
    ):
        org = OwnerFactory(service_id="4321", service=Service.GITHUB.value)
        account = AccountFactory(name="testaccount")
        org.account = account
        org.save()

        user = OwnerFactory(
            organizations=[org.ownerid], service_id="12", service=Service.GITHUB.value
        )
        org.plan_activated_users = [user.ownerid]
        org.save()

        account.activate_owner_user_onto_account(user)

        self._post_event_data(
            event=GitHubWebhookEvents.ORGANIZATION,
            data={
                "action": "member_removed",
                "membership": {"user": {"id": user.service_id}},
                "organization": {"id": org.service_id},
            },
        )

        user.refresh_from_db()
        org.refresh_from_db()

        mock_refresh.assert_called_with(
            ownerid=user.ownerid,
            username=user.username,
            sync_teams=True,
            sync_repos=True,
            using_integration=False,
        )
        assert user.ownerid not in org.plan_activated_users
        assert user.user not in account.users.all()

    def test_organization_member_removed_with_nonexistent_org_doesnt_crash(self):
        user = OwnerFactory(service_id="12", service=Service.GITHUB.value)

        response = self._post_event_data(
            event=GitHubWebhookEvents.ORGANIZATION,
            data={
                "action": "member_removed",
                "membership": {"user": {"id": user.service_id}},
                "organization": {"id": 65000},
            },
        )
        assert response.status_code == status.HTTP_400_BAD_REQUEST

    def test_organization_member_removed_with_nonexistent_or_nonactivated_member(self):
        mock_all_plans_and_tiers()
        org = OwnerFactory(
            service_id="4321",
            plan_activated_users=[50392],
            service=Service.GITHUB.value,
        )
        user = OwnerFactory(
            service_id="12", organizations=[60798], service=Service.GITHUB.value
        )

        response = self._post_event_data(
            event=GitHubWebhookEvents.ORGANIZATION,
            data={
                "action": "member_removed",
                "membership": {"user": {"id": user.service_id}},
                "organization": {"id": org.service_id},
            },
        )

        assert response.status_code == status.HTTP_200_OK

    def test_organization_member_removed_with_nonexistent_member_doesnt_crash(self):
        org = OwnerFactory(service_id="4321", service=Service.GITHUB.value)

        response = self._post_event_data(
            event=GitHubWebhookEvents.ORGANIZATION,
            data={
                "action": "member_removed",
                "membership": {"user": {"id": 101010}},
                "organization": {"id": org.service_id},
            },
        )
        assert response.status_code == status.HTTP_400_BAD_REQUEST

    @patch("services.billing.stripe.Subscription.retrieve")
    @patch("services.task.TaskService.sync_plans")
    def test_marketplace_purchase_triggers_sync_plans_task(
        self, sync_plans_mock, subscription_retrieve_mock
    ):
        sender = {"id": 545, "login": "buddy@guy.com"}
        action = "purchased"
        account = {"type": "Organization", "id": 54678, "login": "username"}
        subscription_retrieve_mock.return_value = None
        self._post_event_data(
            event=GitHubWebhookEvents.MARKETPLACE_PURCHASE,
            data={
                "action": action,
                "sender": sender,
                "marketplace_purchase": {"account": account},
            },
        )

        sync_plans_mock.assert_called_once_with(
            sender=sender, account=account, action=action
        )

    @patch("logging.Logger.warning")
    @patch("services.billing.stripe.Subscription.retrieve")
    @patch("services.task.TaskService.sync_plans")
    def test_marketplace_purchase_but_user_has_stripe_subscription(
        self, sync_plans_mock, subscription_retrieve_mock, log_warning_mock
    ):
        sender = {"id": 545, "login": "buddy@guy.com"}
        action = "purchased"
        account = {"type": "Organization", "id": 54678, "login": "username"}
        OwnerFactory(
            username=account["login"], service="github", stripe_subscription_id="abc"
        )
        quantity = 14
        plan = PlanName.CODECOV_PRO_MONTHLY.value
        subscription_retrieve_mock.return_value = MockedSubscription(
            "active", plan, quantity
        )
        self._post_event_data(
            event=GitHubWebhookEvents.MARKETPLACE_PURCHASE,
            data={
                "action": action,
                "sender": sender,
                "marketplace_purchase": {
                    "account": account,
                    "plan": {"name": "gh-marketplace"},
                    "unit_count": 200,
                },
            },
        )

        log_warning_mock.assert_called_with(
            "GHM webhook - user purchasing but has a Stripe Subscription",
            extra={
                "username": "username",
                "old_plan_name": plan,
                "old_plan_seats": quantity,
                "new_plan_name": "gh-marketplace",
                "new_plan_seats": 200,
            },
        )

        sync_plans_mock.assert_called_once_with(
            sender=sender, account=account, action=action
        )

    def test_signature_validation(self):
        response = self.client.post(
            reverse("github-webhook"),
            **{
                GitHubHTTPHeaders.EVENT: "",
                GitHubHTTPHeaders.DELIVERY_TOKEN: uuid.UUID(int=5),
                GitHubHTTPHeaders.SIGNATURE: "",
            },
            data={},
            format="json",
        )

        assert response.status_code == status.HTTP_403_FORBIDDEN

        response = self.client.post(
            reverse("github-webhook"),
            **{
                GitHubHTTPHeaders.EVENT: "",
                GitHubHTTPHeaders.DELIVERY_TOKEN: uuid.UUID(int=5),
                GitHubHTTPHeaders.SIGNATURE_256: "sha256="
                + hmac.new(
                    WEBHOOK_SECRET,
                    json.dumps({}, separators=(",", ":")).encode("utf-8"),
                    digestmod=sha256,
                ).hexdigest(),
            },
            data={},
            format="json",
        )

        assert response.status_code == status.HTTP_200_OK

        response = self.client.post(
            reverse("github-webhook"),
            **{
                GitHubHTTPHeaders.EVENT: "",
                GitHubHTTPHeaders.DELIVERY_TOKEN: uuid.UUID(int=5),
                GitHubHTTPHeaders.SIGNATURE: "sha1="
                + hmac.new(
                    WEBHOOK_SECRET,
                    json.dumps({}, separators=(",", ":")).encode("utf-8"),
                    digestmod=sha1,
                ).hexdigest(),
            },
            data={},
            format="json",
        )

        assert response.status_code == status.HTTP_200_OK

    @patch("webhook_handlers.views.github.get_config")
    def test_signature_validation_with_string_key(self, get_config_mock):
        # The hmac function requires a bytestring, and we're creating hmacs
        # throughout these tests so we've been using bytestrings. However,
        # `get_config` normally returns a UTF-8 string; make sure that still
        # works.
        get_config_mock.return_value = WEBHOOK_SECRET.decode("utf-8")
        response = self._post_event_data(event="", data={})
        assert response.status_code == status.HTTP_200_OK

    def test_member_removes_repo_permissions_if_member_removed(self):
        member = OwnerFactory(
            permission=[self.repo.repoid], service_id=6098, service=Service.GITHUB.value
        )
        self._post_event_data(
            event=GitHubWebhookEvents.MEMBER,
            data={
                "action": "removed",
                "member": {"id": member.service_id},
                "repository": {"id": self.repo.service_id},
            },
        )

        member.refresh_from_db()
        assert self.repo.repoid not in member.permission

    def test_member_doesnt_crash_if_member_permission_array_is_None(self):
        member = OwnerFactory(
            permission=None, service_id=6098, service=Service.GITHUB.value
        )
        self._post_event_data(
            event=GitHubWebhookEvents.MEMBER,
            data={
                "action": "removed",
                "member": {"id": member.service_id},
                "repository": {"id": self.repo.service_id},
            },
        )

    def test_member_doesnt_crash_if_member_didnt_have_permission(self):
        member = OwnerFactory(
            permission=[self.repo.service_id + 1],
            service_id=6098,
            service=Service.GITHUB.value,
        )
        self._post_event_data(
            event=GitHubWebhookEvents.MEMBER,
            data={
                "action": "removed",
                "member": {"id": member.service_id},
                "repository": {"id": self.repo.service_id},
            },
        )

    def test_member_doesnt_crash_if_member_dne(self):
        response = self._post_event_data(
            event=GitHubWebhookEvents.MEMBER,
            data={
                "action": "removed",
                "member": {"id": 604945829},  # some random number
                "repository": {"id": self.repo.service_id},
            },
        )

        assert response.status_code == 404

    def test_returns_404_if_repo_not_found(self):
        response = self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={"action": "publicized", "repository": {"id": -29384}},
        )

        assert response.status_code == status.HTTP_404_NOT_FOUND

    def test_repo_not_found_when_owner_has_integration_creates_repo(self):
        owner = OwnerFactory(
            integration_id=4850403, service_id=97968493, service=Service.GITHUB.value
        )
        self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={
                "action": "publicized",
                "repository": {
                    "id": 506003,
                    "name": "testrepo",
                    "private": False,
                    "default_branch": "master",
                    "owner": {"id": owner.service_id},
                },
            },
        )

        assert owner.repository_set.filter(name="testrepo").exists()

    def test_repo_creation_doesnt_crash_for_forked_repo(self):
        owner = OwnerFactory(
            integration_id=4850403, service_id=97968493, service=Service.GITHUB.value
        )
        self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={
                "action": "publicized",
                "repository": {
                    "id": 506003,
                    "name": "testrepo",
                    "private": False,
                    "default_branch": "master",
                    "owner": {"id": owner.service_id},
                    "fork": True,
                    "parent": {
                        "name": "mainrepo",
                        "language": "python",
                        "id": 7940284,
                        "private": False,
                        "default_branch": "master",
                        "owner": {"id": 8495712939, "login": "alogin"},
                    },
                },
            },
        )

        assert owner.repository_set.filter(name="testrepo").exists()

    def test_check_codecov_ai_auto_enabled_reviews_enabled(self):
        # Create an organization with AI PR review enabled
        org_with_ai_enabled = OwnerFactory(
            service=Service.GITHUB.value, yaml={"ai_pr_review": {"auto_review": True}}
        )

        response = self._post_event_data(
            event=GitHubWebhookEvents.PULL_REQUEST,
            data={
                "action": "pull_request",
                "repository": {
                    "id": 506003,
                    "name": "testrepo",
                    "private": False,
                    "default_branch": "main",
                    "owner": {"id": org_with_ai_enabled.service_id},
                    "fork": True,
                    "parent": {
                        "name": "mainrepo",
                        "language": "python",
                        "id": 7940284,
                        "private": False,
                        "default_branch": "main",
                        "owner": {"id": 8495712939, "login": "alogin"},
                    },
                },
            },
            app_id=AI_FEATURES_GH_APP_ID,
        )
        assert response.data == {"auto_review_enabled": True}

    def test_check_codecov_ai_auto_enabled_reviews_disabled(self):
        # Test with AI PR review disabled
        org_with_ai_disabled = OwnerFactory(
            service=Service.GITHUB.value, yaml={"ai_pr_review": {"auto_review": False}}
        )

        response = self._post_event_data(
            event=GitHubWebhookEvents.PULL_REQUEST,
            data={
                "action": "pull_request",
                "repository": {
                    "id": 506004,
                    "name": "testrepo2",
                    "private": False,
                    "default_branch": "main",
                    "owner": {"id": org_with_ai_disabled.service_id},
                },
            },
            app_id=AI_FEATURES_GH_APP_ID,
        )
        assert response.data == {"auto_review_enabled": False}

    def test_check_codecov_ai_auto_enabled_reviews_no_config(self):
        # Test with no yaml config
        org_with_no_config = OwnerFactory(service=Service.GITHUB.value, yaml={})

        response = self._post_event_data(
            event=GitHubWebhookEvents.PULL_REQUEST,
            data={
                "action": "pull_request",
                "repository": {
                    "id": 506005,
                    "name": "testrepo3",
                    "private": False,
                    "default_branch": "main",
                    "owner": {"id": org_with_no_config.service_id},
                },
            },
            app_id=AI_FEATURES_GH_APP_ID,
        )
        assert response.data == {"auto_review_enabled": False}

    def test_check_codecov_ai_auto_enabled_reviews_partial_config(self):
        # Test with partial yaml config
        org_with_partial_config = OwnerFactory(
            service=Service.GITHUB.value, yaml={"ai_pr_review": {}}
        )

        response = self._post_event_data(
            event=GitHubWebhookEvents.PULL_REQUEST,
            data={
                "action": "pull_request",
                "repository": {
                    "id": 506006,
                    "name": "testrepo4",
                    "private": False,
                    "default_branch": "main",
                    "owner": {"id": org_with_partial_config.service_id},
                },
            },
            app_id=AI_FEATURES_GH_APP_ID,
        )
        assert response.data == {"auto_review_enabled": False}

    def test_non_installation_event_processed_by_github(self):
        self.repo.private = True
        self.repo.activated = False
        self.repo.save()

        response = self._post_event_data(
            event=GitHubWebhookEvents.REPOSITORY,
            data={
                "action": "publicized",
                "repository": {
                    "id": self.repo.service_id,
                    "owner": {"id": self.repo.author.service_id},
                },
            },
        )
        assert response.status_code == status.HTTP_200_OK
        self.repo.refresh_from_db()
        assert self.repo.private is False
        assert self.repo.activated is True

    def test_installation_event_processed_even_without_owner(self):
        mock_all_plans_and_tiers()
        response = self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "installation": {
                    "id": 987,
                    "account": {"id": 123456, "login": "username"},
                    "app_id": 15,
                    "repository_selection": "all",
                },
                "sender": {"type": "User"},
            },
        )
        assert response.status_code == status.HTTP_200_OK

    @patch("webhook_handlers.views.github.log")
    def test_installation_with_null_account_returns_200_and_skips(self, mock_log):
        owner_count_before = Owner.objects.count()
        installation_count_before = GithubAppInstallation.objects.count()

        response = self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "action": "created",
                "installation": {
                    "id": 987,
                    "account": None,
                    "app_id": 332095,
                    "repository_selection": "all",
                },
                "sender": {"type": "User"},
            },
            app_id=332095,
        )

        assert response.status_code == status.HTTP_200_OK
        assert Owner.objects.count() == owner_count_before
        assert GithubAppInstallation.objects.count() == installation_count_before
        mock_log.warning.assert_called_once()
        assert (
            mock_log.warning.call_args.args[0]
            == "Ignoring installation webhook with missing account"
        )
        assert str(mock_log.warning.call_args.kwargs["extra"]["target_id"]) == "332095"
        assert mock_log.warning.call_args.kwargs["extra"]["app_id"] == 332095
        assert mock_log.warning.call_args.kwargs["extra"]["installation_id"] == 987
        assert mock_log.warning.call_args.kwargs["extra"]["action"] == "created"

    @patch("webhook_handlers.views.github.log")
    def test_installation_repositories_with_missing_account_returns_200(self, mock_log):
        response = self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION_REPOSITORIES,
            data={
                "action": "added",
                "installation": {
                    "id": 987,
                    "app_id": 2392721,
                },
                "repositories_added": [],
            },
            app_id=2392721,
        )

        assert response.status_code == status.HTTP_200_OK
        mock_log.warning.assert_called_once()
        assert str(mock_log.warning.call_args.kwargs["extra"]["target_id"]) == "2392721"
        assert mock_log.warning.call_args.kwargs["extra"]["app_id"] == 2392721
        assert (
            mock_log.warning.call_args.kwargs["extra"]["github_webhook_event"]
            == GitHubWebhookEvents.INSTALLATION_REPOSITORIES
        )

    @patch("webhook_handlers.views.github.log")
    def test_installation_with_null_installation_returns_200(self, mock_log):
        response = self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={
                "action": "created",
                "installation": None,
                "sender": {"type": "User"},
            },
            app_id=4242,
        )

        assert response.status_code == status.HTTP_200_OK
        mock_log.warning.assert_called_once()
        assert str(mock_log.warning.call_args.kwargs["extra"]["target_id"]) == "4242"
        assert mock_log.warning.call_args.kwargs["extra"]["app_id"] is None
        assert mock_log.warning.call_args.kwargs["extra"]["installation_id"] is None

    @patch("webhook_handlers.views.github.log")
    def test_installation_with_absent_installation_returns_200(self, mock_log):
        response = self._post_event_data(
            event=GitHubWebhookEvents.INSTALLATION,
            data={"action": "created", "sender": {"type": "User"}},
            app_id=4242,
        )

        assert response.status_code == status.HTTP_200_OK
        mock_log.warning.assert_called_once()
