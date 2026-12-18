from unittest.mock import call, patch

from django.conf import settings
from django.test import override_settings
from django.urls import reverse
from rest_framework.test import APIClient

from billing.tests.mocks import mock_all_plans_and_tiers
from reports.models import ReportSession, RepositoryFlag, UploadFlagMembership
from services.task import TaskService
from shared.api_archive.archive import ArchiveService, MinioEndpoints
from shared.django_apps.core.tests.factories import CommitFactory, RepositoryFactory
from shared.django_apps.upload_breadcrumbs.models import (
    BreadcrumbData,
    Endpoints,
    Errors,
    Milestones,
)
from upload.views.upload_coverage import CanDoCoverageUploadsPermission


def test_get_repo(db):
    repository = RepositoryFactory(
        name="the_repo", author__username="codecov", author__service="github"
    )
    repository.save()
    repo_slug = f"{repository.author.username}::::{repository.name}"
    url = reverse(
        "new_upload.upload_coverage",
        args=[repository.author.service, repo_slug],
    )
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION="token " + repository.upload_token)
    response = client.post(url, {}, format="json")
    assert response.status_code == 400  # Bad request due to missing required fields
    assert "commitid" in response.json()


@patch("services.task.TaskService.upload")
def test_get_repo_not_found(upload, db):
    repository = RepositoryFactory(
        name="the_repo", author__username="codecov", author__service="github"
    )
    repo_slug = "codecov::::wrong-repo-name"
    url = reverse(
        "new_upload.upload_coverage",
        args=[repository.author.service, repo_slug],
    )
    client = APIClient()
    response = client.post(url, {}, format="json")
    assert response.status_code == 401
    assert response.json() == {"detail": "Not valid tokenless upload"}
    assert not upload.called


def test_deactivated_repo(db, mocker):
    mock_upload_breadcrumb = mocker.patch.object(TaskService, "upload_breadcrumb")
    repository = RepositoryFactory(
        name="the_repo",
        author__username="codecov",
        author__service="github",
        active=True,
        activated=False,
    )
    repository.save()
    repo_slug = f"{repository.author.username}::::{repository.name}"
    url = reverse(
        "new_upload.upload_coverage",
        args=[repository.author.service, repo_slug],
    )
    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION="token " + repository.upload_token)
    response = client.post(url, {"commitid": "abc123"}, format="json")
    assert response.status_code == 400
    assert "This repository is deactivated" in str(response.json())
    mock_upload_breadcrumb.assert_has_calls(
        [
            call(
                commit_sha="abc123",
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.FETCHING_COMMIT_DETAILS,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                ),
            ),
            call(
                commit_sha="abc123",
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.FETCHING_COMMIT_DETAILS,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                    error=Errors.REPO_DEACTIVATED,
                ),
            ),
        ]
    )


def test_public_deactivated_repo_upload_succeeds(db, mocker):
    mock_all_plans_and_tiers()
    mocker.patch.object(
        CanDoCoverageUploadsPermission, "has_permission", return_value=True
    )
    mocker.patch(
        "shared.storage.MinioStorageService.create_presigned_put",
        return_value="presigned put",
    )
    mocker.patch("upload.views.uploads.trigger_upload_task", return_value=True)
    mocker.patch("shared.events.amplitude.AmplitudeEventPublisher.publish")
    mocker.patch.object(TaskService, "upload_breadcrumb")

    repository = RepositoryFactory(
        name="the_repo",
        author__username="codecov",
        author__service="github",
        private=False,
        active=True,
        activated=False,
    )
    commit = CommitFactory(repository=repository)
    client = APIClient()
    client.force_authenticate(user=repository.author)
    url = reverse(
        "new_upload.upload_coverage",
        args=[
            repository.author.service,
            f"{repository.author.username}::::{repository.name}",
        ],
    )
    response = client.post(
        url,
        {
            "ci_service": "ci_service",
            "code": "default",
            "commitid": commit.commitid,
            "flags": ["flag1"],
            "job_code": "job_code",
            "version": "version",
        },
        format="json",
    )

    assert response.status_code == 201, response.json()
    repository.refresh_from_db()
    assert repository.activated is True
    assert repository.active is True


def test_upload_coverage_with_errors(db, mocker):
    mock_all_plans_and_tiers()
    mock_upload_breadcrumb = mocker.patch.object(TaskService, "upload_breadcrumb")
    repository = RepositoryFactory()
    repo_slug = f"{repository.author.username}::::{repository.name}"
    url = reverse(
        "new_upload.upload_coverage",
        args=[repository.author.service, repo_slug],
    )

    client = APIClient()
    client.credentials(HTTP_AUTHORIZATION="token " + repository.upload_token)

    # Missing required fields
    response = client.post(url, {}, format="json")
    assert response.status_code == 400
    assert "commitid" in response.json()
    mock_upload_breadcrumb.assert_not_called()

    # Invalid code option
    response = client.post(
        url,
        {"commitid": "abc123", "code": "blah"},
        format="json",
    )
    assert response.status_code == 400
    assert "code" in response.json()
    report_calls = [
        call(
            commit_sha="abc123",
            repo_id=repository.repoid,
            breadcrumb_data=BreadcrumbData(
                milestone=Milestones.FETCHING_COMMIT_DETAILS,
                endpoint=Endpoints.UPLOAD_COVERAGE,
            ),
        ),
        call(
            commit_sha="abc123",
            repo_id=repository.repoid,
            breadcrumb_data=BreadcrumbData(
                milestone=Milestones.PREPARING_FOR_REPORT,
                endpoint=Endpoints.UPLOAD_COVERAGE,
            ),
        ),
        call(
            commit_sha="abc123",
            repo_id=repository.repoid,
            breadcrumb_data=BreadcrumbData(
                milestone=Milestones.PREPARING_FOR_REPORT,
                endpoint=Endpoints.UPLOAD_COVERAGE,
                error=Errors.BAD_REQUEST,
            ),
        ),
    ]
    mock_upload_breadcrumb.assert_has_calls(report_calls)

    # Invalid flag format
    response = client.post(
        url, {"commitid": "abc1234", "flags": "not-a-list"}, format="json"
    )
    assert response.status_code == 400
    assert "flags" in response.json()
    mock_upload_breadcrumb.assert_has_calls(
        report_calls
        + [
            call(
                commit_sha="abc1234",
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.FETCHING_COMMIT_DETAILS,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                ),
            ),
            call(
                commit_sha="abc1234",
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.PREPARING_FOR_REPORT,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                ),
            ),
            call(
                commit_sha="abc1234",
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.WAITING_FOR_COVERAGE_UPLOAD,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                    error=Errors.BAD_REQUEST,
                ),
            ),
        ]
    )


def test_upload_coverage_post(db, mocker):
    mock_all_plans_and_tiers()
    mocker.patch.object(
        CanDoCoverageUploadsPermission, "has_permission", return_value=True
    )
    presigned_put_mock = mocker.patch(
        "shared.storage.MinioStorageService.create_presigned_put",
        return_value="presigned put",
    )
    upload_task_mock = mocker.patch(
        "upload.views.uploads.trigger_upload_task", return_value=True
    )
    amplitude_mock = mocker.patch(
        "shared.events.amplitude.AmplitudeEventPublisher.publish"
    )
    mock_upload_breadcrumb = mocker.patch.object(TaskService, "upload_breadcrumb")

    repository = RepositoryFactory(
        name="the_repo1", author__username="codecov", author__service="github"
    )
    commit = CommitFactory(repository=repository)
    repository.save()
    commit.save()

    owner = repository.author
    client = APIClient()
    client.force_authenticate(user=owner)
    repo_slug = f"{repository.author.username}::::{repository.name}"
    url = reverse(
        "new_upload.upload_coverage",
        args=[repository.author.service, repo_slug],
    )
    response = client.post(
        url,
        {
            "branch": "branch",
            "ci_service": "ci_service",
            "ci_url": "ci_url",
            "cli_args": "blah",
            "code": "default",
            "commitid": commit.commitid,
            "flags": ["flag1", "flag2"],
            "job_code": "job_code",
            "version": "version",
        },
        format="json",
    )
    response_json = response.json()
    upload = ReportSession.objects.filter(
        report__commit=commit,
        report__code=None,
        upload_extras={"format_version": "v1"},
    ).first()
    assert response.status_code == 201
    assert all(
        x in response_json.keys()
        for x in ["external_id", "created_at", "raw_upload_location", "url"]
    )
    assert (
        response_json.get("url")
        == f"{settings.CODECOV_DASHBOARD_URL}/{repository.author.service}/{repository.author.username}/{repository.name}/commit/{commit.commitid}"
    )
    amplitude_mock.assert_called_with(
        "Repository Activated",
        {
            "user_ownerid": commit.author.ownerid,
            "ownerid": commit.repository.author.ownerid,
            "repoid": commit.repository.repoid,
            "commitid": commit.id,
            "pullid": commit.pullid,
            "upload_type": "Coverage report",
        },
    )

    assert ReportSession.objects.filter(
        report__commit=commit,
        report__code=None,
        upload_extras={"format_version": "v1"},
    ).exists()
    assert RepositoryFlag.objects.filter(
        repository_id=repository.repoid, flag_name="flag1"
    ).exists()
    assert RepositoryFlag.objects.filter(
        repository_id=repository.repoid, flag_name="flag2"
    ).exists()
    flag1 = RepositoryFlag.objects.filter(
        repository_id=repository.repoid, flag_name="flag1"
    ).first()
    flag2 = RepositoryFlag.objects.filter(
        repository_id=repository.repoid, flag_name="flag2"
    ).first()
    assert UploadFlagMembership.objects.filter(
        report_session_id=upload.id, flag_id=flag1.id
    ).exists()
    assert UploadFlagMembership.objects.filter(
        report_session_id=upload.id, flag_id=flag2.id
    ).exists()
    assert list(upload.flags.order_by("id")) == [flag1, flag2]

    archive_service = ArchiveService(repository)
    assert upload.storage_path == MinioEndpoints.raw_with_upload_id.get_path(
        version="v4",
        date=upload.created_at.strftime("%Y-%m-%d"),
        repo_hash=archive_service.storage_hash,
        commit_sha=commit.commitid,
        reportid=upload.report.external_id,
        uploadid=upload.external_id,
    )
    presigned_put_mock.assert_called_with("archive", upload.storage_path, 10)
    upload_task_mock.assert_called()
    mock_upload_breadcrumb.assert_has_calls(
        [
            call(
                commit_sha=commit.commitid,
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.FETCHING_COMMIT_DETAILS,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                    uploader="codecov-cli-version",
                ),
            ),
            call(
                commit_sha=commit.commitid,
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.COMMIT_PROCESSED,
                ),
            ),
            call(
                commit_sha=commit.commitid,
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.PREPARING_FOR_REPORT,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                    uploader="codecov-cli-version",
                ),
            ),
            call(
                commit_sha=commit.commitid,
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.WAITING_FOR_COVERAGE_UPLOAD,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                    uploader="codecov-cli-version",
                ),
            ),
        ]
    )


@override_settings(SHELTER_SHARED_SECRET="shelter-shared-secret")
def test_upload_coverage_post_shelter(db, mocker):
    mock_all_plans_and_tiers()
    mocker.patch.object(
        CanDoCoverageUploadsPermission, "has_permission", return_value=True
    )
    presigned_put_mock = mocker.patch(
        "shared.storage.MinioStorageService.create_presigned_put",
        return_value="presigned put",
    )
    upload_task_mock = mocker.patch(
        "upload.views.uploads.trigger_upload_task", return_value=True
    )
    mock_upload_breadcrumb = mocker.patch.object(TaskService, "upload_breadcrumb")

    repository = RepositoryFactory(
        name="the_repo", author__username="codecov", author__service="github"
    )
    commit = CommitFactory(repository=repository)
    repository.save()
    commit.save()

    owner = repository.author
    client = APIClient()
    client.force_authenticate(user=owner)
    repo_slug = f"{repository.author.username}::::{repository.name}"
    url = reverse(
        "new_upload.upload_coverage",
        args=[repository.author.service, repo_slug],
    )
    response = client.post(
        url,
        {
            "branch": "branch",
            "ci_service": "ci_service",
            "ci_url": "ci_url",
            "code": "default",
            "commitid": commit.commitid,
            "flags": ["flag1", "flag2"],
            "job_code": "job_code",
            "storage_path": "shelter/test/path.txt",
            "version": "version",
        },
        headers={
            "X-Shelter-Token": "shelter-shared-secret",
            "User-Agent": "codecov-cli/0.4.7",
        },
        format="json",
    )
    response_json = response.json()
    upload = ReportSession.objects.filter(
        report__commit=commit,
        report__code=None,
        upload_extras={"format_version": "v1"},
    ).first()
    assert response.status_code == 201
    assert all(
        x in response_json.keys()
        for x in ["external_id", "created_at", "raw_upload_location", "url"]
    )
    assert (
        response_json.get("url")
        == f"{settings.CODECOV_DASHBOARD_URL}/{repository.author.service}/{repository.author.username}/{repository.name}/commit/{commit.commitid}"
    )

    assert ReportSession.objects.filter(
        report__commit=commit,
        report__code=None,
        upload_extras={"format_version": "v1"},
    ).exists()
    assert RepositoryFlag.objects.filter(
        repository_id=repository.repoid, flag_name="flag1"
    ).exists()
    assert RepositoryFlag.objects.filter(
        repository_id=repository.repoid, flag_name="flag2"
    ).exists()
    flag1 = RepositoryFlag.objects.filter(
        repository_id=repository.repoid, flag_name="flag1"
    ).first()
    flag2 = RepositoryFlag.objects.filter(
        repository_id=repository.repoid, flag_name="flag2"
    ).first()
    assert UploadFlagMembership.objects.filter(
        report_session_id=upload.id, flag_id=flag1.id
    ).exists()
    assert UploadFlagMembership.objects.filter(
        report_session_id=upload.id, flag_id=flag2.id
    ).exists()
    assert list(upload.flags.order_by("id")) == [flag1, flag2]

    assert upload.storage_path == "shelter/test/path.txt"
    presigned_put_mock.assert_called_with("archive", upload.storage_path, 10)
    upload_task_mock.assert_called()
    mock_upload_breadcrumb.assert_has_calls(
        [
            call(
                commit_sha=commit.commitid,
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.FETCHING_COMMIT_DETAILS,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                ),
            ),
            call(
                commit_sha=commit.commitid,
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.COMMIT_PROCESSED,
                ),
            ),
            call(
                commit_sha=commit.commitid,
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.PREPARING_FOR_REPORT,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                ),
            ),
            call(
                commit_sha=commit.commitid,
                repo_id=repository.repoid,
                breadcrumb_data=BreadcrumbData(
                    milestone=Milestones.WAITING_FOR_COVERAGE_UPLOAD,
                    endpoint=Endpoints.UPLOAD_COVERAGE,
                ),
            ),
        ]
    )


def test_upload_coverage_set_fields_post_init(db, mocker):
    mock_all_plans_and_tiers()
    mocker.patch.object(
        CanDoCoverageUploadsPermission, "has_permission", return_value=True
    )
    presigned_put_mock = mocker.patch(
        "shared.storage.MinioStorageService.create_presigned_put",
        return_value="presigned put",
    )
    upload_task_mock = mocker.patch(
        "upload.views.uploads.trigger_upload_task", return_value=True
    )
    amplitude_mock = mocker.patch(
        "shared.events.amplitude.AmplitudeEventPublisher.publish"
    )
    mock_upload_breadcrumb = mocker.patch.object(TaskService, "upload_breadcrumb")
    mock_upload_breadcrumb = mocker.patch.object(TaskService, "upload_breadcrumb")
    repository = RepositoryFactory(
        name="the_repo1", author__username="codecov", author__service="github"
    )
    commit = CommitFactory(
        branch=None,
        parent_commit_id=None,
        pullid=None,
        repository=repository,
    )
    repository.save()
    commit.save()

    # Assert pullid is None
    commit.refresh_from_db()
    assert commit.branch is None
    assert commit.pullid is None

    owner = repository.author
    client = APIClient()
    client.force_authenticate(user=owner)
    repo_slug = f"{repository.author.username}::::{repository.name}"
    url = reverse(
        "new_upload.upload_coverage",
        args=[repository.author.service, repo_slug],
    )
    response = client.post(
        url,
        {
            "branch": "branch",
            "ci_service": "ci_service",
            "ci_url": "ci_url",
            "cli_args": "blah",
            "code": "default",
            "commitid": commit.commitid,
            "flags": ["flag1", "flag2"],
            "job_code": "job_code",
            "parent_commit_id": "fakecommit",
            "pullid": "123",
            "version": "version",
        },
        format="json",
    )
    response_json = response.json()
    upload = ReportSession.objects.filter(
        report__commit=commit,
        report__code=None,
        upload_extras={"format_version": "v1"},
    ).first()
    assert response.status_code == 201

    commit.refresh_from_db()
    assert commit.branch == "branch"
    assert commit.parent_commit_id == "fakecommit"
    assert commit.pullid == 123


def test_upload_coverage_dont_set_fields_post_init_if_not_nil(db, mocker):
    mock_all_plans_and_tiers()
    mocker.patch.object(
        CanDoCoverageUploadsPermission, "has_permission", return_value=True
    )
    presigned_put_mock = mocker.patch(
        "shared.storage.MinioStorageService.create_presigned_put",
        return_value="presigned put",
    )
    upload_task_mock = mocker.patch(
        "upload.views.uploads.trigger_upload_task", return_value=True
    )
    amplitude_mock = mocker.patch(
        "shared.events.amplitude.AmplitudeEventPublisher.publish"
    )
    mock_upload_breadcrumb = mocker.patch.object(TaskService, "upload_breadcrumb")
    mock_upload_breadcrumb = mocker.patch.object(TaskService, "upload_breadcrumb")
    repository = RepositoryFactory(
        name="the_repo1", author__username="codecov", author__service="github"
    )
    commit = CommitFactory(
        branch="branch",
        parent_commit_id=None,
        pullid=123,
        repository=repository,
    )
    repository.save()
    commit.save()

    # Assert pullid is not None
    commit.refresh_from_db()
    assert commit.branch == "branch"
    assert commit.parent_commit_id is None
    assert commit.pullid == 123

    owner = repository.author
    client = APIClient()
    client.force_authenticate(user=owner)
    repo_slug = f"{repository.author.username}::::{repository.name}"
    url = reverse(
        "new_upload.upload_coverage",
        args=[repository.author.service, repo_slug],
    )
    response = client.post(
        url,
        {
            "branch": "fakebranch",
            "ci_service": "ci_service",
            "ci_url": "ci_url",
            "cli_args": "blah",
            "code": "default",
            "commitid": commit.commitid,
            "flags": ["flag1", "flag2"],
            "job_code": "job_code",
            "pullid": "123456",
            "version": "version",
        },
        format="json",
    )
    response_json = response.json()
    upload = ReportSession.objects.filter(
        report__commit=commit,
        report__code=None,
        upload_extras={"format_version": "v1"},
    ).first()
    assert response.status_code == 201

    commit.refresh_from_db()
    assert commit.branch == "branch"
    assert commit.parent_commit_id is None
    assert commit.pullid == 123
