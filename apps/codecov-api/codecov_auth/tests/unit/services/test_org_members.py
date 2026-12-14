from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from codecov_auth.models import Owner
from codecov_auth.services.org_members import (
    OrgMembersCheckError,
    find_stale_members,
    remove_stale_members,
)
from shared.django_apps.codecov_auth.tests.factories import (
    GithubAppInstallationFactory,
    OwnerFactory,
)
from shared.github import InvalidInstallationError
from shared.torngit.exceptions import (
    TorngitClientGeneralError,
    TorngitRateLimitError,
)

TOKEN_PATH = "codecov_auth.services.org_members.get_github_app_token"
PROVIDER_PATH = "codecov_auth.services.org_members.get_provider"
USER_PARAMS_PATH = "codecov_auth.services.org_members.get_generic_adapter_params"
ADMIN_TOKEN_KEY = "admin-token"
APP_FORBIDDEN = TorngitClientGeneralError(
    403, response_data="forbidden", message="Resource not accessible by integration"
)


def github_members(*users: Owner) -> list[dict]:
    return [{"id": str(user.service_id), "username": user.username} for user in users]


@pytest.fixture
def adapters():
    app = MagicMock()
    app.list_org_members = AsyncMock(return_value=[])

    user = MagicMock()
    user.list_org_members = AsyncMock(return_value=[])
    user.get_authenticated_org_membership = AsyncMock(return_value="active")

    def provider(service, params):
        return user if params["token"].get("key") == ADMIN_TOKEN_KEY else app

    with (
        patch(TOKEN_PATH, return_value=({"key": "token"}, None)),
        patch(PROVIDER_PATH, side_effect=provider),
        patch(
            USER_PARAMS_PATH,
            side_effect=lambda owner, service: {"token": {"key": ADMIN_TOKEN_KEY}},
        ),
    ):
        yield app, user


@pytest.fixture
def mock_github(adapters):
    app, _ = adapters
    return app


@pytest.fixture
def org(db):
    org = OwnerFactory(service="github", username="acme")
    GithubAppInstallationFactory(owner=org)
    return org


@pytest.fixture
def members(org):
    current = OwnerFactory(service="github", organizations=[org.ownerid])
    stale = OwnerFactory(service="github", organizations=[org.ownerid, 999])
    stale_seat = OwnerFactory(service="github", organizations=[org.ownerid])
    org.plan_activated_users = [current.ownerid, stale_seat.ownerid]
    org.admins = [current.ownerid, stale_seat.ownerid]
    org.save()
    return {"current": current, "stale": stale, "stale_seat": stale_seat}


def test_find_stale_members_flags_users_missing_from_github(org, members, mock_github):
    mock_github.list_org_members.return_value = github_members(members["current"])

    report = find_stale_members(org)

    assert report.github_member_count == 1
    assert report.unverifiable_count == 0
    assert report.verified_by == "GitHub App"
    by_id = {member.owner.ownerid: member for member in report.stale}
    assert set(by_id) == {members["stale"].ownerid, members["stale_seat"].ownerid}
    assert by_id[members["stale"].ownerid].activated is False
    assert by_id[members["stale"].ownerid].is_admin is False
    assert by_id[members["stale_seat"].ownerid].activated is True
    assert by_id[members["stale_seat"].ownerid].is_admin is True
    mock_github.list_org_members.assert_awaited_once_with("acme")


def test_find_stale_members_includes_activated_users_without_org_membership(
    org, mock_github
):
    current = OwnerFactory(service="github", organizations=[org.ownerid])
    activated_only = OwnerFactory(service="github", organizations=[])
    org.plan_activated_users = [activated_only.ownerid]
    org.save()
    mock_github.list_org_members.return_value = github_members(current)

    report = find_stale_members(org)

    assert [member.owner.ownerid for member in report.stale] == [activated_only.ownerid]
    assert report.stale[0].activated is True


def test_find_stale_members_skips_users_without_service_id(org, mock_github):
    current = OwnerFactory(service="github", organizations=[org.ownerid])
    no_service_id = OwnerFactory(
        service="github", service_id="", organizations=[org.ownerid]
    )
    mock_github.list_org_members.return_value = github_members(current)

    report = find_stale_members(org)

    assert report.stale == []
    assert report.unverifiable_count == 1
    assert no_service_id.ownerid not in [m.owner.ownerid for m in report.stale]


def test_find_stale_members_unsupported_service(db):
    gitlab_org = OwnerFactory(service="gitlab")

    with pytest.raises(OrgMembersCheckError, match="only GitHub"):
        find_stale_members(gitlab_org)


def test_find_stale_members_without_installation(db):
    org = OwnerFactory(service="github")

    with pytest.raises(OrgMembersCheckError, match="no GitHub App installation"):
        find_stale_members(org)


def test_find_stale_members_suspended_installation(db):
    org = OwnerFactory(service="github")
    GithubAppInstallationFactory(owner=org, is_suspended=True)

    with pytest.raises(OrgMembersCheckError, match="suspended"):
        find_stale_members(org)


def test_find_stale_members_invalid_installation(org):
    with patch(
        TOKEN_PATH, side_effect=InvalidInstallationError("installation_not_found")
    ):
        with pytest.raises(OrgMembersCheckError, match="installation_not_found"):
            find_stale_members(org)


def test_find_stale_members_token_failure_is_reported(org):
    with patch(TOKEN_PATH, side_effect=RuntimeError("no pem")):
        with pytest.raises(OrgMembersCheckError, match="installation token"):
            find_stale_members(org)


def test_find_stale_members_github_error_is_not_treated_as_stale(
    org, members, mock_github
):
    mock_github.list_org_members.side_effect = APP_FORBIDDEN

    with pytest.raises(OrgMembersCheckError, match="403"):
        find_stale_members(org)


def test_find_stale_members_refuses_empty_member_list(org, members, mock_github):
    mock_github.list_org_members.return_value = []

    with pytest.raises(OrgMembersCheckError, match="no members"):
        find_stale_members(org)


def test_app_forbidden_falls_back_to_org_admin_token(org, adapters):
    app, user = adapters
    app.list_org_members.side_effect = APP_FORBIDDEN
    admin = OwnerFactory(service="github", organizations=[org.ownerid])
    current = OwnerFactory(service="github", organizations=[org.ownerid])
    stale = OwnerFactory(service="github", organizations=[org.ownerid])
    org.admins = [admin.ownerid]
    org.save()
    user.list_org_members.return_value = github_members(admin, current)

    report = find_stale_members(org)

    assert report.verified_by == f"org admin {admin.username}"
    assert [member.owner.ownerid for member in report.stale] == [stale.ownerid]
    user.get_authenticated_org_membership.assert_awaited_once_with("acme")


def test_admin_fallback_skips_admins_who_are_not_active_members(org, adapters):
    app, user = adapters
    app.list_org_members.side_effect = APP_FORBIDDEN
    former_admin = OwnerFactory(service="github", organizations=[])
    active_admin = OwnerFactory(service="github", organizations=[org.ownerid])
    org.admins = [former_admin.ownerid, active_admin.ownerid]
    org.save()
    user.get_authenticated_org_membership.side_effect = [None, "active"]
    user.list_org_members.return_value = github_members(active_admin)

    report = find_stale_members(org)

    assert report.verified_by == f"org admin {active_admin.username}"
    assert user.list_org_members.await_count == 1


def test_admin_fallback_refuses_when_no_admin_is_an_active_member(org, adapters):
    app, user = adapters
    app.list_org_members.side_effect = APP_FORBIDDEN
    admin = OwnerFactory(service="github", organizations=[org.ownerid])
    org.admins = [admin.ownerid]
    org.save()
    user.get_authenticated_org_membership.return_value = None

    with pytest.raises(OrgMembersCheckError, match="not an active org member"):
        find_stale_members(org)
    user.list_org_members.assert_not_awaited()


def test_admin_fallback_rejects_list_that_omits_the_admin(org, adapters):
    app, user = adapters
    app.list_org_members.side_effect = APP_FORBIDDEN
    admin = OwnerFactory(service="github", organizations=[org.ownerid])
    org.admins = [admin.ownerid]
    org.save()
    user.list_org_members.return_value = [{"id": "999999", "username": "someone"}]

    with pytest.raises(OrgMembersCheckError, match="may be incomplete"):
        find_stale_members(org)


def test_admin_fallback_ignores_admins_without_a_token(org, adapters):
    app, user = adapters
    app.list_org_members.side_effect = APP_FORBIDDEN
    admin = OwnerFactory(
        service="github", organizations=[org.ownerid], oauth_token=None
    )
    org.admins = [admin.ownerid]
    org.save()

    with pytest.raises(OrgMembersCheckError, match="no org admin could verify"):
        find_stale_members(org)
    user.get_authenticated_org_membership.assert_not_awaited()


def test_admin_fallback_error_lists_why_each_admin_was_skipped(org, adapters):
    app, user = adapters
    app.list_org_members.side_effect = APP_FORBIDDEN
    admin = OwnerFactory(service="github", organizations=[org.ownerid])
    org.admins = [admin.ownerid]
    org.save()
    user.get_authenticated_org_membership.side_effect = TorngitClientGeneralError(
        403, response_data="forbidden", message="Github API: Forbidden"
    )

    with pytest.raises(
        OrgMembersCheckError, match=f"{admin.username}: GitHub returned 403"
    ):
        find_stale_members(org)


def test_rate_limit_does_not_fall_back_to_admin_token(org, adapters):
    app, user = adapters
    app.list_org_members.side_effect = TorngitRateLimitError(
        response_data="", message="rate limited"
    )
    admin = OwnerFactory(service="github", organizations=[org.ownerid])
    org.admins = [admin.ownerid]
    org.save()

    with pytest.raises(OrgMembersCheckError, match="rate limit"):
        find_stale_members(org)
    user.get_authenticated_org_membership.assert_not_awaited()


def test_remove_stale_members_removes_org_and_admin(org, members, mock_github):
    mock_github.list_org_members.return_value = github_members(members["current"])

    removed = remove_stale_members(
        org, [members["stale"].ownerid, members["stale_seat"].ownerid]
    )

    assert {m.owner.ownerid for m in removed} == {
        members["stale"].ownerid,
        members["stale_seat"].ownerid,
    }
    members["stale"].refresh_from_db()
    members["stale_seat"].refresh_from_db()
    members["current"].refresh_from_db()
    org.refresh_from_db()
    assert members["stale"].organizations == [999]
    assert members["stale_seat"].organizations == []
    assert members["current"].organizations == [org.ownerid]
    assert org.admins == [members["current"].ownerid]


def test_remove_stale_members_deactivates_selected_seats_only(
    org, members, mock_github
):
    mock_github.list_org_members.return_value = github_members(members["current"])

    remove_stale_members(org, [members["stale_seat"].ownerid])

    org.refresh_from_db()
    assert org.plan_activated_users == [members["current"].ownerid]


def test_remove_stale_members_leaves_unselected_members_alone(
    org, members, mock_github
):
    mock_github.list_org_members.return_value = github_members(members["current"])

    remove_stale_members(org, [members["stale"].ownerid])

    members["stale_seat"].refresh_from_db()
    org.refresh_from_db()
    assert members["stale_seat"].organizations == [org.ownerid]
    assert members["stale_seat"].ownerid in org.plan_activated_users
    assert members["stale_seat"].ownerid in org.admins


def test_remove_stale_members_reverifies_against_github(org, members, mock_github):
    mock_github.list_org_members.return_value = github_members(
        members["current"], members["stale"]
    )

    removed = remove_stale_members(org, [members["stale"].ownerid])

    assert removed == []
    members["stale"].refresh_from_db()
    assert org.ownerid in members["stale"].organizations


def test_remove_stale_members_ignores_users_that_were_never_stale(
    org, members, mock_github
):
    mock_github.list_org_members.return_value = github_members(members["current"])

    removed = remove_stale_members(org, [members["current"].ownerid])

    assert removed == []
    members["current"].refresh_from_db()
    assert org.ownerid in members["current"].organizations
