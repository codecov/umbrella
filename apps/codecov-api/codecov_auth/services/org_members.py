import logging
from collections.abc import Iterable
from dataclasses import dataclass

from asgiref.sync import async_to_sync
from django.db import transaction

from codecov_auth.models import (
    GITHUB_APP_INSTALLATION_DEFAULT_NAME,
    Owner,
    Service,
)
from services.repo_providers import get_generic_adapter_params, get_provider
from shared.bots.github_apps import get_github_app_token
from shared.github import InvalidInstallationError
from shared.torngit.exceptions import (
    TorngitClientError,
    TorngitError,
    TorngitRateLimitError,
    TorngitServerFailureError,
)
from shared.typings.torngit import GithubInstallationInfo

log = logging.getLogger(__name__)

SUPPORTED_SERVICES = {Service.GITHUB.value, Service.GITHUB_ENTERPRISE.value}


class OrgMembersCheckError(Exception):
    """Membership could not be verified; the message is safe to show to admins."""


class _AdminUnusable(Exception):
    """An org admin's token could not produce a complete member list."""


@dataclass(frozen=True)
class GithubMembers:
    ids: set[str]
    verified_by: str


@dataclass(frozen=True)
class StaleMember:
    owner: Owner
    activated: bool
    is_admin: bool


@dataclass(frozen=True)
class StaleMembersReport:
    org: Owner
    github_member_count: int
    stale: list[StaleMember]
    unverifiable_count: int
    verified_by: str


def _fetch_github_member_ids(org: Owner) -> GithubMembers:
    if org.service not in SUPPORTED_SERVICES:
        raise OrgMembersCheckError(
            f"{org.username}: only GitHub organizations are supported"
        )

    installation = org.github_app_installations.filter(
        name=GITHUB_APP_INSTALLATION_DEFAULT_NAME
    ).first()
    if installation is None:
        raise OrgMembersCheckError(
            f"{org.username}: no GitHub App installation to verify membership with"
        )
    if installation.is_suspended:
        raise OrgMembersCheckError(f"{org.username}: GitHub App is suspended")

    try:
        token, _ = get_github_app_token(
            Service(org.service),
            GithubInstallationInfo(
                id=installation.id,
                installation_id=installation.installation_id,
                app_id=installation.app_id,
                pem_path=installation.pem_path,
            ),
        )
    except InvalidInstallationError as e:
        raise OrgMembersCheckError(
            f"{org.username}: GitHub App installation is invalid ({e.error_cause})"
        ) from e
    except Exception as e:
        log.exception(
            "Could not get GitHub App installation token",
            extra={"ownerid": org.ownerid},
        )
        raise OrgMembersCheckError(
            f"{org.username}: could not get a GitHub App installation token"
        ) from e

    adapter = get_provider(
        org.service,
        {
            "token": token,
            "timeouts": (5, 15),
            "owner": {"username": org.username, "service_id": org.service_id},
        },
    )
    try:
        members = async_to_sync(adapter.list_org_members)(org.username)
    except TorngitRateLimitError as e:
        raise OrgMembersCheckError(
            f"{org.username}: GitHub rate limit reached when listing members"
        ) from e
    except TorngitClientError as e:
        if e.code != 403:
            raise OrgMembersCheckError(
                f"{org.username}: GitHub returned {e.code} when listing members"
            ) from e
        log.info(
            "GitHub App cannot list org members, trying an org admin token",
            extra={"ownerid": org.ownerid},
        )
        return _fetch_github_member_ids_with_admin_token(org)
    except TorngitServerFailureError as e:
        raise OrgMembersCheckError(
            f"{org.username}: GitHub could not be reached"
        ) from e

    if not members:
        raise OrgMembersCheckError(
            f"{org.username}: GitHub returned no members, refusing to continue"
        )
    return GithubMembers(
        ids={member["id"] for member in members}, verified_by="GitHub App"
    )


def _fetch_github_member_ids_with_admin_token(org: Owner) -> GithubMembers:
    admins = Owner.objects.filter(
        ownerid__in=org.admins or [],
        service=org.service,
        oauth_token__isnull=False,
    ).order_by("ownerid")

    reasons: list[str] = []
    for admin in admins:
        try:
            ids = _list_members_as_admin(org, admin)
        except _AdminUnusable as e:
            reasons.append(str(e))
            continue
        except Exception:
            log.warning(
                "Unexpected error listing org members with an admin token",
                extra={"ownerid": org.ownerid, "admin_ownerid": admin.ownerid},
                exc_info=True,
            )
            reasons.append(f"{admin.username}: unexpected error")
            continue
        return GithubMembers(ids=ids, verified_by=f"org admin {admin.username}")

    if not reasons:
        reasons.append("no org admin has a GitHub token")
    raise OrgMembersCheckError(
        f"{org.username}: GitHub App cannot list members (403) and no org admin "
        f"could verify them: {'; '.join(reasons)}"
    )


def _list_members_as_admin(org: Owner, admin: Owner) -> set[str]:
    if not admin.service_id:
        raise _AdminUnusable(f"{admin.username}: no GitHub id to check against")

    adapter = get_provider(
        org.service,
        {
            **get_generic_adapter_params(admin, org.service),
            "owner": {"username": org.username, "service_id": org.service_id},
        },
    )
    try:
        state = async_to_sync(adapter.get_authenticated_org_membership)(org.username)
        if state != "active":
            raise _AdminUnusable(f"{admin.username}: not an active org member")
        members = async_to_sync(adapter.list_org_members)(org.username)
    except TorngitError as e:
        raise _AdminUnusable(
            f"{admin.username}: GitHub returned {getattr(e, 'code', 'an error')}"
        ) from e

    ids = {member["id"] for member in members}
    # A non-member only sees public members, so an admin missing from their own list means it is partial.
    if str(admin.service_id) not in ids:
        raise _AdminUnusable(
            f"{admin.username}: member list omitted them, so it may be incomplete"
        )
    return ids


def _build_report(org: Owner, members: GithubMembers) -> StaleMembersReport:
    activated = set(org.plan_activated_users or [])
    admins = set(org.admins or [])

    stale: list[StaleMember] = []
    unverifiable_count = 0
    for user in Owner.objects.users_of(owner=org).order_by("username"):
        if not user.service_id:
            unverifiable_count += 1
        elif str(user.service_id) not in members.ids:
            stale.append(
                StaleMember(
                    owner=user,
                    activated=user.ownerid in activated,
                    is_admin=user.ownerid in admins,
                )
            )

    return StaleMembersReport(
        org=org,
        github_member_count=len(members.ids),
        stale=stale,
        unverifiable_count=unverifiable_count,
        verified_by=members.verified_by,
    )


def find_stale_members(org: Owner) -> StaleMembersReport:
    """Finds users Codecov lists for `org` that GitHub no longer lists as members."""
    return _build_report(org, _fetch_github_member_ids(org))


def remove_stale_members(org: Owner, ownerids: Iterable[int]) -> list[StaleMember]:
    """Removes the selected members that are still stale on GitHub right now."""
    selected_ids = set(ownerids)
    selected = [
        member
        for member in find_stale_members(org).stale
        if member.owner.ownerid in selected_ids
    ]
    if not selected:
        return []

    removed_ids = {member.owner.ownerid for member in selected}
    with transaction.atomic():
        locked_org = Owner.objects.select_for_update().get(pk=org.pk)

        for user in Owner.objects.select_for_update().filter(pk__in=removed_ids):
            user.organizations = [
                org_id
                for org_id in (user.organizations or [])
                if org_id != locked_org.ownerid
            ]
            user.save(update_fields=["organizations"])

        if locked_org.admins:
            locked_org.admins = [
                admin_id
                for admin_id in locked_org.admins
                if admin_id not in removed_ids
            ]
            locked_org.save(update_fields=["admins"])

        for member in selected:
            if member.activated:
                locked_org.deactivate_user(member.owner)

    log.info(
        "Removed members no longer in GitHub org",
        extra={"ownerid": org.ownerid, "removed_ownerids": sorted(removed_ids)},
    )
    return selected
