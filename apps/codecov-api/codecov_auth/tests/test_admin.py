from datetime import timedelta
from unittest.mock import MagicMock, patch

import pytest
from django.contrib.admin.helpers import ACTION_CHECKBOX_NAME
from django.contrib.admin.models import CHANGE, LogEntry
from django.contrib.admin.sites import AdminSite
from django.contrib.contenttypes.models import ContentType
from django.test import RequestFactory, TestCase
from django.urls import reverse
from django.utils import timezone

from billing.tests.mocks import mock_all_plans_and_tiers
from codecov.commands.exceptions import ValidationError
from codecov_auth.admin import (
    AccountAdmin,
    GithubAppInstallationAdmin,
    InvoiceBillingAdmin,
    LogEntryAdmin,
    OktaUserAdmin,
    OrgUploadTokenInline,
    OwnerAdmin,
    OwnerToBeDeletedAdmin,
    StripeBillingAdmin,
    UserAdmin,
    find_and_remove_stale_users,
)
from codecov_auth.models import (
    OktaUser,
    OrganizationLevelToken,
    Owner,
    Plan,
    SentryUser,
    Tier,
    User,
)
from codecov_auth.services.org_members import GithubMembers, OrgMembersCheckError
from codecov_auth.services.owner_reconnect import reconnect_owner
from core.models import Pull, Repository
from shared.django_apps.codecov_auth.models import (
    Account,
    AccountsUsers,
    GithubAppInstallation,
    InvoiceBilling,
    OwnerToBeDeleted,
    StripeBilling,
)
from shared.django_apps.codecov_auth.tests.factories import (
    AccountFactory,
    GithubAppInstallationFactory,
    InvoiceBillingFactory,
    OktaUserFactory,
    OrganizationLevelTokenFactory,
    OwnerFactory,
    PlanFactory,
    SentryUserFactory,
    SessionFactory,
    StripeBillingFactory,
    TierFactory,
    UserFactory,
)
from shared.django_apps.core.tests.factories import PullFactory, RepositoryFactory
from shared.plan.constants import DEFAULT_FREE_PLAN, PlanName


class LogEntryAdminTest(TestCase):
    def test_user_link_displays_name(self):
        user = UserFactory(name="Admin User", email="admin@example.com")
        log_entry = LogEntry(user=user)
        log_entry_admin = LogEntryAdmin(LogEntry, AdminSite())

        result = log_entry_admin.user_link(log_entry)

        assert "Admin User" in result
        assert "admin@example.com" not in result
        assert reverse("admin:codecov_auth_user_change", args=[user.pk]) in result


class OktaUserAdminTest(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        self.okta_user_admin = OktaUserAdmin(OktaUser, AdminSite())

    def test_changelist_page(self):
        OktaUserFactory(name="Okta Person", email="okta@example.com")
        response = self.client.get(reverse("admin:codecov_auth_oktauser_changelist"))
        assert response.status_code == 200
        assert b"okta@example.com" in response.content

    def test_detail_page(self):
        okta_user = OktaUserFactory()
        response = self.client.get(
            reverse("admin:codecov_auth_oktauser_change", args=[okta_user.pk])
        )
        assert response.status_code == 200

    def test_user_link_points_to_linked_user(self):
        user = UserFactory(name="Linked User", email="linked@example.com")
        okta_user = OktaUserFactory(user=user)

        result = self.okta_user_admin.user_link(okta_user)

        assert "Linked User" in result
        assert reverse("admin:codecov_auth_user_change", args=[user.pk]) in result

    def test_access_token_is_not_exposed(self):
        assert "access_token" not in self.okta_user_admin.fields
        assert "access_token" not in self.okta_user_admin.readonly_fields

    def test_no_add_or_delete_permission(self):
        request = RequestFactory().get("/admin/")
        request.user = self.staff_user
        assert self.okta_user_admin.has_add_permission(request) is False
        assert self.okta_user_admin.has_delete_permission(request) is False


class OwnerAdminTest(TestCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        mock_all_plans_and_tiers()

    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        admin_site = AdminSite()
        admin_site.register(OrganizationLevelToken)
        self.owner_admin = OwnerAdmin(Owner, admin_site)

    def test_owner_admin_detail_page(self):
        owner = OwnerFactory()
        response = self.client.get(
            reverse("admin:codecov_auth_owner_change", args=[owner.pk])
        )
        self.assertEqual(response.status_code, 200)

    def test_owner_admin_list_page_shows_last_seen(self):
        owner = OwnerFactory()
        latest_session = timezone.now()
        SessionFactory(owner=owner, lastseen=latest_session, type="login")

        response = self.client.get(reverse("admin:codecov_auth_owner_changelist"))

        assert response.status_code == 200
        self.assertContains(response, "Last seen")
        result = next(
            result
            for result in response.context["cl"].result_list
            if result.pk == owner.pk
        )
        assert result.last_seen == latest_session

    def test_owner_admin_history_links_to_user_by_name(self):
        owner = OwnerFactory()
        LogEntry.objects.log_action(
            user_id=self.staff_user.pk,
            content_type_id=ContentType.objects.get_for_model(owner).pk,
            object_id=owner.pk,
            object_repr=str(owner),
            action_flag=CHANGE,
            change_message="Changed owner.",
        )

        response = self.client.get(
            reverse("admin:codecov_auth_owner_history", args=[owner.pk])
        )

        self.assertEqual(response.status_code, 200)
        self.assertContains(
            response,
            (
                f'<a href="{reverse("admin:codecov_auth_user_change", args=[self.staff_user.pk])}">'
                f"{self.staff_user.name}</a>"
            ),
            html=True,
        )
        self.assertNotContains(
            response, f"<td>{self.staff_user.external_id}</td>", html=True
        )

    def test_owner_admin_github_app_installations_summary(self):
        owner = OwnerFactory()
        GithubAppInstallationFactory(owner=owner, name="app-a", installation_id=11)
        GithubAppInstallationFactory(owner=owner, name="app-b", installation_id=22)

        result = self.owner_admin.github_app_installations_summary(owner)
        assert "app-a (installation 11)" in result
        assert "app-b (installation 22)" in result

    def test_owner_admin_github_app_installations_summary_empty(self):
        owner = OwnerFactory()
        assert self.owner_admin.github_app_installations_summary(owner) == "-"

    def test_owner_admin_stripe_customer_link(self):
        owner = OwnerFactory(stripe_customer_id="cus_ABC123")
        result = self.owner_admin.stripe_customer_link(owner)
        assert "https://dashboard.stripe.com/customers/cus_ABC123" in result
        assert "cus_ABC123" in result

    def test_owner_admin_stripe_customer_link_empty(self):
        owner = OwnerFactory(stripe_customer_id=None)
        assert self.owner_admin.stripe_customer_link(owner) == "-"

    def test_owner_admin_stripe_subscription_link(self):
        owner = OwnerFactory(stripe_subscription_id="sub_XYZ789")
        result = self.owner_admin.stripe_subscription_link(owner)
        assert "https://dashboard.stripe.com/subscriptions/sub_XYZ789" in result
        assert "sub_XYZ789" in result

    def test_owner_admin_stripe_subscription_link_empty(self):
        owner = OwnerFactory(stripe_subscription_id=None)
        assert self.owner_admin.stripe_subscription_link(owner) == "-"

    def test_owner_admin_github_app_installations_table(self):
        owner = OwnerFactory()
        GithubAppInstallationFactory(
            owner=owner,
            name="my-app",
            app_id=42,
            installation_id=99,
            repository_service_ids=None,
        )

        result = self.owner_admin.github_app_installations_table(owner)
        assert "<table>" in result
        assert "my-app" in result
        assert "all repos" in result

    def test_owner_admin_detail_page_shows_installations(self):
        owner = OwnerFactory()
        GithubAppInstallationFactory(owner=owner, name="detail-app")
        response = self.client.get(
            reverse("admin:codecov_auth_owner_change", args=[owner.pk])
        )
        self.assertEqual(response.status_code, 200)
        assert "detail-app" in response.content.decode("utf-8")

    def test_owner_admin_impersonate_owner(self):
        owner_to_impersonate = OwnerFactory(
            service="bitbucket",
            plan=DEFAULT_FREE_PLAN,
            username="test-owner",
        )
        other_owner = OwnerFactory(plan=DEFAULT_FREE_PLAN)

        with self.subTest("more than one user selected"):
            response = self.client.post(
                reverse("admin:codecov_auth_owner_changelist"),
                {
                    "action": "impersonate_owner",
                    ACTION_CHECKBOX_NAME: [
                        owner_to_impersonate.pk,
                        other_owner.pk,
                    ],
                },
                follow=True,
            )
            self.assertIn(
                "You must impersonate exactly one Owner.", str(response.content)
            )

        with self.subTest("one user selected"):
            response = self.client.post(
                reverse("admin:codecov_auth_owner_changelist"),
                {
                    "action": "impersonate_owner",
                    ACTION_CHECKBOX_NAME: [owner_to_impersonate.pk],
                },
            )
            self.assertIn("/bb/test-owner", response.url)
            self.assertEqual(
                response.cookies.get("staff_user").value,
                str(owner_to_impersonate.pk),
            )

    def test_owner_admin_impersonate_from_detail_page(self):
        owner_to_impersonate = OwnerFactory(
            service="bitbucket",
            plan=DEFAULT_FREE_PLAN,
            username="detail-owner",
        )

        detail_response = self.client.get(
            reverse("admin:codecov_auth_owner_change", args=[owner_to_impersonate.pk])
        )
        self.assertEqual(detail_response.status_code, 200)
        self.assertContains(detail_response, "Impersonate")
        self.assertContains(
            detail_response,
            reverse(
                "admin:codecov_auth_owner_impersonate",
                args=[owner_to_impersonate.pk],
            ),
        )

        response = self.client.get(
            reverse(
                "admin:codecov_auth_owner_impersonate",
                args=[owner_to_impersonate.pk],
            )
        )
        self.assertIn("/bb/detail-owner", response.url)
        self.assertEqual(
            response.cookies.get("staff_user").value,
            str(owner_to_impersonate.pk),
        )

    def test_owner_admin_organizations_list(self):
        org = OwnerFactory(username="acme-org", plan=DEFAULT_FREE_PLAN)
        user = OwnerFactory(
            username="member-user",
            plan=DEFAULT_FREE_PLAN,
            organizations=[org.ownerid],
        )

        result = self.owner_admin.organizations_list(user)
        assert "Total: 1" in result
        assert "acme-org" in result
        assert reverse("admin:codecov_auth_owner_change", args=[org.ownerid]) in result

        empty = self.owner_admin.organizations_list(
            OwnerFactory(organizations=None, plan=DEFAULT_FREE_PLAN)
        )
        assert "Total: 0" in empty

    def test_owner_admin_admins_list_includes_email(self):
        admin_owner = OwnerFactory(
            username="org-admin",
            email="admin@example.com",
            plan=DEFAULT_FREE_PLAN,
        )
        org = OwnerFactory(
            username="acme",
            plan=DEFAULT_FREE_PLAN,
            admins=[admin_owner.ownerid],
        )

        result = self.owner_admin.admins_list(org)
        assert "Total: 1" in result
        assert "Email" in result
        assert "org-admin" in result
        assert "admin@example.com" in result
        assert (
            reverse("admin:codecov_auth_owner_change", args=[admin_owner.ownerid])
            in result
        )

        empty = self.owner_admin.admins_list(
            OwnerFactory(admins=None, plan=DEFAULT_FREE_PLAN)
        )
        assert "Total: 0" in empty

    @patch("codecov_auth.admin.TaskService.refresh")
    def test_owner_admin_refresh_owner(self, mock_refresh):
        owner_to_refresh = OwnerFactory(service="github", plan=DEFAULT_FREE_PLAN)
        other_owner = OwnerFactory(plan=DEFAULT_FREE_PLAN)

        with self.subTest("more than one user selected"):
            response = self.client.post(
                reverse("admin:codecov_auth_owner_changelist"),
                {
                    "action": "refresh_owner",
                    ACTION_CHECKBOX_NAME: [
                        owner_to_refresh.pk,
                        other_owner.pk,
                    ],
                },
                follow=True,
            )
            assert "You must refresh exactly one Owner." in str(response.content)

        with self.subTest("one user selected"):
            response = self.client.post(
                reverse("admin:codecov_auth_owner_changelist"),
                {
                    "action": "refresh_owner",
                    ACTION_CHECKBOX_NAME: [owner_to_refresh.pk],
                },
                follow=True,
            )
            assert f"Refresh task triggered for {owner_to_refresh.username}" in str(
                response.content
            )
            mock_refresh.assert_called_once_with(
                ownerid=owner_to_refresh.ownerid,
                username=owner_to_refresh.username,
                sync_teams=True,
                sync_repos=True,
                manual_trigger=True,
            )

    def _resync_members_fixture(self):
        org = OwnerFactory(service="github", username="acme-org")
        current = OwnerFactory(
            service="github", username="current-user", organizations=[org.ownerid]
        )
        stale = OwnerFactory(
            service="github", username="gone-user", organizations=[org.ownerid]
        )
        other_stale = OwnerFactory(
            service="github", username="other-gone-user", organizations=[org.ownerid]
        )
        return org, current, stale, other_stale

    @patch("codecov_auth.services.org_members._fetch_github_member_ids")
    def test_resync_members_preview_lists_stale_members_without_removing(
        self, mock_fetch
    ):
        org, current, stale, other_stale = self._resync_members_fixture()
        mock_fetch.return_value = GithubMembers(
            ids={str(current.service_id)}, verified_by="GitHub App"
        )

        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {"action": "resync_members", ACTION_CHECKBOX_NAME: [org.pk]},
        )

        assert response.status_code == 200
        content = response.content.decode()
        assert "gone-user" in content
        assert "other-gone-user" in content
        assert "current-user" not in content
        assert "Remove selected members" in content
        stale.refresh_from_db()
        assert org.ownerid in stale.organizations

    @patch("codecov_auth.services.org_members._fetch_github_member_ids")
    def test_resync_members_preview_shows_errors_without_confirm_button(
        self, mock_fetch
    ):
        org, *_ = self._resync_members_fixture()
        mock_fetch.side_effect = OrgMembersCheckError(
            "acme-org: GitHub returned 403 when listing members"
        )

        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {"action": "resync_members", ACTION_CHECKBOX_NAME: [org.pk]},
        )

        assert response.status_code == 200
        content = response.content.decode()
        assert "GitHub returned 403 when listing members" in content
        assert "Remove selected members" not in content

    @patch("codecov_auth.services.org_members._fetch_github_member_ids")
    def test_resync_members_confirm_removes_only_selected_members(self, mock_fetch):
        org, current, stale, other_stale = self._resync_members_fixture()
        mock_fetch.return_value = GithubMembers(
            ids={str(current.service_id)}, verified_by="GitHub App"
        )

        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "resync_members",
                ACTION_CHECKBOX_NAME: [org.pk],
                "confirm_resync_members": "Remove selected members",
                "remove_member": [f"{org.ownerid}:{stale.ownerid}"],
            },
            follow=True,
        )

        messages = [str(m) for m in response.context["messages"]]
        assert messages == ["acme-org: removed 1 member(s) no longer in the GitHub org"]
        stale.refresh_from_db()
        other_stale.refresh_from_db()
        current.refresh_from_db()
        assert org.ownerid not in stale.organizations
        assert org.ownerid in other_stale.organizations
        assert org.ownerid in current.organizations
        assert LogEntry.objects.filter(
            object_id=str(org.ownerid), change_message__contains="gone-user"
        ).exists()

    @patch("codecov_auth.services.org_members._fetch_github_member_ids")
    def test_resync_members_confirm_reports_verification_error(self, mock_fetch):
        org, _, stale, _ = self._resync_members_fixture()
        mock_fetch.side_effect = OrgMembersCheckError(
            "acme-org: GitHub returned 403 when listing members"
        )

        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "resync_members",
                ACTION_CHECKBOX_NAME: [org.pk],
                "confirm_resync_members": "Remove selected members",
                "remove_member": [f"{org.ownerid}:{stale.ownerid}"],
            },
            follow=True,
        )

        messages = [str(m) for m in response.context["messages"]]
        assert messages == ["acme-org: GitHub returned 403 when listing members"]
        stale.refresh_from_db()
        assert org.ownerid in stale.organizations

    @patch("codecov_auth.services.org_members._fetch_github_member_ids")
    def test_resync_members_confirm_skips_members_no_longer_stale(self, mock_fetch):
        org, current, stale, _ = self._resync_members_fixture()
        mock_fetch.return_value = GithubMembers(
            ids={str(current.service_id), str(stale.service_id)},
            verified_by="GitHub App",
        )

        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "resync_members",
                ACTION_CHECKBOX_NAME: [org.pk],
                "confirm_resync_members": "Remove selected members",
                "remove_member": [f"{org.ownerid}:{stale.ownerid}"],
            },
            follow=True,
        )

        messages = [str(m) for m in response.context["messages"]]
        assert messages == [
            "acme-org: none of the selected members were still stale, nothing removed"
        ]
        stale.refresh_from_db()
        assert org.ownerid in stale.organizations

    @patch("codecov_auth.services.org_members._fetch_github_member_ids")
    def test_resync_members_confirm_ignores_malformed_selection(self, mock_fetch):
        org, current, stale, _ = self._resync_members_fixture()
        mock_fetch.return_value = GithubMembers(
            ids={str(current.service_id)}, verified_by="GitHub App"
        )

        self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "resync_members",
                ACTION_CHECKBOX_NAME: [org.pk],
                "confirm_resync_members": "Remove selected members",
                "remove_member": ["not-a-pair", f"{org.ownerid + 1}:{stale.ownerid}"],
            },
        )

        stale.refresh_from_db()
        assert org.ownerid in stale.organizations

    def test_resync_members_rejects_too_many_owners(self):
        owners = [OwnerFactory(service="github") for _ in range(2)]

        with patch("codecov_auth.admin.RESYNC_MEMBERS_MAX_OWNERS", 1):
            response = self.client.post(
                reverse("admin:codecov_auth_owner_changelist"),
                {
                    "action": "resync_members",
                    ACTION_CHECKBOX_NAME: [owner.pk for owner in owners],
                },
                follow=True,
            )

        assert "Select at most 1 owner(s)" in response.content.decode()

    def test_owner_admin_regenerate_support_pin(self):
        owner = OwnerFactory(plan=DEFAULT_FREE_PLAN, support_pin="000000")
        other_owner = OwnerFactory(plan=DEFAULT_FREE_PLAN, support_pin="000000")

        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "regenerate_support_pin",
                ACTION_CHECKBOX_NAME: [owner.pk, other_owner.pk],
            },
            follow=True,
        )

        assert "Regenerated support PIN for 2 owner(s)." in str(response.content)

        owner.refresh_from_db()
        other_owner.refresh_from_db()
        assert owner.support_pin != "000000"
        assert len(owner.support_pin) == 6
        assert owner.support_pin.isdigit()
        assert other_owner.support_pin != "000000"

    def test_regenerate_support_pin_action_only_available_to_staff(self):
        request = RequestFactory().get(reverse("admin:codecov_auth_owner_changelist"))

        request.user = self.staff_user
        assert "regenerate_support_pin" in self.owner_admin.get_actions(request)

        request.user = UserFactory(is_staff=False)
        assert "regenerate_support_pin" not in self.owner_admin.get_actions(request)

    @patch("codecov_auth.admin.TaskService.delete_owner")
    def test_delete_queryset(self, delete_mock):
        user_to_delete = OwnerFactory(plan=DEFAULT_FREE_PLAN)
        ownerid = user_to_delete.ownerid
        queryset = MagicMock()
        queryset.__iter__.return_value = [user_to_delete]

        request = RequestFactory().get("/admin")
        request.user = self.staff_user
        self.owner_admin.delete_queryset(request, queryset)

        delete_mock.assert_called_once_with(
            ownerid=ownerid, originator_user_id=self.staff_user.id
        )

    @patch("codecov_auth.admin.TaskService.delete_owner")
    def test_delete_model(self, delete_mock):
        user_to_delete = OwnerFactory(plan=DEFAULT_FREE_PLAN)
        ownerid = user_to_delete.ownerid
        request = RequestFactory().get("/admin")
        request.user = self.staff_user
        self.owner_admin.delete_model(request, user_to_delete)
        delete_mock.assert_called_once_with(
            ownerid=ownerid, originator_user_id=self.staff_user.id
        )

    @patch("codecov_auth.admin.TaskService.delete_owner")
    def test_delete_model_without_resolvable_user(self, delete_mock):
        user_to_delete = OwnerFactory(plan=DEFAULT_FREE_PLAN)
        ownerid = user_to_delete.ownerid
        self.owner_admin.delete_model(MagicMock(), user_to_delete)
        delete_mock.assert_called_once_with(ownerid=ownerid, originator_user_id=None)

    @patch("codecov_auth.admin.admin.ModelAdmin.log_change")
    def test_prev_and_new_values_in_log_entry(self, mocked_super_log_change):
        owner = OwnerFactory(staff=True, plan=DEFAULT_FREE_PLAN)
        owner.save()
        owner.staff = False
        form = MagicMock()
        form.changed_data = ["staff"]
        self.owner_admin.save_model(
            request=MagicMock, new_obj=owner, form=form, change=True
        )
        assert owner.changed_fields["staff"] == "prev value: True, new value: False"

        message = []
        message.append({"changed": {"fields": ["staff"]}})
        self.owner_admin.log_change(MagicMock, owner, message)
        mocked_super_log_change.assert_called_once()
        assert message == [
            {"changed": {"fields": ["staff"]}},
            {"staff": "prev value: True, new value: False"},
        ]

    def test_inline_orgwide_tokens_display(self):
        owner = OwnerFactory(plan=DEFAULT_FREE_PLAN)
        request_url = reverse("admin:codecov_auth_owner_change", args=[owner.ownerid])
        request = RequestFactory().get(request_url)
        request.user = self.staff_user
        inlines = self.owner_admin.get_inline_instances(request, owner)
        # Orgs in enterprise cloud have a token created automagically
        assert isinstance(inlines[0], OrgUploadTokenInline)

    def test_inline_orgwide_permissions(self):
        owner_in_cloud_plan = OwnerFactory(plan=PlanName.ENTERPRISE_CLOUD_YEARLY.value)
        org_token = OrganizationLevelTokenFactory(owner=owner_in_cloud_plan)
        owner_in_cloud_plan.save()
        org_token.save()
        request_url = reverse(
            "admin:codecov_auth_owner_change", args=[owner_in_cloud_plan.ownerid]
        )
        request = RequestFactory().get(request_url)
        request.user = self.staff_user
        inlines = self.owner_admin.get_inline_instances(request, owner_in_cloud_plan)
        inline_instance = inlines[0]
        assert (
            inline_instance.has_add_permission(request, owner_in_cloud_plan) == False
        )  # Should be false because it already has a token
        assert (
            inline_instance.has_delete_permission(request, owner_in_cloud_plan) == True
        )
        assert (
            inline_instance.has_change_permission(request, owner_in_cloud_plan) == False
        )

    def test_inline_orgwide_add_token_permission_no_token_and_user_in_enterprise_cloud_plan(
        self,
    ):
        owner = OwnerFactory(plan=DEFAULT_FREE_PLAN)
        assert OrganizationLevelToken.objects.filter(owner=owner).count() == 0
        request_url = reverse("admin:codecov_auth_owner_change", args=[owner.ownerid])
        request = RequestFactory().get(request_url)
        request.user = self.staff_user
        inlines = self.owner_admin.get_inline_instances(request, owner)
        inline_instance = inlines[0]
        assert inline_instance.has_add_permission(request, owner) == True

    def test_inline_orgwide_add_token_permission_no_token_user_not_in_enterprise_cloud_plan(
        self,
    ):
        owner_in_cloud_plan = OwnerFactory(plan=PlanName.ENTERPRISE_CLOUD_YEARLY.value)
        assert (
            OrganizationLevelToken.objects.filter(owner=owner_in_cloud_plan).count()
            == 0
        )
        request_url = reverse(
            "admin:codecov_auth_owner_change", args=[owner_in_cloud_plan.ownerid]
        )
        request = RequestFactory().get(request_url)
        request.user = self.staff_user
        inlines = self.owner_admin.get_inline_instances(request, owner_in_cloud_plan)
        inline_instance = inlines[0]
        assert inline_instance.has_add_permission(request, owner_in_cloud_plan) == True

    @patch(
        "codecov_auth.services.org_level_token_service.OrgLevelTokenService.refresh_token"
    )
    def test_org_token_refresh_request_calls_service_to_refresh_token(
        self, mock_refresh
    ):
        owner_in_cloud_plan = OwnerFactory(plan=PlanName.ENTERPRISE_CLOUD_YEARLY.value)
        org_token = OrganizationLevelTokenFactory(owner=owner_in_cloud_plan)
        owner_in_cloud_plan.save()
        org_token.save()
        request_url = reverse(
            "admin:codecov_auth_owner_change", args=[owner_in_cloud_plan.ownerid]
        )
        fake_data = {
            "staff": ["true"],
            "plan": ["users-enterprisem"],
            "plan_provider": [""],
            "plan_user_count": ["5"],
            "plan_activated_users": [""],
            "integration_id": [""],
            "bot": [""],
            "stripe_customer_id": [""],
            "stripe_subscription_id": [""],
            "organizations": [""],
            "organization_tokens-TOTAL_FORMS": ["1"],
            "organization_tokens-INITIAL_FORMS": ["0"],
            "organization_tokens-MIN_NUM_FORMS": ["0"],
            "organization_tokens-MAX_NUM_FORMS": ["1"],
            "organization_tokens-0-id": [str(org_token.id)],
            "organization_tokens-0-owner": [owner_in_cloud_plan.ownerid],
            "organization_tokens-0-valid_until_0": ["2023-08-08"],
            "organization_tokens-0-valid_until_1": ["17:01:14"],
            "organization_tokens-0-token_type": ["upload"],
            "organization_tokens-0-REFRESH": "on",
            "_continue": ["Save and continue editing"],
        }
        res = self.client.post(request_url, data=fake_data)

        # redirected to list page if form change is successful
        self.assertEqual(res.status_code, 302)
        mock_refresh.assert_called_with(str(org_token.id))

    @patch(
        "codecov_auth.services.org_level_token_service.OrgLevelTokenService.refresh_token"
    )
    def test_org_token_request_doesnt_call_service_to_refresh_token(self, mock_refresh):
        owner_in_cloud_plan = OwnerFactory(plan=PlanName.ENTERPRISE_CLOUD_YEARLY.value)
        org_token = OrganizationLevelTokenFactory(owner=owner_in_cloud_plan)
        owner_in_cloud_plan.save()
        org_token.save()
        request_url = reverse(
            "admin:codecov_auth_owner_change", args=[owner_in_cloud_plan.ownerid]
        )
        fake_data = {
            "staff": ["true"],
            "plan": ["users-enterprisem"],
            "plan_provider": [""],
            "plan_user_count": ["5"],
            "plan_activated_users": [""],
            "integration_id": [""],
            "bot": [""],
            "stripe_customer_id": [""],
            "stripe_subscription_id": [""],
            "organizations": [""],
            "organization_tokens-TOTAL_FORMS": ["1"],
            "organization_tokens-INITIAL_FORMS": ["0"],
            "organization_tokens-MIN_NUM_FORMS": ["0"],
            "organization_tokens-MAX_NUM_FORMS": ["1"],
            "organization_tokens-0-id": [str(org_token.id)],
            "organization_tokens-0-owner": [owner_in_cloud_plan.ownerid],
            "organization_tokens-0-valid_until_0": ["2023-08-08"],
            "organization_tokens-0-valid_until_1": ["17:01:14"],
            "organization_tokens-0-token_type": ["upload"],
            "_continue": ["Save and continue editing"],
        }
        res = self.client.post(request_url, data=fake_data)

        # redirected to list page if form change is successful
        self.assertEqual(res.status_code, 302)
        mock_refresh.assert_not_called()

    def test_start_trial_ui_display(self):
        owner = OwnerFactory(plan=DEFAULT_FREE_PLAN)

        res = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "extend_trial",
                ACTION_CHECKBOX_NAME: [owner.pk],
            },
        )
        assert res.status_code == 200
        assert "Extending trial for:" in str(res.content)

    @patch("shared.plan.service.PlanService.start_trial_manually")
    def test_start_trial_action(self, mock_start_trial_service):
        mock_start_trial_service.return_value = None
        org_to_be_trialed = OwnerFactory(plan=DEFAULT_FREE_PLAN)

        res = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "extend_trial",
                ACTION_CHECKBOX_NAME: [org_to_be_trialed.pk],
                "end_date": "2024-01-01 01:02:03",
                "extend_trial": True,
            },
        )
        assert res.status_code == 302
        assert mock_start_trial_service.called

    @patch("shared.plan.service.PlanService._start_trial_helper")
    def test_extend_trial_action(self, mock_start_trial_service):
        mock_start_trial_service.return_value = None
        org_to_be_trialed = OwnerFactory(plan=DEFAULT_FREE_PLAN)
        org_to_be_trialed.plan = PlanName.TRIAL_PLAN_NAME.value
        org_to_be_trialed.save()

        res = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "extend_trial",
                ACTION_CHECKBOX_NAME: [org_to_be_trialed.pk],
                "end_date": "2024-01-01 01:02:03",
                "extend_trial": True,
            },
        )
        assert res.status_code == 302
        assert mock_start_trial_service.called
        assert mock_start_trial_service.call_args.kwargs == {"is_extension": True}

    @patch("shared.plan.service.PlanService.start_trial_manually")
    def test_start_trial_paid_plan(self, mock_start_trial_service):
        mock_start_trial_service.side_effect = ValidationError(
            "Cannot trial from a paid plan"
        )

        org_to_be_trialed = OwnerFactory(plan=DEFAULT_FREE_PLAN)

        res = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "extend_trial",
                ACTION_CHECKBOX_NAME: [org_to_be_trialed.pk],
                "end_date": "2024-01-01 01:02:03",
                "extend_trial": True,
            },
        )
        assert res.status_code == 302
        assert mock_start_trial_service.called

    def test_account_widget(self):
        owner = OwnerFactory(
            user=UserFactory(), plan=PlanName.ENTERPRISE_CLOUD_YEARLY.value
        )
        rf = RequestFactory()
        get_request = rf.get(f"/admin/codecov_auth/owner/{owner.ownerid}/change/")
        get_request.user = self.staff_user
        sample_input = {
            "change": True,
            "fields": ["account", "plan", "uses_invoice", "staff"],
        }
        form = self.owner_admin.get_form(request=get_request, obj=owner, **sample_input)
        # admin user cannot create, edit, or delete Account objects from the OwnerAdmin
        self.assertFalse(form.base_fields["account"].widget.can_add_related)
        self.assertFalse(form.base_fields["account"].widget.can_change_related)
        self.assertFalse(form.base_fields["account"].widget.can_delete_related)

    def _plan_field(self, owner):
        rf = RequestFactory()
        get_request = rf.get(f"/admin/codecov_auth/owner/{owner.ownerid}/change/")
        get_request.user = self.staff_user
        form = self.owner_admin.get_form(
            request=get_request, obj=owner, change=True, fields=["plan"]
        )
        return form.base_fields["plan"]

    def test_plan_field_has_no_blank_choice(self):
        self.assertFalse(Owner._meta.get_field("plan").blank)
        owner = OwnerFactory(plan=PlanName.CODECOV_PRO_YEARLY.value)
        plan_field = self._plan_field(owner)
        self.assertTrue(plan_field.required)
        self.assertNotIn("", [value for value, _ in plan_field.choices])

    def test_plan_field_keeps_retired_plan_of_current_owner(self):
        owner = OwnerFactory(plan=PlanName.BASIC_PLAN_NAME.value)
        plan_field = self._plan_field(owner)
        self.assertIn(
            PlanName.BASIC_PLAN_NAME.value,
            [value for value, _ in plan_field.choices],
        )


class GithubAppInstallationAdminTest(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        self.installation_admin = GithubAppInstallationAdmin(
            GithubAppInstallation, AdminSite()
        )

    def test_changelist_page(self):
        owner = OwnerFactory(service="github", username="acme")
        GithubAppInstallationFactory(owner=owner, name="list-app")
        response = self.client.get(
            reverse("admin:codecov_auth_githubappinstallation_changelist")
        )
        self.assertEqual(response.status_code, 200)
        content = response.content.decode("utf-8")
        assert "list-app" in content
        assert "github/acme" in content

    def test_detail_page(self):
        installation = GithubAppInstallationFactory(name="detail-app")
        response = self.client.get(
            reverse(
                "admin:codecov_auth_githubappinstallation_change",
                args=[installation.pk],
            )
        )
        self.assertEqual(response.status_code, 200)

    def test_coverage_all_repos(self):
        installation = GithubAppInstallationFactory(repository_service_ids=None)
        assert self.installation_admin.coverage(installation) == "all repos"

    def test_coverage_scoped_repos(self):
        installation = GithubAppInstallationFactory(
            repository_service_ids=["1", "2", "3"]
        )
        assert self.installation_admin.coverage(installation) == "3 repo(s)"

    def test_owner_link(self):
        owner = OwnerFactory(service="github", username="acme")
        installation = GithubAppInstallationFactory(owner=owner)
        result = self.installation_admin.owner_link(installation)
        assert "github/acme" in result
        assert reverse("admin:codecov_auth_owner_change", args=[owner.pk]) in result

    def test_no_add_or_delete_permission(self):
        request = RequestFactory().get("/")
        request.user = self.staff_user
        assert self.installation_admin.has_add_permission(request) is False
        assert self.installation_admin.has_delete_permission(request) is False

    def test_covered_repositories_scoped(self):
        owner = OwnerFactory(service="github")
        covered = RepositoryFactory(author=owner, name="covered-repo", service_id="111")
        RepositoryFactory(author=owner, name="other-repo", service_id="222")
        installation = GithubAppInstallationFactory(
            owner=owner, repository_service_ids=["111"]
        )

        result = self.installation_admin.covered_repositories(installation)
        assert "covered-repo" in result
        assert "other-repo" not in result
        assert reverse("admin:core_repository_change", args=[covered.repoid]) in result

    def test_covered_repositories_all_repos_links_to_changelist(self):
        owner = OwnerFactory(service="github")
        RepositoryFactory(author=owner, name="repo-a", service_id="1")
        RepositoryFactory(author=owner, name="repo-b", service_id="2")
        installation = GithubAppInstallationFactory(
            owner=owner, repository_service_ids=None
        )

        result = self.installation_admin.covered_repositories(installation)
        expected_url = (
            reverse("admin:core_repository_changelist")
            + f"?author__ownerid__exact={owner.ownerid}"
        )
        assert expected_url in result
        assert "View all 2 repositories for this owner" in result
        # Individual repos are not listed for the "all repos" case.
        assert "repo-a" not in result

    def test_covered_repositories_all_repos_changelist_link_is_allowed(self):
        owner = OwnerFactory(service="github")
        RepositoryFactory(author=owner, name="repo-a", service_id="1")
        response = self.client.get(
            reverse("admin:core_repository_changelist"),
            {"author__ownerid__exact": owner.ownerid},
        )
        self.assertEqual(response.status_code, 200)
        assert "repo-a" in response.content.decode("utf-8")

    def test_covered_repositories_empty(self):
        installation = GithubAppInstallationFactory(repository_service_ids=[])
        assert self.installation_admin.covered_repositories(installation) == "-"

    def test_covered_repositories_truncates(self):
        owner = OwnerFactory(service="github")
        for i in range(3):
            RepositoryFactory(author=owner, name=f"repo-{i}", service_id=str(i))
        installation = GithubAppInstallationFactory(
            owner=owner, repository_service_ids=["0", "1", "2"]
        )
        self.installation_admin.COVERED_REPOS_DISPLAY_LIMIT = 2

        result = self.installation_admin.covered_repositories(installation)
        assert "Showing 2 of 3 covered repositories." in result

    def test_detail_page_shows_covered_repositories(self):
        owner = OwnerFactory(service="github")
        RepositoryFactory(author=owner, name="detail-repo", service_id="900")
        installation = GithubAppInstallationFactory(
            owner=owner, repository_service_ids=["900"]
        )
        response = self.client.get(
            reverse(
                "admin:codecov_auth_githubappinstallation_change",
                args=[installation.pk],
            )
        )
        self.assertEqual(response.status_code, 200)
        assert "detail-repo" in response.content.decode("utf-8")


class UserAdminTest(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        admin_site = AdminSite()
        admin_site.register(User)
        self.owner_admin = UserAdmin(User, admin_site)

    def test_user_admin_list_page(self):
        user = UserFactory()
        res = self.client.get(reverse("admin:codecov_auth_user_changelist"))
        assert res.status_code == 200
        assert user.name in res.content.decode("utf-8")
        assert user.email in res.content.decode("utf-8")

    def test_user_admin_detail_page(self):
        user = UserFactory()
        res = self.client.get(reverse("admin:codecov_auth_user_change", args=[user.pk]))
        assert res.status_code == 200
        assert user.name in res.content.decode("utf-8")
        assert user.email in res.content.decode("utf-8")
        assert str(user.external_id) in res.content.decode("utf-8")


class SentryUserAdminTest(TestCase):
    def setUp(self) -> None:
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        admin_site = AdminSite()
        admin_site.register(User)
        admin_site.register(SentryUser)
        self.owner_admin = UserAdmin(User, admin_site)

    def test_user_admin_list_page(self):
        sentry_user = SentryUserFactory()
        res = self.client.get(reverse("admin:codecov_auth_sentryuser_changelist"))
        assert res.status_code == 200
        res.content.decode("utf-8")
        assert sentry_user.name in res.content.decode("utf-8")
        assert sentry_user.email in res.content.decode("utf-8")

    def test_user_admin_detail_page(self):
        sentry_user = SentryUserFactory()
        res = self.client.get(
            reverse("admin:codecov_auth_sentryuser_change", args=[sentry_user.pk])
        )
        assert res.status_code == 200
        assert sentry_user.name in res.content.decode("utf-8")
        assert sentry_user.email in res.content.decode("utf-8")
        assert sentry_user.access_token not in res.content.decode("utf-8")
        assert sentry_user.refresh_token not in res.content.decode("utf-8")


def create_stale_users(
    account: Account | None = None,
) -> tuple[list[Owner], list[Owner]]:
    org_1 = OwnerFactory(account=account)
    org_2 = OwnerFactory(account=account)

    now = timezone.now()

    user_1 = OwnerFactory(user=UserFactory())  # stale, neither session nor PR

    user_2 = OwnerFactory(user=UserFactory())  # semi-stale, semi-old session
    SessionFactory(owner=user_2, lastseen=now - timedelta(days=45))

    user_3 = OwnerFactory(user=UserFactory())  # stale, old session
    SessionFactory(owner=user_3, lastseen=now - timedelta(days=120))

    user_4 = OwnerFactory(user=UserFactory())  # semi-stale, semi-old PR
    pull = PullFactory(
        repository=RepositoryFactory(),
        author=user_4,
    )
    pull.updatestamp = now - timedelta(days=45)
    super(Pull, pull).save()  # `Pull` overrides the `updatestamp` on each save

    user_5 = OwnerFactory(user=UserFactory())  # stale, old PR
    pull = PullFactory(
        repository=RepositoryFactory(),
        author=user_5,
    )
    pull.updatestamp = now - timedelta(days=120)
    super(Pull, pull).save()  # `Pull` overrides the `updatestamp` on each save

    org_1.plan_activated_users = [
        user_1.ownerid,
        user_2.ownerid,
    ]
    org_1.save()

    org_2.plan_activated_users = [
        user_3.ownerid,
        user_4.ownerid,
        user_5.ownerid,
    ]
    org_2.save()

    return ([org_1, org_2], [user_1, user_2, user_3, user_4, user_5])


@pytest.mark.django_db
def test_stale_user_cleanup():
    orgs, users = create_stale_users()

    # remove stale users with default > 90 days
    removed_users, affected_orgs = find_and_remove_stale_users(orgs)
    assert removed_users == {users[0].ownerid, users[2].ownerid, users[4].ownerid}
    assert affected_orgs == {orgs[0].ownerid, orgs[1].ownerid}

    orgs = list(
        Owner.objects.filter(ownerid__in=[org.ownerid for org in orgs])
    )  # re-fetch orgs
    # all good, nothing to do
    removed_users, affected_orgs = find_and_remove_stale_users(orgs)
    assert removed_users == set()
    assert affected_orgs == set()

    # remove even more stale users
    removed_users, affected_orgs = find_and_remove_stale_users(orgs, timedelta(days=30))
    assert removed_users == {users[1].ownerid, users[3].ownerid}
    assert affected_orgs == {orgs[0].ownerid, orgs[1].ownerid}

    orgs = list(
        Owner.objects.filter(ownerid__in=[org.ownerid for org in orgs])
    )  # re-fetch orgs
    # all the users have been deactivated by now
    for org in orgs:
        assert len(org.plan_activated_users) == 0


class AccountAdminTest(TestCase):
    def setUp(self):
        staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=staff_user)
        admin_site = AdminSite()
        admin_site.register(Account)
        admin_site.register(StripeBilling)
        admin_site.register(InvoiceBilling)
        admin_site.register(AccountsUsers)
        self.account_admin = AccountAdmin(Account, admin_site)

        self.account = AccountFactory(plan_seat_count=4, free_seat_count=2)
        self.org_1 = OwnerFactory(account=self.account)
        self.org_2 = OwnerFactory(account=self.account)
        self.owner_with_user_1 = OwnerFactory(user=UserFactory())
        self.owner_with_user_2 = OwnerFactory(user=UserFactory())
        self.owner_with_user_3 = OwnerFactory(user=UserFactory())
        self.owner_without_user_1 = OwnerFactory(user=None)
        self.owner_without_user_2 = OwnerFactory(user=None)
        self.student = OwnerFactory(user=UserFactory(), student=True)
        self.org_1.plan_activated_users = [
            self.owner_with_user_2.ownerid,
            self.owner_with_user_3.ownerid,
            self.owner_without_user_1.ownerid,
            self.student.ownerid,
            self.owner_without_user_2.ownerid,
        ]
        self.org_2.plan_activated_users = [
            self.owner_with_user_2.ownerid,
            self.owner_with_user_3.ownerid,
            self.owner_without_user_1.ownerid,
            self.student.ownerid,
            self.owner_with_user_1.ownerid,
        ]
        self.org_1.save()
        self.org_2.save()

    def test_list_page(self):
        res = self.client.get(reverse("admin:codecov_auth_account_changelist"))
        self.assertEqual(res.status_code, 200)
        decoded_res = res.content.decode("utf-8")
        self.assertIn("column-name", decoded_res)
        self.assertIn("column-is_active", decoded_res)
        self.assertIn(
            '<a href="/admin/codecov_auth/account/add/" class="addlink">', decoded_res
        )
        self.assertIn(
            '<option value="link_users_to_account">Link Users to Account</option>',
            decoded_res,
        )

    def test_detail_page(self):
        res = self.client.get(
            reverse("admin:codecov_auth_account_change", args=[self.account.pk])
        )
        self.assertEqual(res.status_code, 200)
        decoded_res = res.content.decode("utf-8")
        self.assertIn(
            '<option value="users-developer" selected>USERS_DEVELOPER</option>',
            decoded_res,
        )
        self.assertIn("Organizations (read only)", decoded_res)
        self.assertIn("Stripe Billing (click save to commit changes)", decoded_res)
        self.assertIn("Invoice Billing (click save to commit changes)", decoded_res)

    def test_link_users_to_account(self):
        self.assertEqual(AccountsUsers.objects.all().count(), 0)
        self.assertEqual(self.account.accountsusers_set.all().count(), 0)

        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "link_users_to_account",
                ACTION_CHECKBOX_NAME: [self.account.pk],
            },
        )
        self.assertEqual(res.status_code, 302)
        self.assertEqual(res.url, "/admin/codecov_auth/account/")
        messages = list(res.wsgi_request._messages)
        self.assertEqual(messages[0].message, "Created a User for 2 Owners")
        self.assertEqual(
            messages[1].message, "Created 6 AccountsUsers, removed 0 AccountsUsers"
        )

        self.assertEqual(AccountsUsers.objects.all().count(), 6)
        self.assertEqual(
            AccountsUsers.objects.filter(account_id=self.account.id).count(), 6
        )

        for org in [self.org_1, self.org_2]:
            for active_owner_id in org.plan_activated_users:
                owner_obj = Owner.objects.get(pk=active_owner_id)
                self.assertTrue(
                    AccountsUsers.objects.filter(
                        account=self.account, user_id=owner_obj.user_id
                    ).exists()
                )

        # another user joins
        another_owner_with_user = OwnerFactory(user=UserFactory())
        self.org_1.plan_activated_users.append(another_owner_with_user.ownerid)
        self.org_1.save()

        # rerun action to re-sync
        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "link_users_to_account",
                ACTION_CHECKBOX_NAME: [self.account.pk],
            },
        )
        self.assertEqual(res.status_code, 302)
        self.assertEqual(res.url, "/admin/codecov_auth/account/")
        messages = list(res.wsgi_request._messages)
        self.assertEqual(messages[2].message, "Created a User for 0 Owners")
        self.assertEqual(
            messages[3].message, "Created 1 AccountsUsers, removed 0 AccountsUsers"
        )

        self.assertEqual(AccountsUsers.objects.all().count(), 7)
        self.assertEqual(
            AccountsUsers.objects.filter(account_id=self.account.id).count(), 7
        )
        self.assertIn(
            another_owner_with_user.user_id,
            self.account.accountsusers_set.all().values_list("user_id", flat=True),
        )

    def test_link_users_to_account_not_enough_seats(self):
        self.assertEqual(AccountsUsers.objects.all().count(), 0)
        self.account.plan_seat_count = 1
        self.account.save()
        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "link_users_to_account",
                ACTION_CHECKBOX_NAME: [self.account.pk],
            },
        )
        self.assertEqual(res.status_code, 302)
        self.assertEqual(res.url, "/admin/codecov_auth/account/")
        messages = list(res.wsgi_request._messages)
        self.assertEqual(
            messages[0].message,
            "Request failed: Account plan does not have enough seats; current plan activated users (non-students): 5, total seats for account: 3",
        )
        self.assertEqual(AccountsUsers.objects.all().count(), 0)

    def test_seat_check(self):
        # edge case: User has multiple Owners, one of which is a Student, but should still count as 1 seat on this Account
        user = self.owner_with_user_1.user
        OwnerFactory(
            service="gitlab", user=user, student=False
        )  # another owner on this user
        OwnerFactory(
            service="bitbucket", user=user, student=True
        )  # student owner on this user

        self.assertEqual(AccountsUsers.objects.all().count(), 0)
        self.account.plan_seat_count = 1
        self.account.save()
        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "seat_check",
                ACTION_CHECKBOX_NAME: [self.account.pk],
            },
        )
        self.assertEqual(res.status_code, 302)
        self.assertEqual(res.url, "/admin/codecov_auth/account/")
        messages = list(res.wsgi_request._messages)
        self.assertEqual(
            messages[0].message,
            "Request failed: Account plan does not have enough seats; current plan activated users (non-students): 5, total seats for account: 3",
        )

        self.account.plan_seat_count = 10
        self.account.save()
        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "seat_check",
                ACTION_CHECKBOX_NAME: [self.account.pk],
            },
        )
        self.assertEqual(res.status_code, 302)
        self.assertEqual(res.url, "/admin/codecov_auth/account/")
        messages = list(res.wsgi_request._messages)
        self.assertEqual(
            messages[1].message,
            "Request succeeded: Account plan has enough seats! current plan activated users (non-students): 5, total seats for account: 12",
        )
        self.assertEqual(AccountsUsers.objects.all().count(), 0)

    def test_link_users_to_account_remove_unneeded_account_users(self):
        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "link_users_to_account",
                ACTION_CHECKBOX_NAME: [self.account.pk],
            },
        )
        self.assertEqual(res.status_code, 302)
        self.assertEqual(res.url, "/admin/codecov_auth/account/")
        messages = list(res.wsgi_request._messages)
        self.assertEqual(messages[0].message, "Created a User for 2 Owners")
        self.assertEqual(
            messages[1].message, "Created 6 AccountsUsers, removed 0 AccountsUsers"
        )

        self.assertEqual(AccountsUsers.objects.all().count(), 6)
        self.assertEqual(
            AccountsUsers.objects.filter(account_id=self.account.id).count(), 6
        )

        for org in [self.org_1, self.org_2]:
            for active_owner_id in org.plan_activated_users:
                owner_obj = Owner.objects.get(pk=active_owner_id)
                self.assertTrue(
                    AccountsUsers.objects.filter(
                        account=self.account, user_id=owner_obj.user_id
                    ).exists()
                )

        # disconnect one of the orgs
        self.org_2.account = None
        self.org_2.save()

        # re-sync to remove Account users from org 2 that are not connected to other account orgs (just owner_with_user_1)
        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "link_users_to_account",
                ACTION_CHECKBOX_NAME: [self.account.pk],
            },
        )
        self.assertEqual(res.status_code, 302)
        self.assertEqual(res.url, "/admin/codecov_auth/account/")
        messages = list(res.wsgi_request._messages)
        self.assertEqual(messages[2].message, "Created a User for 0 Owners")
        self.assertEqual(
            messages[3].message, "Created 0 AccountsUsers, removed 1 AccountsUsers"
        )

        self.assertEqual(AccountsUsers.objects.all().count(), 5)
        self.assertEqual(
            AccountsUsers.objects.filter(account_id=self.account.id).count(), 5
        )
        still_connected = [
            self.owner_with_user_2,
            self.owner_with_user_3,
            self.owner_without_user_1,
            self.owner_without_user_2,
            self.student,
        ]
        for owner in still_connected:
            owner.refresh_from_db()
            self.assertTrue(
                AccountsUsers.objects.filter(
                    account=self.account, user_id=owner.user_id
                ).exists()
            )

        self.owner_with_user_1.refresh_from_db()  # removed user
        # no longer connected to account
        self.assertFalse(
            AccountsUsers.objects.filter(
                account=self.account, user_id=self.owner_with_user_1.user_id
            ).exists()
        )
        # still connected to org
        self.assertIn(
            self.owner_with_user_1.ownerid,
            Owner.objects.get(pk=self.org_2.pk).plan_activated_users,
        )
        # user object still exists, with no account connections
        self.assertIsNotNone(self.owner_with_user_1.user_id)
        self.assertFalse(
            AccountsUsers.objects.filter(user=self.owner_with_user_1.user).exists()
        )

    def test_deactivate_stale_users(self):
        account = AccountFactory()
        orgs, users = create_stale_users(account)

        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "deactivate_stale_users",
                ACTION_CHECKBOX_NAME: [account.pk],
            },
        )
        messages = list(res.wsgi_request._messages)
        self.assertEqual(
            messages[-1].message, "Removed 3 stale users from 2 affected organizations."
        )

        res = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "deactivate_stale_users",
                ACTION_CHECKBOX_NAME: [account.pk],
            },
        )
        messages = list(res.wsgi_request._messages)
        self.assertEqual(
            messages[-1].message,
            "No stale users found in selected accounts / organizations.",
        )


class StripeBillingAdminTest(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        admin_site = AdminSite()
        admin_site.register(StripeBilling)
        self.stripe_admin = StripeBillingAdmin(StripeBilling, admin_site)
        self.account = AccountFactory()
        self.obj = StripeBillingFactory(account=self.account)

    def test_account_widget(self):
        rf = RequestFactory()
        get_request = rf.get(f"/admin/codecov_auth/stripebilling/{self.obj.id}/change/")
        sample_input = {
            "change": True,
            "fields": [
                "id",
                "created_at",
                "updated_at",
                "account",
                "customer_id",
                "subscription_id",
                "is_active",
            ],
        }
        form = self.stripe_admin.get_form(
            request=get_request, obj=self.obj, **sample_input
        )
        # admin user cannot create, edit, or delete Account objects from the StripeBillingAdmin
        self.assertFalse(form.base_fields["account"].widget.can_add_related)
        self.assertFalse(form.base_fields["account"].widget.can_change_related)
        self.assertFalse(form.base_fields["account"].widget.can_delete_related)


class InvoiceBillingAdminTest(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        admin_site = AdminSite()
        admin_site.register(InvoiceBilling)
        self.invoice_admin = InvoiceBillingAdmin(InvoiceBilling, admin_site)
        self.account = AccountFactory()
        self.obj = InvoiceBillingFactory(account=self.account)

    def test_account_widget(self):
        rf = RequestFactory()
        get_request = rf.get(
            f"/admin/codecov_auth/invoicebilling/{self.obj.id}/change/"
        )
        sample_input = {
            "change": True,
            "fields": [
                "id",
                "created_at",
                "updated_at",
                "account",
                "account_manager",
                "invoice_notes",
                "is_active",
            ],
        }
        form = self.invoice_admin.get_form(
            request=get_request, obj=self.obj, **sample_input
        )
        # admin user cannot create, edit, or delete Account objects from the InvoiceBillingAdmin
        self.assertFalse(form.base_fields["account"].widget.can_add_related)
        self.assertFalse(form.base_fields["account"].widget.can_change_related)
        self.assertFalse(form.base_fields["account"].widget.can_delete_related)


class PlanAdminTest(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        admin_site = AdminSite()
        admin_site.register(Plan)

        self.tier = TierFactory()
        self.plan = PlanFactory(name=DEFAULT_FREE_PLAN, tier=self.tier)

    def test_plan_admin_modal_display(self):
        response = self.client.get(
            reverse("admin:codecov_auth_plan_change", args=[self.plan.pk])
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, self.plan.name)

    def test_plan_modal_tiers_display(self):
        response = self.client.get(
            reverse("admin:codecov_auth_plan_change", args=[self.plan.pk])
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, self.tier.tier_name)

    def test_add_plans_modal_action(self):
        data = {
            "action": "add_plans",
            ACTION_CHECKBOX_NAME: [self.plan.pk],
            "tier_id": self.tier.pk,
        }
        response = self.client.post(
            reverse("admin:codecov_auth_plan_changelist"), data=data
        )
        self.assertEqual(response.status_code, 302)
        self.assertEqual(response.url, "/admin/codecov_auth/plan/")

    def test_plan_change_form(self):
        response = self.client.get(
            reverse("admin:codecov_auth_plan_change", args=[self.plan.pk])
        )
        self.assertEqual(response.status_code, 200)
        for field in [
            "tier",
            "name",
            "marketing_name",
            "base_unit_price",
            "benefits",
            "billing_rate",
            "is_active",
            "max_seats",
            "monthly_uploads_limit",
            "paid_plan",
        ]:
            self.assertContains(response, f"id_{field}")

    def test_plan_change_form_validation(self):
        self.plan.base_unit_price = -10
        self.plan.save()

        response = self.client.post(
            reverse("admin:codecov_auth_plan_change", args=[self.plan.pk]),
            {
                "tier": self.tier.pk,
                "name": self.plan.name,
                "marketing_name": self.plan.marketing_name,
                "base_unit_price": -10,
                "benefits": self.plan.benefits,
                "is_active": self.plan.is_active,
                "paid_plan": self.plan.paid_plan,
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Base unit price cannot be negative.")

        response = self.client.post(
            reverse("admin:codecov_auth_plan_change", args=[self.plan.pk]),
            {
                "tier": self.tier.pk,
                "name": self.plan.name,
                "marketing_name": self.plan.marketing_name,
                "base_unit_price": self.plan.base_unit_price,
                "benefits": self.plan.benefits,
                "is_active": self.plan.is_active,
                "max_seats": -5,
                "paid_plan": self.plan.paid_plan,
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Max seats cannot be negative.")

        response = self.client.post(
            reverse("admin:codecov_auth_plan_change", args=[self.plan.pk]),
            {
                "tier": self.tier.pk,
                "name": self.plan.name,
                "marketing_name": self.plan.marketing_name,
                "benefits": self.plan.benefits,
                "is_active": self.plan.is_active,
                "monthly_uploads_limit": -5,
                "paid_plan": self.plan.paid_plan,
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Monthly uploads limit cannot be negative.")


class TierAdminTest(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)
        admin_site = AdminSite()
        admin_site.register(Tier)

        self.tier = TierFactory()
        self.plan = PlanFactory(name=DEFAULT_FREE_PLAN, tier=self.tier)

    def test_tier_modal_plans_display(self):
        response = self.client.get(
            reverse("admin:codecov_auth_tier_change", args=[self.tier.pk])
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, self.tier.tier_name)

    def test_add_plans_modal_action(self):
        data = {
            "action": "add_plans",
            ACTION_CHECKBOX_NAME: [self.plan.pk],
            "tier_id": self.tier.pk,
        }
        response = self.client.post(
            reverse("admin:codecov_auth_tier_changelist"), data=data
        )
        self.assertEqual(response.status_code, 302)
        self.assertEqual(response.url, "/admin/codecov_auth/tier/")

    def test_tier_change_form(self):
        response = self.client.get(
            reverse("admin:codecov_auth_tier_change", args=[self.tier.pk])
        )
        self.assertEqual(response.status_code, 200)
        for field in [
            "tier_name",
            "bundle_analysis",
            "test_analytics",
            "flaky_test_detection",
            "project_coverage",
            "private_repo_support",
        ]:
            self.assertContains(response, f"id_{field}")


class OwnerToBeDeletedAdminTest(TestCase):
    def setUp(self):
        self.superuser = UserFactory(is_staff=True, is_superuser=True)
        self.member_user = UserFactory(is_staff=True, staff_role="member")
        self.viewer_user = UserFactory(is_staff=True, staff_role="viewer")
        admin_site = AdminSite()
        self.model_admin = OwnerToBeDeletedAdmin(OwnerToBeDeleted, admin_site)

    def _request_for(self, user):
        request = RequestFactory().get("/admin/")
        request.user = user
        return request

    def test_members_and_admins_can_view_viewers_cannot(self):
        for user in (self.superuser, self.member_user):
            request = self._request_for(user)
            assert self.model_admin.has_module_permission(request) is True
            assert self.model_admin.has_view_permission(request) is True

        viewer_request = self._request_for(self.viewer_user)
        assert self.model_admin.has_module_permission(viewer_request) is False
        assert self.model_admin.has_view_permission(viewer_request) is False

    def test_is_read_only(self):
        request = self._request_for(self.superuser)
        assert self.model_admin.has_add_permission(request) is False
        assert self.model_admin.has_change_permission(request) is False
        assert self.model_admin.has_delete_permission(request) is False

    def test_actions_only_for_admins(self):
        admin_actions = self.model_admin.get_actions(self._request_for(self.superuser))
        member_actions = self.model_admin.get_actions(
            self._request_for(self.member_user)
        )
        viewer_actions = self.model_admin.get_actions(
            self._request_for(self.viewer_user)
        )

        assert "place_on_hold" in admin_actions
        assert "release_from_hold" in admin_actions
        assert "reconnect_owner" in admin_actions
        assert member_actions == {}
        assert viewer_actions == {}

    def test_owner_link_resolves_owner(self):
        owner = OwnerFactory()
        record = OwnerToBeDeleted.objects.create(owner_id=owner.ownerid)
        link = self.model_admin.owner_link(record)
        assert reverse("admin:codecov_auth_owner_change", args=[owner.ownerid]) in link

    def test_owner_link_missing_owner(self):
        record = OwnerToBeDeleted.objects.create(owner_id=99999999)
        assert "missing" in self.model_admin.owner_link(record)

    def test_requested_by_link(self):
        requester = UserFactory(name="Deleter", email="deleter@example.com")
        record = OwnerToBeDeleted.objects.create(
            owner_id=OwnerFactory().ownerid, requested_by=requester
        )
        link = self.model_admin.requested_by_link(record)
        assert "deleter@example.com" in link
        assert reverse("admin:codecov_auth_user_change", args=[requester.pk]) in link

    def test_requested_by_link_none(self):
        record = OwnerToBeDeleted.objects.create(owner_id=OwnerFactory().ownerid)
        assert self.model_admin.requested_by_link(record) == "-"

    def test_changelist_visible_to_superuser_and_member(self):
        OwnerToBeDeleted.objects.create(owner_id=OwnerFactory().ownerid)
        for user in (self.superuser, self.member_user):
            self.client.force_login(user=user)
            response = self.client.get(
                reverse("admin:codecov_auth_ownertobedeleted_changelist")
            )
            self.assertEqual(response.status_code, 200)

    def test_changelist_forbidden_to_viewer(self):
        self.client.force_login(user=self.viewer_user)
        response = self.client.get(
            reverse("admin:codecov_auth_ownertobedeleted_changelist")
        )
        self.assertEqual(response.status_code, 403)

    def test_place_on_hold_action(self):
        self.client.force_login(user=self.superuser)
        record = OwnerToBeDeleted.objects.create(owner_id=OwnerFactory().ownerid)
        response = self.client.post(
            reverse("admin:codecov_auth_ownertobedeleted_changelist"),
            {"action": "place_on_hold", ACTION_CHECKBOX_NAME: [record.pk]},
        )
        self.assertEqual(response.status_code, 302)
        record.refresh_from_db()
        assert record.on_hold is True

    def test_release_from_hold_action(self):
        self.client.force_login(user=self.superuser)
        record = OwnerToBeDeleted.objects.create(
            owner_id=OwnerFactory().ownerid, on_hold=True
        )
        response = self.client.post(
            reverse("admin:codecov_auth_ownertobedeleted_changelist"),
            {"action": "release_from_hold", ACTION_CHECKBOX_NAME: [record.pk]},
        )
        self.assertEqual(response.status_code, 302)
        record.refresh_from_db()
        assert record.on_hold is False

    def test_actions_unavailable_to_member(self):
        self.client.force_login(user=self.member_user)
        record = OwnerToBeDeleted.objects.create(owner_id=OwnerFactory().ownerid)
        response = self.client.post(
            reverse("admin:codecov_auth_ownertobedeleted_changelist"),
            {"action": "place_on_hold", ACTION_CHECKBOX_NAME: [record.pk]},
        )
        # Unavailable action re-renders the changelist rather than acting.
        self.assertEqual(response.status_code, 200)
        record.refresh_from_db()
        assert record.on_hold is False

    def test_actions_forbidden_to_viewer(self):
        self.client.force_login(user=self.viewer_user)
        record = OwnerToBeDeleted.objects.create(owner_id=OwnerFactory().ownerid)
        response = self.client.post(
            reverse("admin:codecov_auth_ownertobedeleted_changelist"),
            {"action": "place_on_hold", ACTION_CHECKBOX_NAME: [record.pk]},
        )
        self.assertEqual(response.status_code, 403)
        record.refresh_from_db()
        assert record.on_hold is False

    def test_reconnect_requires_on_hold(self):
        self.client.force_login(user=self.superuser)
        record = OwnerToBeDeleted.objects.create(
            owner_id=OwnerFactory().ownerid, on_hold=False
        )
        response = self.client.post(
            reverse("admin:codecov_auth_ownertobedeleted_changelist"),
            {"action": "reconnect_owner", ACTION_CHECKBOX_NAME: [record.pk]},
            follow=True,
        )
        messages = [str(m) for m in response.context["messages"]]
        assert any("on hold" in m for m in messages)
        assert OwnerToBeDeleted.objects.filter(pk=record.pk).exists()

    def test_reconnect_select_interstitial_searches(self):
        self.client.force_login(user=self.superuser)
        original = OwnerFactory(service="to_be_deleted")
        source = OwnerFactory(service="github", username="realuser", name="Real User")
        record = OwnerToBeDeleted.objects.create(
            owner_id=original.ownerid, on_hold=True
        )
        response = self.client.post(
            reverse("admin:codecov_auth_ownertobedeleted_changelist"),
            {
                "action": "reconnect_owner",
                ACTION_CHECKBOX_NAME: [record.pk],
                "reconnect_step": "select",
                "do_search": "Search",
                "owner_search": "realuser",
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, str(source.ownerid))
        # The obfuscated original must not be offered as a reconnect candidate.
        self.assertNotContains(response, f'value="{original.ownerid}"')

    def test_reconnect_confirm_interstitial_shows_data(self):
        self.client.force_login(user=self.superuser)
        original = OwnerFactory(service="to_be_deleted")
        source = OwnerFactory(
            service="github", username="realuser", email="real@example.com"
        )
        record = OwnerToBeDeleted.objects.create(
            owner_id=original.ownerid, on_hold=True
        )
        response = self.client.post(
            reverse("admin:codecov_auth_ownertobedeleted_changelist"),
            {
                "action": "reconnect_owner",
                ACTION_CHECKBOX_NAME: [record.pk],
                "reconnect_step": "select",
                "do_continue": "Continue",
                "source_ownerid": source.ownerid,
            },
        )
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "real@example.com")
        self.assertContains(response, "github")

    def test_reconnect_confirm_performs_merge(self):
        self.client.force_login(user=self.superuser)
        original = OwnerFactory(service="to_be_deleted", username="deleted_user_1")
        source = OwnerFactory(
            service="github",
            service_id="55555",
            username="realuser",
            email="real@example.com",
        )
        source_session = SessionFactory(owner=source)
        record = OwnerToBeDeleted.objects.create(
            owner_id=original.ownerid, on_hold=True
        )
        response = self.client.post(
            reverse("admin:codecov_auth_ownertobedeleted_changelist"),
            {
                "action": "reconnect_owner",
                ACTION_CHECKBOX_NAME: [record.pk],
                "reconnect_step": "confirm",
                "do_confirm": "Confirm reconnect",
                "source_ownerid": source.ownerid,
            },
        )
        self.assertEqual(response.status_code, 302)
        original.refresh_from_db()
        assert original.service == "github"
        assert original.service_id == "55555"
        assert original.username == "realuser"
        # Source owner is merged away and the deletion request is gone.
        assert not Owner.objects.filter(ownerid=source.ownerid).exists()
        assert not OwnerToBeDeleted.objects.filter(pk=record.pk).exists()
        # The source's session was repointed to the original.
        source_session.refresh_from_db()
        assert source_session.owner_id == original.ownerid


class ReconnectOwnerServiceTest(TestCase):
    def test_merge_restores_identity_and_repoints_references(self):
        original = OwnerFactory(
            service="to_be_deleted",
            username="deleted_user_9",
            name="[DELETED_USER_9]",
            email="deleted_9@deleted.codecov.io",
            oauth_token=None,
        )
        source = OwnerFactory(
            service="github",
            service_id="98765",
            username="comeback",
            name="Come Back",
            email="comeback@example.com",
        )
        session = SessionFactory(owner=source)
        record = OwnerToBeDeleted.objects.create(
            owner_id=original.ownerid, on_hold=True
        )

        result = reconnect_owner(
            original_ownerid=original.ownerid, source_ownerid=source.ownerid
        )

        assert result.ownerid == original.ownerid
        assert result.service == "github"
        assert result.service_id == "98765"
        assert result.username == "comeback"
        assert result.name == "Come Back"
        assert result.email == "comeback@example.com"
        assert not Owner.objects.filter(ownerid=source.ownerid).exists()
        assert not OwnerToBeDeleted.objects.filter(pk=record.pk).exists()
        session.refresh_from_db()
        assert session.owner_id == original.ownerid

    def test_merge_rejects_same_owner(self):
        owner = OwnerFactory()
        with pytest.raises(ValueError):
            reconnect_owner(
                original_ownerid=owner.ownerid, source_ownerid=owner.ownerid
            )

    def test_merge_drops_duplicate_repos_on_conflict(self):
        original = OwnerFactory(service="to_be_deleted")
        source = OwnerFactory(service="github", service_id="222")
        # The original already owns "dup"; the returning owner re-synced "dup"
        # (a collision on the unique (ownerid, name)) plus a new "unique" repo.
        RepositoryFactory(author=original, name="dup")
        RepositoryFactory(author=source, name="dup")
        RepositoryFactory(author=source, name="unique")
        OwnerToBeDeleted.objects.create(owner_id=original.ownerid, on_hold=True)

        reconnect_owner(
            original_ownerid=original.ownerid, source_ownerid=source.ownerid
        )

        names = set(
            Repository.objects.filter(author=original).values_list("name", flat=True)
        )
        assert names == {"dup", "unique"}
        assert not Owner.objects.filter(ownerid=source.ownerid).exists()
