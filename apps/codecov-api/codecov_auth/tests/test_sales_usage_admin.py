from unittest.mock import patch

from django.contrib.admin.helpers import ACTION_CHECKBOX_NAME
from django.contrib.admin.models import LogEntry
from django.contrib.admin.sites import AdminSite
from django.test import TestCase
from django.urls import reverse

from codecov_auth.admin import SalesUsageReportAdmin
from codecov_auth.models import SalesUsageReport
from shared.django_apps.codecov_auth.tests.factories import (
    AccountFactory,
    OwnerFactory,
    UserFactory,
)


class SalesUsageOwnerActionTests(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_one_owner_queues_a_report(self, mocked_task):
        owner = OwnerFactory()
        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {"action": "sales_usage_report", ACTION_CHECKBOX_NAME: [owner.pk]},
        )
        self.assertEqual(response.status_code, 302)
        report = SalesUsageReport.objects.get()
        self.assertEqual(report.owner_id, owner.ownerid)
        self.assertIsNone(report.account_id)
        self.assertEqual(report.status, SalesUsageReport.Status.PENDING)
        self.assertEqual(report.created_by_id, self.staff_user.pk)
        mocked_task.assert_called_once_with(report.id)
        self.assertTrue(
            LogEntry.objects.filter(
                object_id=str(owner.ownerid),
                change_message="Sales usage report queued",
            ).exists()
        )

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_viewer_cannot_queue_a_report(self, mocked_task):
        viewer = UserFactory(is_staff=True, staff_role="viewer")
        self.client.force_login(user=viewer)
        owner = OwnerFactory()
        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {"action": "sales_usage_report", ACTION_CHECKBOX_NAME: [owner.pk]},
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(SalesUsageReport.objects.count(), 0)
        mocked_task.assert_not_called()

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_superadmin_can_queue_a_report(self, mocked_task):
        superadmin = UserFactory(is_staff=True, is_superuser=True)
        self.client.force_login(user=superadmin)
        owner = OwnerFactory()
        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {"action": "sales_usage_report", ACTION_CHECKBOX_NAME: [owner.pk]},
        )
        self.assertEqual(response.status_code, 302)
        report = SalesUsageReport.objects.get()
        self.assertEqual(report.owner_id, owner.ownerid)
        self.assertEqual(report.created_by_id, superadmin.pk)
        mocked_task.assert_called_once_with(report.id)

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_many_owners_do_not_queue(self, mocked_task):
        owners = [OwnerFactory(), OwnerFactory()]
        response = self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {
                "action": "sales_usage_report",
                ACTION_CHECKBOX_NAME: [owner.pk for owner in owners],
            },
        )
        self.assertEqual(response.status_code, 302)
        self.assertEqual(SalesUsageReport.objects.count(), 0)
        mocked_task.assert_not_called()

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_a_running_report_is_not_queued_again(self, mocked_task):
        owner = OwnerFactory()
        SalesUsageReport.objects.create(
            owner=owner, status=SalesUsageReport.Status.IN_PROGRESS
        )
        self.client.post(
            reverse("admin:codecov_auth_owner_changelist"),
            {"action": "sales_usage_report", ACTION_CHECKBOX_NAME: [owner.pk]},
        )
        self.assertEqual(SalesUsageReport.objects.count(), 1)
        mocked_task.assert_not_called()


class SalesUsageAccountActionTests(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_one_account_queues_a_report(self, mocked_task):
        account = AccountFactory()
        response = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {"action": "sales_usage_report", ACTION_CHECKBOX_NAME: [account.pk]},
        )
        self.assertEqual(response.status_code, 302)
        report = SalesUsageReport.objects.get()
        self.assertEqual(report.account_id, account.pk)
        self.assertIsNone(report.owner_id)
        self.assertEqual(report.status, SalesUsageReport.Status.PENDING)
        mocked_task.assert_called_once_with(report.id)
        self.assertTrue(
            LogEntry.objects.filter(
                object_id=str(account.pk),
                change_message="Sales usage report queued",
            ).exists()
        )

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_superadmin_can_queue_a_report(self, mocked_task):
        superadmin = UserFactory(is_staff=True, is_superuser=True)
        self.client.force_login(user=superadmin)
        account = AccountFactory()
        response = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {"action": "sales_usage_report", ACTION_CHECKBOX_NAME: [account.pk]},
        )
        self.assertEqual(response.status_code, 302)
        report = SalesUsageReport.objects.get()
        self.assertEqual(report.account_id, account.pk)
        self.assertEqual(report.created_by_id, superadmin.pk)
        mocked_task.assert_called_once_with(report.id)

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_viewer_cannot_queue_a_report(self, mocked_task):
        viewer = UserFactory(is_staff=True, staff_role="viewer")
        self.client.force_login(user=viewer)
        account = AccountFactory()
        response = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {"action": "sales_usage_report", ACTION_CHECKBOX_NAME: [account.pk]},
        )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(SalesUsageReport.objects.count(), 0)
        mocked_task.assert_not_called()

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_many_accounts_do_not_queue(self, mocked_task):
        accounts = [AccountFactory(), AccountFactory()]
        response = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {
                "action": "sales_usage_report",
                ACTION_CHECKBOX_NAME: [account.pk for account in accounts],
            },
        )
        self.assertEqual(response.status_code, 302)
        self.assertEqual(SalesUsageReport.objects.count(), 0)
        mocked_task.assert_not_called()

    @patch("codecov_auth.admin.TaskService.sales_usage_report")
    def test_a_running_report_is_not_queued_again(self, mocked_task):
        account = AccountFactory()
        SalesUsageReport.objects.create(
            account=account, status=SalesUsageReport.Status.PENDING
        )
        response = self.client.post(
            reverse("admin:codecov_auth_account_changelist"),
            {"action": "sales_usage_report", ACTION_CHECKBOX_NAME: [account.pk]},
        )
        self.assertEqual(response.status_code, 302)
        self.assertEqual(SalesUsageReport.objects.count(), 1)
        mocked_task.assert_not_called()


class SalesUsageDeleteTests(TestCase):
    def setUp(self):
        self.report = SalesUsageReport.objects.create(owner=OwnerFactory())
        self.delete_url = reverse(
            "admin:codecov_auth_salesusagereport_delete", args=[self.report.pk]
        )

    def test_non_superadmins_cannot_delete_reports(self):
        for role in ("viewer", "member"):
            with self.subTest(role=role):
                user = UserFactory(is_staff=True, staff_role=role)
                self.client.force_login(user=user)
                response = self.client.post(self.delete_url, {"post": "yes"})
                self.assertEqual(response.status_code, 403)
                self.assertTrue(
                    SalesUsageReport.objects.filter(pk=self.report.pk).exists()
                )

    def test_superadmin_can_delete_reports(self):
        superadmin = UserFactory(is_staff=True, is_superuser=True)
        self.client.force_login(user=superadmin)
        response = self.client.post(self.delete_url, {"post": "yes"})
        self.assertEqual(response.status_code, 302)
        self.assertFalse(SalesUsageReport.objects.filter(pk=self.report.pk).exists())


class SalesUsageViewerTests(TestCase):
    def setUp(self):
        viewer = UserFactory(is_staff=True, staff_role="viewer")
        self.client.force_login(user=viewer)
        self.report = SalesUsageReport.objects.create(
            owner=OwnerFactory(),
            status=SalesUsageReport.Status.COMPLETED,
            body="report text",
        )

    def test_viewer_cannot_open_the_model_admin(self):
        urls = (
            reverse("admin:codecov_auth_salesusagereport_changelist"),
            reverse(
                "admin:codecov_auth_salesusagereport_change", args=[self.report.pk]
            ),
        )
        for url in urls:
            with self.subTest(url=url):
                self.assertEqual(self.client.get(url).status_code, 403)

    def test_viewer_cannot_download_a_report(self):
        response = self.client.get(
            reverse(
                "admin:codecov_auth_salesusagereport_download", args=[self.report.pk]
            )
        )
        self.assertEqual(response.status_code, 403)


class SalesUsageDownloadTests(TestCase):
    def setUp(self):
        self.staff_user = UserFactory(is_staff=True)
        self.client.force_login(user=self.staff_user)

    def test_completed_report_downloads_as_a_file(self):
        owner = OwnerFactory()
        report = SalesUsageReport.objects.create(
            owner=owner,
            status=SalesUsageReport.Status.COMPLETED,
            body="github/acme  owner 1\n",
        )
        response = self.client.get(
            reverse("admin:codecov_auth_salesusagereport_download", args=[report.pk])
        )
        self.assertEqual(response.status_code, 200)
        self.assertIn(b"github/acme", response.content)
        self.assertIn(
            f"sales-usage-report-{report.pk}.txt",
            response["Content-Disposition"],
        )

    def test_pending_report_has_no_download(self):
        owner = OwnerFactory()
        report = SalesUsageReport.objects.create(owner=owner)
        response = self.client.get(
            reverse("admin:codecov_auth_salesusagereport_download", args=[report.pk])
        )
        self.assertEqual(response.status_code, 404)


class SalesUsageAdminDisplayTests(TestCase):
    def setUp(self):
        self.model_admin = SalesUsageReportAdmin(SalesUsageReport, AdminSite())

    def test_subject_links_to_the_owner_or_account(self):
        owner = OwnerFactory()
        owner_link = self.model_admin.subject(SalesUsageReport(owner=owner))
        self.assertIn(
            reverse("admin:codecov_auth_owner_change", args=[owner.ownerid]),
            owner_link,
        )
        self.assertIn(owner.username, owner_link)

        account = AccountFactory()
        account_link = self.model_admin.subject(SalesUsageReport(account=account))
        self.assertIn(
            reverse("admin:codecov_auth_account_change", args=[account.pk]),
            account_link,
        )
        self.assertIn(account.name, account_link)
        self.assertEqual(self.model_admin.subject(SalesUsageReport()), "-")

    def test_requested_by_link_handles_full_fallback_and_missing_users(self):
        requester = UserFactory(name="Ada Lovelace", email="ada@example.com")
        link = self.model_admin.requested_by_link(
            SalesUsageReport(created_by=requester)
        )
        self.assertIn("Ada Lovelace (ada@example.com)", link)
        self.assertIn(
            reverse("admin:codecov_auth_user_change", args=[requester.pk]), link
        )

        requester_without_details = UserFactory(name=None, email=None)
        fallback_link = self.model_admin.requested_by_link(
            SalesUsageReport(created_by=requester_without_details)
        )
        self.assertIn(f">{requester_without_details.pk}</a>", fallback_link)
        self.assertEqual(self.model_admin.requested_by_link(SalesUsageReport()), "-")

    def test_download_link_is_only_available_for_a_completed_body(self):
        completed = SalesUsageReport(
            id=123,
            status=SalesUsageReport.Status.COMPLETED,
            body="report text",
        )
        link = self.model_admin.download_link(completed)
        self.assertIn(
            reverse("admin:codecov_auth_salesusagereport_download", args=[123]),
            link,
        )
        self.assertEqual(
            self.model_admin.download_link(SalesUsageReport(status="pending")), "-"
        )

    def test_reports_are_read_only(self):
        self.assertFalse(self.model_admin.has_add_permission(None))
        self.assertFalse(self.model_admin.has_change_permission(None))
