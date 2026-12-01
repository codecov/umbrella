from unittest.mock import patch

from django.contrib.admin.helpers import ACTION_CHECKBOX_NAME
from django.contrib.admin.models import LogEntry
from django.test import TestCase
from django.urls import reverse

from codecov_auth.models import SalesUsageReport
from shared.django_apps.codecov_auth.tests.factories import (
    AccountFactory,
    OwnerFactory,
    UserFactory,
)
from shared.sales_usage import generate_stored_report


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


class GenerateStoredReportTests(TestCase):
    @patch("shared.sales_usage.report_for_owner", return_value="report text")
    def test_stores_the_owner_report(self, mocked):
        owner = OwnerFactory()
        requester = UserFactory(name="Ada Lovelace", email="ada@example.com")
        report = SalesUsageReport.objects.create(owner=owner, created_by=requester)
        generate_stored_report(report.id)
        report.refresh_from_db()
        self.assertEqual(report.status, SalesUsageReport.Status.COMPLETED)
        self.assertEqual(
            report.body,
            "requested by Ada Lovelace (ada@example.com)\n\nreport text",
        )
        mocked.assert_called_once_with(owner.ownerid)

    @patch("shared.sales_usage.report_for_account", return_value="account total")
    def test_stores_the_account_report(self, mocked):
        account = AccountFactory()
        requester = UserFactory(name="Ada Lovelace", email="ada@example.com")
        report = SalesUsageReport.objects.create(account=account, created_by=requester)
        generate_stored_report(report.id)
        report.refresh_from_db()
        self.assertEqual(report.status, SalesUsageReport.Status.COMPLETED)
        self.assertEqual(
            report.body,
            "requested by Ada Lovelace (ada@example.com)\n\naccount total",
        )
        mocked.assert_called_once_with(account.pk)

    @patch("shared.sales_usage.report_for_owner", side_effect=RuntimeError("timed out"))
    def test_records_a_failure(self, _mocked):
        report = SalesUsageReport.objects.create(owner=OwnerFactory())
        generate_stored_report(report.id)
        report.refresh_from_db()
        self.assertEqual(report.status, SalesUsageReport.Status.FAILED)
        self.assertIn("timed out", report.error_message)
        self.assertIsNone(report.body)
