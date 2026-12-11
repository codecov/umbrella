import unittest
from datetime import UTC, datetime
from unittest.mock import patch

from django.test import TestCase

from shared.django_apps.codecov_auth.models import SalesUsageReport
from shared.django_apps.codecov_auth.tests.factories import (
    AccountFactory,
    OwnerFactory,
    UserFactory,
)
from shared.sales_usage import (
    MONTHLY_SQL,
    RECENT_SQL,
    _with_requester,
    build_recent,
    build_report,
    build_trend,
    direction,
    generate_stored_report,
    history_start,
    render,
    render_loaded,
)

AS_OF = datetime(2026, 11, 30, 12, tzinfo=UTC)


def _month(year, month, private, report_type, uploads, repos, rolled_up=0):
    return {
        "month": datetime(year, month, 1),
        "private_repo": private,
        "report_type": report_type,
        "rolled_up": rolled_up,
        "uploads": uploads,
        "repos": repos,
    }


class TrendTests(unittest.TestCase):
    def test_history_starts_at_the_month_six_months_back(self):
        self.assertEqual(history_start(AS_OF), datetime(2026, 5, 1, tzinfo=UTC))

    def test_zero_fills_months_and_combines_public_and_private(self):
        rows = [
            _month(2026, 5, True, "coverage", 100, 2),
            _month(2026, 5, True, None, 7, 1),
            _month(2026, 5, True, None, 107, 2, rolled_up=1),
            _month(2026, 8, True, "coverage", 200, 4),
            _month(2026, 8, True, None, 200, 4, rolled_up=1),
            _month(2026, 10, True, "coverage", 50, 1),
            _month(2026, 10, False, "coverage", 9, 1),
            _month(2026, 10, None, None, 59, 2, rolled_up=1),
        ]
        trend = build_trend(rows, history_start(AS_OF), AS_OF)
        self.assertEqual(
            [month["month"] for month in trend["months"]],
            [
                "2026-05",
                "2026-06",
                "2026-07",
                "2026-08",
                "2026-09",
                "2026-10",
                "2026-11",
            ],
        )
        self.assertTrue(trend["months"][-1]["partial"])
        self.assertFalse(trend["months"][0]["partial"])
        self.assertEqual(trend["months"][0]["coverage"], 100)
        self.assertEqual(trend["months"][0]["unspecified"], 7)
        self.assertEqual(trend["months"][1]["coverage"], 0)
        self.assertEqual(trend["months"][0]["repos"], 2)
        self.assertEqual(trend["months"][5]["coverage"], 59)
        coverage = trend["products"]["coverage"]
        self.assertEqual(coverage["recent_month"], "2026-10")
        self.assertEqual(coverage["prior_month_uploads"], 0)
        self.assertEqual(coverage["recent_3"], 259)
        self.assertEqual(coverage["prior_3"], 100)
        self.assertEqual(coverage["direction"], "expanding")

    def test_direction_bands(self):
        self.assertEqual(direction(111, 100), "expanding")
        self.assertEqual(direction(110, 100), "flat")
        self.assertEqual(direction(89, 100), "contracting")
        self.assertEqual(direction(5, 0), "expanding")
        self.assertEqual(direction(0, 0), "flat")


class RecentTests(unittest.TestCase):
    def test_expired_trial_uploads_drop_out_of_the_billed_count(self):
        rows = [
            {
                "repo_id": 1,
                "report_type": "coverage",
                "uploads_30": 10,
                "uploads_prev_30": 4,
                "private_uploads_30": 10,
                "private_uploads_30_in_trial": 3,
            },
            {
                "repo_id": 2,
                "report_type": "test_results",
                "uploads_30": 2,
                "uploads_prev_30": 0,
                "private_uploads_30": 0,
                "private_uploads_30_in_trial": 0,
            },
        ]
        recent = build_recent(
            rows, "expired", datetime(2026, 11, 1), datetime(2026, 11, 20)
        )
        self.assertEqual(recent["billing_private_coverage"], 7)
        self.assertTrue(recent["trial_uploads_excluded"])
        self.assertEqual(recent["uploading_repo_ids"], [1, 2])

    def test_ongoing_trial_counts_every_upload(self):
        rows = [
            {
                "repo_id": 1,
                "report_type": "coverage",
                "uploads_30": 12,
                "uploads_prev_30": 0,
                "private_uploads_30": 10,
                "private_uploads_30_in_trial": 10,
            }
        ]
        recent = build_recent(
            rows, "ongoing", datetime(2026, 11, 1), datetime(2026, 12, 1)
        )
        self.assertEqual(recent["billing_private_coverage"], 10)
        self.assertFalse(recent["trial_uploads_excluded"])


def _fetched(username="acme", ownerid=5):
    owner = {
        "ownerid": ownerid,
        "service": "github",
        "username": username,
        "name": username,
        "createstamp": datetime(2020, 1, 2),
        "plan": "users-teamy",
        "plan_provider": None,
        "plan_user_count": 10,
        "free": 0,
        "plan_activated_users": [1, 2],
        "uses_invoice": False,
        "delinquent": False,
        "trial_status": "expired",
        "trial_start_date": None,
        "trial_end_date": datetime(2024, 1, 1),
        "account_id": None,
        "parent_service_id": None,
        "root_parent_service_id": None,
        "organizations": None,
        "service_id": "9",
        "has_stripe_subscription": True,
    }
    return {
        "owner": owner,
        "billing_owner": owner,
        "account": None,
        "account_seats": {"activated": 0, "students": 0},
        "sibling_orgs": [],
        "sibling_truncated": False,
        "plan": {
            "name": "users-teamy",
            "marketing_name": "Team",
            "billing_rate": "annually",
            "paid_plan": True,
            "monthly_uploads_limit": 2500,
            "tier_name": "team",
        },
        "owner_seats": {"activated": 8, "students": 1},
        "this_org_seats": {"activated": 8, "students": 1},
        "member_of": [],
        "repos": {
            "private_repos": 4,
            "public_repos": 1,
            "private_activated": 3,
            "deleted": 0,
            "coverage_enabled": 3,
            "test_analytics_enabled": 0,
            "bundle_analysis_enabled": 0,
        },
        "monthly_rows": [
            _month(2026, 5, True, "coverage", 10, 1),
            _month(2026, 5, True, None, 10, 1, rolled_up=1),
        ],
        "recent_rows": [
            {
                "repo_id": 7,
                "report_type": "coverage",
                "uploads_30": 4,
                "uploads_prev_30": 8,
                "private_uploads_30": 4,
                "private_uploads_30_in_trial": 0,
            }
        ],
        "quiet": 2,
        "repo_names": {7: "acme/api"},
    }


class ReportTests(unittest.TestCase):
    def test_report_and_text_show_contraction(self):
        report = build_report(_fetched(), AS_OF, top_n=8)
        self.assertEqual(report["billing"]["seats_purchased"], 10)
        self.assertEqual(report["billing"]["seats_open"], 2)
        self.assertEqual(report["billing"]["collection"], "stripe")
        self.assertEqual(report["usage_30d"]["limit_pct"], 0)
        self.assertEqual(report["usage_30d"]["coverage_change_pct"], -50)
        self.assertEqual(report["repos"]["private_activated_quiet_30d"], 2)
        self.assertEqual(report["top_repos"][0]["name"], "acme/api")
        self.assertEqual(
            report["trend"]["products"]["coverage"]["direction"], "contracting"
        )
        text = render(report)
        self.assertIn("github/acme", text)
        self.assertIn("contracting", text)
        self.assertIn("acme/api", text)
        self.assertIn("partial", text)

    def test_account_layout_lists_each_org_and_a_total(self):
        account = {
            "id": 9,
            "name": "Acme Account",
            "plan": "users-enterprisey",
            "plan_seat_count": 10,
            "free_seat_count": 0,
            "is_delinquent": False,
            "invoice_active": True,
            "stripe_active": False,
        }
        first = _fetched()
        second = _fetched("beta", 6)
        for fetched in (first, second):
            fetched["account"] = account
            fetched["account_seats"] = {"activated": 8, "students": 0}
        second["recent_rows"] = [
            {
                "repo_id": 8,
                "report_type": "coverage",
                "uploads_30": 6,
                "uploads_prev_30": 1,
                "private_uploads_30": 6,
                "private_uploads_30_in_trial": 0,
            }
        ]
        second["repo_names"] = {8: "beta/web"}
        total = _fetched()
        total["account"] = account
        total["account_seats"] = {"activated": 8, "students": 0}
        total["monthly_rows"] = first["monthly_rows"] + second["monthly_rows"]
        total["recent_rows"] = first["recent_rows"] + second["recent_rows"]
        total["repo_names"] = {7: "acme/api", 8: "beta/web"}
        total["repo_org"] = {7: "github/acme", 8: "github/beta"}
        text = render_loaded(
            {"org_slices": [first, second], "total_slice": total},
            AS_OF,
            8,
        )
        self.assertIn("account Acme Account  9", text)
        self.assertIn("── orgs ──", text)
        self.assertIn("── trailing 30 days ──", text)
        self.assertIn("github/acme", text)
        self.assertIn("github/beta", text)
        self.assertIn("total", text)
        self.assertIn("acme/api", text)
        self.assertIn("beta/web", text)

    def test_empty_account_skips_the_measurement_report(self):
        text = render_loaded(
            {"empty_account": {"id": 9, "name": "Acme Account"}},
            AS_OF,
            8,
        )
        self.assertEqual(text, "account Acme Account  9\n\nno organizations")


class RequesterTests(unittest.TestCase):
    def test_stored_report_names_the_requester(self):
        user = type("User", (), {"name": "Ada", "email": "ada@example.com", "pk": 3})()
        text = _with_requester("github/acme", user)
        self.assertTrue(text.startswith("requested by Ada (ada@example.com)\n\n"))
        self.assertIn("github/acme", text)

    def test_missing_requester_is_explicit(self):
        self.assertTrue(
            _with_requester("github/acme", None).startswith("requested by unknown\n")
        )

    def test_requester_falls_back_to_the_user_id(self):
        user = type("User", (), {"name": None, "email": None, "pk": 3})()
        self.assertTrue(
            _with_requester("github/acme", user).startswith("requested by 3\n")
        )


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

    @patch("shared.sales_usage.report_for_owner")
    def test_completed_report_is_not_regenerated(self, mocked):
        report = SalesUsageReport.objects.create(
            owner=OwnerFactory(),
            status=SalesUsageReport.Status.COMPLETED,
            body="existing report",
        )
        generate_stored_report(report.id)
        report.refresh_from_db()
        self.assertEqual(report.body, "existing report")
        mocked.assert_not_called()

    def test_missing_subject_records_a_failure(self):
        report = SalesUsageReport()
        with (
            patch("shared.sales_usage.SalesUsageReport.objects") as objects,
            patch.object(report, "save") as save,
        ):
            objects.select_related.return_value.get.return_value = report
            generate_stored_report(123)
        self.assertEqual(report.status, SalesUsageReport.Status.FAILED)
        self.assertEqual(report.error_message, "report has no owner or account")
        self.assertEqual(save.call_count, 2)


class QueryTests(unittest.TestCase):
    def test_measurement_sql_filters_owner_and_time(self):
        for sql in (MONTHLY_SQL, RECENT_SQL):
            self.assertIn("owner_id = ANY(%(owner_ids)s)", sql)
            self.assertIn("created_at >=", sql)
            self.assertIn("created_at <", sql)
