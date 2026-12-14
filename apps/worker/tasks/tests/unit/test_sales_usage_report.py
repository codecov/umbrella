from tasks.sales_usage_report import SalesUsageReportTask


def test_run_impl_generates_the_report(mocker):
    generate = mocker.patch("tasks.sales_usage_report.generate_stored_report")

    result = SalesUsageReportTask().run_impl(None, report_id=123)

    assert result == {"report_id": 123}
    generate.assert_called_once_with(123)
