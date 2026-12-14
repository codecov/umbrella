import logging

from app import celery_app
from shared.celery_config import sales_usage_report_task_name
from shared.sales_usage import generate_stored_report
from tasks.base import BaseCodecovTask

log = logging.getLogger(__name__)


class SalesUsageReportTask(BaseCodecovTask, name=sales_usage_report_task_name):
    acks_late = True
    max_retries = 0

    def run_impl(self, _db_session, *, report_id: int) -> dict:
        log.info("Sales usage report started", extra={"report_id": report_id})
        generate_stored_report(report_id)
        return {"report_id": report_id}


celery_app.register_task(SalesUsageReportTask())
sales_usage_report_task = celery_app.tasks[SalesUsageReportTask.name]
