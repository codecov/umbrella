import logging
import re

from sqlalchemy.orm import Session

from app import celery_app
from shared.celery_config import upload_breadcrumb_task_name
from shared.django_apps.upload_breadcrumbs.models import (
    BreadcrumbData,
    Endpoints,
    Errors,
    Milestones,
    UploadBreadcrumb,
)
from shared.metrics import Counter, inc_counter
from tasks.base import BaseCodecovTask

log = logging.getLogger(__name__)

UPLOAD_BREADCRUMB_ENDPOINT_COUNTER = Counter(
    "upload_breadcrumbs_endpoint_total",
    "Number of upload breadcrumbs by endpoint",
    ["endpoint"],
)

UPLOAD_BREADCRUMB_UPLOADER_COUNTER = Counter(
    "upload_breadcrumbs_uploader_total",
    "Number of upload breadcrumbs by uploader",
    ["uploader"],
)

UPLOAD_BREADCRUMB_UPLOADER_VERSION_COUNTER = Counter(
    "upload_breadcrumbs_uploader_version_total",
    "Number of upload breadcrumbs by uploader, integration version and client version",
    ["uploader", "integration_version", "client_version"],
)

UPLOAD_BREADCRUMB_MILESTONE_COUNTER = Counter(
    "upload_breadcrumbs_milestone_total",
    "Number of upload breadcrumbs by milestone",
    ["milestone"],
)

UPLOAD_BREADCRUMB_ERROR_COUNTER = Counter(
    "upload_breadcrumbs_error_total",
    "Number of upload breadcrumbs by error",
    ["error"],
)


_VERSION = r"v?\d+(?:\.\d+)*"
# (pattern, has integration version); anything else is labelled "other" to bound cardinality.
_UPLOADER_VERSION_PATTERNS = [
    (re.compile(rf".+?-({_VERSION})-codecov-cli-({_VERSION}|None)"), True),
    (re.compile(rf"codecov-cli[-/]({_VERSION}|None)"), False),
    (re.compile(rf".+?-({_VERSION})-uploader-({_VERSION})"), True),
    (re.compile(rf"[A-Za-z_-]+?-?({_VERSION}(?:-{_VERSION})?)"), False),
]


def uploader_versions(uploader: str) -> tuple[str, str]:
    """Return the (integration_version, client_version) labels for an uploader string."""
    for pattern, has_integration in _UPLOADER_VERSION_PATTERNS:
        if match := pattern.fullmatch(uploader):
            versions = match.groups()
            integration = versions[0] if has_integration else "none"
            client = versions[-1] if versions[-1] != "None" else "unknown"
            return integration, client
    return "other", "other"


class UploadBreadcrumbTask(BaseCodecovTask, name=upload_breadcrumb_task_name):
    """
    This task is for creating upload breadcrumbs and is triggered by events
    in the upload flow from both API and worker.
    """

    def run_impl(
        self,
        _db_session: Session,
        *,
        commit_sha: str,
        repo_id: int,
        breadcrumb_data: BreadcrumbData,
        upload_ids: list[str] = [],
        sentry_trace_id: str | None = None,
        **kwargs,
    ):
        if breadcrumb_data.endpoint:
            inc_counter(
                UPLOAD_BREADCRUMB_ENDPOINT_COUNTER,
                labels={"endpoint": Endpoints(breadcrumb_data.endpoint).label},
            )

        if breadcrumb_data.uploader:
            # Strip version(s) from the uploader string (max 2 versions)
            # Handles patterns like: uploader-1.0.0, py2.1.13, node-v3.8.3,
            # codecov-cli/0.4.1, codecov-circleci-orb-1.2.3-1.0.6,
            # github-action-2.1.0-uploader-0.8.0
            uploader_without_version = re.sub(
                r"([/]?v?\d+(?:\.\d+)*(?:[-./](?!$))?){1,2}",
                "",
                breadcrumb_data.uploader,
            ).strip("-")

            inc_counter(
                UPLOAD_BREADCRUMB_UPLOADER_COUNTER,
                labels={"uploader": uploader_without_version},
            )
            integration_version, client_version = uploader_versions(
                breadcrumb_data.uploader
            )
            inc_counter(
                UPLOAD_BREADCRUMB_UPLOADER_VERSION_COUNTER,
                labels={
                    "uploader": uploader_without_version,
                    "integration_version": integration_version,
                    "client_version": client_version,
                },
            )

        if breadcrumb_data.error:
            inc_counter(
                UPLOAD_BREADCRUMB_ERROR_COUNTER,
                labels={
                    "error": Errors(breadcrumb_data.error).label,
                },
            )
        if breadcrumb_data.milestone:
            inc_counter(
                UPLOAD_BREADCRUMB_MILESTONE_COUNTER,
                labels={"milestone": Milestones(breadcrumb_data.milestone).label},
            )

        UploadBreadcrumb.objects.create(
            commit_sha=commit_sha,
            repo_id=repo_id,
            breadcrumb_data=breadcrumb_data.model_dump(),
            upload_ids=upload_ids,
            sentry_trace_id=sentry_trace_id,
        )
        return {"successful": True}


RegisteredUploadBreadcrumbTask = celery_app.register_task(UploadBreadcrumbTask())
upload_breadcrumb_task = celery_app.tasks[RegisteredUploadBreadcrumbTask.name]
