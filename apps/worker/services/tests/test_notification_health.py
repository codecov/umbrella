from datetime import UTC, datetime, timedelta

import pytest

from services.notification_health import (
    build_snapshot,
    classify,
    compute_bucket,
    latest_settled_bucket_end,
)
from shared.django_apps.codecov_auth.tests.factories import OwnerFactory
from shared.django_apps.core.tests.factories import RepositoryFactory
from shared.django_apps.upload_breadcrumbs.models import UploadBreadcrumb
from shared.notification_health import Outcome

pytestmark = pytest.mark.django_db

START = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)
NOW = START + timedelta(minutes=20)


def crumb(repo, sha, seconds, milestone, error=None, endpoint="du"):
    data = {"milestone": milestone}
    if endpoint:
        data["endpoint"] = endpoint
    if error:
        data["error"] = error
        if error == "u":
            data["error_text"] = "unknown"
    created = UploadBreadcrumb.objects.create(
        commit_sha=sha, repo_id=repo.repoid, breadcrumb_data=data
    )
    UploadBreadcrumb.objects.filter(id=created.id).update(
        created_at=START + timedelta(seconds=seconds)
    )


def upload(repo, sha, seconds, error=None):
    crumb(repo, sha, seconds, "wfcu", error=error)


def notified(repo, sha, seconds, error=None):
    crumb(repo, sha, seconds, "ns", error=error, endpoint=None)


@pytest.fixture
def seeded():
    owner_x = OwnerFactory(username="org-x", service="github")
    owner_y = OwnerFactory(username="org-y", service="gitlab")
    repo_a = RepositoryFactory(author=owner_x, name="fast")
    repo_b = RepositoryFactory(author=owner_y, name="broken")

    upload(repo_a, "a1", 10)
    notified(repo_a, "a1", 40)
    upload(repo_a, "a2", -600)
    upload(repo_a, "a2", 60)
    notified(repo_a, "a2", 90)
    upload(repo_a, "a3", 20)
    notified(repo_a, "a3", 30, error="int_re")
    notified(repo_a, "a3", 620)
    upload(repo_a, "a4", 5)
    notified(repo_a, "a4", 40, error="gce")
    notified(repo_a, "a4", 100)
    # Notified before its last upload, so that notification doesn't count.
    upload(repo_a, "a5", 200)
    notified(repo_a, "a5", 100)
    # Last upload is in the next bucket.
    upload(repo_a, "next", 100)
    upload(repo_a, "next", 400)
    # Only uploaded in the previous bucket.
    upload(repo_a, "prev", -60)
    notified(repo_a, "prev", -30)
    # Upload that failed never created an upload.
    upload(repo_a, "rejected", 50, error="cnf")

    upload(repo_b, "b1", 30)
    notified(repo_b, "b1", 60, error="gce")
    upload(repo_b, "b2", 30)
    notified(repo_b, "b2", 60, error="int_or")
    upload(repo_b, "b3", 30)
    upload(repo_b, "b4", 30)
    notified(repo_b, "b4", 60, error="sn")
    upload(repo_b, "b5", 30)
    notified(repo_b, "b5", 60, error="int_oj")
    # Processing finished but the finisher never triggered notify.
    upload(repo_b, "b6", 30)
    crumb(repo_b, "b6", 50, "uc", endpoint=None)
    # Notify was triggered but never finished.
    upload(repo_b, "b7", 30)
    crumb(repo_b, "b7", 50, "uc", endpoint=None)
    crumb(repo_b, "b7", 55, "nt", endpoint=None)
    # Completed only for an earlier upload.
    upload(repo_b, "b8", -100)
    crumb(repo_b, "b8", -90, "uc", endpoint=None)
    upload(repo_b, "b8", 30)
    crumb(repo_b, "bad1", 70, "pfr", error="br")
    crumb(repo_b, "bad2", 80, "pfr", error="br")
    # Worker-side errors without an endpoint aren't upload attempts.
    crumb(repo_b, "b1", 90, "cu", error="int_np", endpoint=None)

    return {"x": owner_x, "y": owner_y, "a": repo_a, "b": repo_b}


@pytest.mark.parametrize(
    "latency,error,expected",
    [
        (12.0, None, Outcome.SENT),
        (12.0, "gce", Outcome.SENT),
        (None, "sn", Outcome.SKIPPED),
        (None, "gce", Outcome.FAILED),
        (None, None, Outcome.NOT_NOTIFIED),
    ],
)
def test_classify(latency, error, expected):
    assert classify(latency, error) == expected


@pytest.mark.parametrize(
    "completed,triggered,expected",
    [
        (True, False, Outcome.NOT_TRIGGERED),
        (True, True, Outcome.NOT_NOTIFIED),
        (False, True, Outcome.NOT_NOTIFIED),
    ],
)
def test_classify_untriggered(completed, triggered, expected):
    assert classify(None, None, completed, triggered) == expected
    assert classify(None, "gce", completed, triggered) == Outcome.FAILED


def test_latest_settled_bucket_end():
    now = datetime(2026, 12, 21, 12, 19, 59, tzinfo=UTC)
    assert latest_settled_bucket_end(now, 900) == int(
        datetime(2026, 12, 21, 12, 0, tzinfo=UTC).timestamp()
    )


def test_compute_bucket(seeded):
    bucket = compute_bucket(START, NOW, statement_timeout_ms=10_000)
    a, b = str(seeded["a"].repoid), str(seeded["b"].repoid)

    assert bucket["start"] == int(START.timestamp())
    assert set(bucket["repos"]) == {a, b}
    repo_a = bucket["repos"][a]
    assert sorted(repo_a.pop("l")) == [30.0, 30.0, 95.0, 600.0]
    assert repo_a == {
        "o": seeded["x"].ownerid,
        "s": 4,
        "f": 0,
        "n": 1,
        "t": 0,
        "k": 0,
        "e": {},
    }
    assert bucket["repos"][b] == {
        "o": seeded["y"].ownerid,
        "s": 0,
        "f": 2,
        "n": 4,
        "t": 1,
        "k": 1,
        "e": {"gce": 1, "int_or": 1},
        "l": [],
    }
    assert sorted(bucket["first_upload_latencies"]) == [30.0, 95.0, 600.0, 690.0]
    assert bucket["uploads"]["errors"] == {"none": 14, "br": 2, "cnf": 1}
    assert bucket["uploads"]["owners"] == {
        str(seeded["x"].ownerid): {"cnf": 1},
        str(seeded["y"].ownerid): {"br": 2},
    }


def test_compute_bucket_empty():
    bucket = compute_bucket(START, NOW, statement_timeout_ms=10_000)
    assert bucket["repos"] == {}
    assert bucket["uploads"] == {"errors": {}, "owners": {}}


def test_build_snapshot(seeded):
    bucket = compute_bucket(START, NOW, statement_timeout_ms=10_000)
    start = int(START.timestamp())
    summary, repos, owners = build_snapshot(
        {start: bucket, start + 300: {"start": start + 300, "repos": {}}},
        window_start=start,
        window_end=start + 600,
        generated_at=start + 1200,
        statement_timeout_ms=10_000,
    )
    a, b = seeded["a"].repoid, seeded["b"].repoid
    x, y = seeded["x"].ownerid, seeded["y"].ownerid

    assert summary["buckets"] == 2
    assert summary["totals"]["sent"] == 4
    assert summary["totals"]["attempted"] == 11
    assert summary["totals"]["not_triggered"] == 1
    assert summary["totals"]["success_rate"] == pytest.approx(4 / 11)
    assert summary["failure_errors"] == {"gce": 1, "int_or": 1}
    assert summary["latency_seconds"]["last_upload"]["0.5"] == 62.5
    assert summary["latency_seconds"]["first_upload"]["0.5"] == 347.5
    assert summary["upload_attempts"] == {"none": 14, "br": 2, "cnf": 1}

    top = summary["top"]
    assert [r["repoid"] for r in top["slowest_repos"]] == [a]
    assert top["slowest_repos"][0] == {
        "repoid": a,
        "ownerid": x,
        "service": "github",
        "owner": "org-x",
        "repo": "fast",
        "sent": 4,
        "attempted": 5,
        "unsuccessful": 1,
        "p50": 62.5,
        "p95": pytest.approx(524.25),
    }
    assert [r["repoid"] for r in top["failing_repos"]] == [b]
    assert top["slowest_owners"] == []
    assert [o["ownerid"] for o in top["failing_owners"]] == [y]
    assert [o["ownerid"] for o in top["upload_error_owners"]] == [y, x]
    assert top["upload_error_owners"][0]["owner"] == "org-y"
    assert top["upload_error_owners"][0]["upload_errors"] == {"br": 2}

    assert repos[a]["ownerid"] == x
    assert repos[b]["unsuccessful"] == 6
    assert owners[x]["repos"] == [a]
    assert owners[x]["upload_errors"] == {"cnf": 1}
    assert owners[y]["repo_count"] == 1
