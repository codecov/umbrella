"""Tests for the notification health admin changelists."""

from __future__ import annotations

import fakeredis
import pytest
from django.test import TestCase

import redis_admin.admin as redis_admin_module
import redis_admin.notification_health_queryset as nh_queryset
from redis_admin.admin import (
    NotificationHealthRepoAdmin,
    _format_seconds,
    _parse_id_search,
)
from redis_admin.models import NotificationHealthOwner, NotificationHealthRepo
from shared.django_apps.codecov_auth.tests.factories import OwnerFactory, UserFactory
from shared.django_apps.core.tests.factories import RepositoryFactory
from shared.notification_health import write_snapshot
from utils.test_utils import Client


def _repo_stats(ownerid, commits, unsuccessful, p95, errors=None):
    return {
        "ownerid": ownerid,
        "commits": commits,
        "sent": commits - unsuccessful,
        "failed": unsuccessful,
        "not_notified": 0,
        "skipped": 0,
        "attempted": commits,
        "unsuccessful": unsuccessful,
        "success_rate": (commits - unsuccessful) / commits,
        "errors": errors or {},
        "p50": p95 / 2 if p95 else None,
        "p90": p95,
        "p95": p95,
        "p99": p95,
    }


SUMMARY = {
    "generated_at": 1797860000,
    "window_start": 1797855000,
    "window_end": 1797858600,
    "buckets": 12,
    "expected_buckets": 12,
    "totals": {
        "commits": 20,
        "sent": 15,
        "failed": 4,
        "not_notified": 1,
        "not_triggered": 3,
        "skipped": 0,
        "success_rate": 0.75,
    },
    "latency_seconds": {
        "last_upload": {"0.5": 42.0, "0.9": 300.0, "0.95": 610.0, "0.99": 900.0},
        "first_upload": {"0.5": 90.0, "0.9": 400.0, "0.95": 700.0, "0.99": 950.0},
    },
    "upload_attempts": {"none": 30, "br": 3},
    "failure_errors": {"gce": 4},
}


def _seed(redis, owner_a, owner_b, repo_a, repo_b, repo_c):
    repos = {
        repo_a.repoid: _repo_stats(owner_a.ownerid, 10, 0, 30.0),
        repo_b.repoid: _repo_stats(owner_a.ownerid, 5, 4, 610.0, {"gce": 4}),
        repo_c.repoid: _repo_stats(owner_b.ownerid, 5, 1, None),
    }
    owners = {
        owner_a.ownerid: {
            **_repo_stats(None, 15, 4, 600.0, {"gce": 4}),
            "repo_count": 2,
            "repos": [repo_a.repoid, repo_b.repoid],
            "upload_errors": {"br": 3},
        },
        owner_b.ownerid: {
            **_repo_stats(None, 5, 1, None),
            "repo_count": 1,
            "repos": [repo_c.repoid],
            "upload_errors": {},
        },
    }
    write_snapshot(redis, SUMMARY, repos, owners, generation="test")


@pytest.fixture
def seeded_redis(monkeypatch, db):
    server = fakeredis.FakeStrictRedis()
    monkeypatch.setattr(nh_queryset, "get_redis_connection", lambda: server)
    owner_a = OwnerFactory(service="github", username="org-a")
    owner_b = OwnerFactory(service="gitlab", username="org-b")
    repos = [
        RepositoryFactory(author=owner_a, name="fast"),
        RepositoryFactory(author=owner_a, name="slow"),
        RepositoryFactory(author=owner_b, name="other"),
    ]
    _seed(server, owner_a, owner_b, *repos)
    return server, owner_a, owner_b, repos


def test_queryset_pages_by_sorted_set(seeded_redis):
    _, owner_a, _, (repo_a, repo_b, repo_c) = seeded_redis
    qs = NotificationHealthRepo.objects.all()

    assert qs.count() == 3
    assert [r.repoid for r in qs[0:2]] == [repo_b.repoid, repo_c.repoid]
    assert [r.repoid for r in qs.order_by("-p95")[:1]] == [repo_b.repoid]
    by_commits = [r.repoid for r in qs.order_by("commits", "-pk")]
    assert set(by_commits[:2]) == {repo_b.repoid, repo_c.repoid}
    assert by_commits[2] == repo_a.repoid
    assert qs[0].repoid == repo_b.repoid
    with pytest.raises(IndexError):
        qs[10]

    row = qs.filter(repoid=repo_b.repoid)[0]
    assert row.ownerid == owner_a.ownerid
    assert row.success_rate == pytest.approx(0.2)
    assert row.errors == "gce: 4"
    assert row.unsuccessful == 4


def test_queryset_filters(seeded_redis):
    _, owner_a, owner_b, (repo_a, repo_b, repo_c) = seeded_redis
    repos = NotificationHealthRepo.objects.all()

    by_owner = repos.filter(ownerid=owner_a.ownerid).order_by("-commits")
    assert [r.repoid for r in by_owner] == [repo_a.repoid, repo_b.repoid]
    assert by_owner.count() == 2
    assert list(repos.filter(ownerid=999999)) == []
    assert list(repos.filter(repoid="not-a-number")) == []
    assert list(repos.none()) == []
    assert bool(repos.none()) is False

    owners = NotificationHealthOwner.objects.all()
    assert [o.ownerid for o in owners] == [owner_a.ownerid, owner_b.ownerid]
    owner = owners.filter(ownerid=owner_a.ownerid)[0]
    assert owner.repo_count == 2
    assert owner.upload_errors == "br: 3"


def test_queryset_admin_compat_shims():
    qs = NotificationHealthRepo.objects.all()
    assert qs.ordered is True
    assert qs.db == "default"
    assert qs.query.order_by == ("-unsuccessful",)
    assert qs.verbose_name_plural == "Notification health (repositories)"


@pytest.mark.parametrize(
    "term,expected",
    [
        ("123", ("repoid", 123)),
        ("repoid:123", ("repoid", 123)),
        (" ownerid: 9 ", ("ownerid", 9)),
        ("ownerid:abc", None),
        ("org/name", None),
    ],
)
def test_parse_id_search(term, expected):
    assert _parse_id_search(term, ("repoid", "ownerid")) == expected


def test_format_seconds():
    assert _format_seconds(None) == "—"
    assert _format_seconds(42.04) == "42.0s"
    assert _format_seconds(610.0) == "10m 10s"


class NotificationHealthAdminTest(TestCase):
    def setUp(self):
        self.redis = fakeredis.FakeStrictRedis()
        self._orig_queryset = nh_queryset.get_redis_connection
        self._orig_admin = redis_admin_module.get_redis_connection
        nh_queryset.get_redis_connection = lambda: self.redis  # type: ignore[assignment]
        redis_admin_module.get_redis_connection = lambda: self.redis  # type: ignore[assignment]

        self.owner_a = OwnerFactory(service="github", username="org-a")
        self.owner_b = OwnerFactory(service="gitlab", username="org-b")
        self.repo_a = RepositoryFactory(author=self.owner_a, name="fast")
        self.repo_b = RepositoryFactory(author=self.owner_a, name="slow")
        self.repo_c = RepositoryFactory(author=self.owner_b, name="other")

        self.client = Client()
        self.client.force_login(UserFactory(is_staff=True))

    def tearDown(self):
        nh_queryset.get_redis_connection = self._orig_queryset  # type: ignore[assignment]
        redis_admin_module.get_redis_connection = self._orig_admin  # type: ignore[assignment]

    def _seed(self):
        _seed(
            self.redis,
            self.owner_a,
            self.owner_b,
            self.repo_a,
            self.repo_b,
            self.repo_c,
        )

    def test_repo_changelist_renders_summary_and_rows(self):
        self._seed()
        response = self.client.get("/admin/redis_admin/notificationhealthrepo/")

        assert response.status_code == 200, response.content[:500]
        body = response.content.decode()
        assert "75.0% notified" in body
        assert "12/12 buckets" in body
        assert "Not triggered" in body
        assert "10m 10s / 11m 40s" in body
        assert "github:org-a/slow" in body
        assert "gitlab:org-b/other" in body
        assert "gce: 4" in body
        assert body.index("github:org-a/slow") < body.index("github:org-a/fast")

    def test_repo_changelist_filters_by_owner_search(self):
        self._seed()
        response = self.client.get(
            "/admin/redis_admin/notificationhealthrepo/",
            {"q": f"ownerid:{self.owner_b.ownerid}"},
        )

        assert response.status_code == 200
        body = response.content.decode()
        assert "gitlab:org-b/other" in body
        assert "github:org-a/slow" not in body

    def test_repo_changelist_sorts_by_p95(self):
        self._seed()
        p95_column = NotificationHealthRepoAdmin.list_display.index("p95_display")
        response = self.client.get(
            "/admin/redis_admin/notificationhealthrepo/", {"o": str(p95_column)}
        )

        assert response.status_code == 200
        body = response.content.decode()
        assert body.index("github:org-a/fast") < body.index("github:org-a/slow")

    def test_owner_changelist_links_to_repos(self):
        self._seed()
        response = self.client.get("/admin/redis_admin/notificationhealthowner/")

        assert response.status_code == 200
        body = response.content.decode()
        assert "github:org-a" in body
        assert "br: 3" in body
        assert f"q=ownerid%3A{self.owner_a.ownerid}" in body

    def test_changelist_without_snapshot(self):
        response = self.client.get("/admin/redis_admin/notificationhealthowner/")

        assert response.status_code == 200
        assert "No notification health snapshot in Redis" in response.content.decode()
