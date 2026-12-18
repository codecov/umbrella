from datetime import UTC, datetime, timedelta

import pytest
from django.utils import timezone

from shared.django_apps.codecov_auth.models import Owner
from shared.django_apps.codecov_auth.tests.factories import OwnerFactory, SessionFactory
from shared.django_apps.core.models import Pull
from shared.django_apps.core.tests.factories import PullFactory, RepositoryFactory


@pytest.mark.django_db
def test_annotate_last_seen():
    no_activity = OwnerFactory()
    session_user = OwnerFactory()
    pull_user = OwnerFactory()
    repository = RepositoryFactory()

    latest_session = timezone.now()
    SessionFactory(owner=session_user, lastseen=latest_session - timedelta(days=1))
    SessionFactory(owner=session_user, lastseen=latest_session, type="login")
    session_user_pull = PullFactory(author=session_user, repository=repository)
    Pull.objects.filter(pk=session_user_pull.pk).update(
        updatestamp=datetime(2024, 1, 1, 12, 0, 0)
    )

    older_pull = PullFactory(author=pull_user, repository=repository)
    latest_pull = PullFactory(author=pull_user, repository=repository)
    Pull.objects.filter(pk=older_pull.pk).update(
        updatestamp=datetime(2024, 1, 1, 12, 0, 0)
    )
    latest_pull_timestamp = datetime(2024, 2, 1, 12, 0, 0)
    Pull.objects.filter(pk=latest_pull.pk).update(updatestamp=latest_pull_timestamp)

    owners = Owner.objects.filter(
        ownerid__in=[no_activity.pk, session_user.pk, pull_user.pk]
    ).annotate_last_seen()
    last_seen_by_owner = {owner.pk: owner.last_seen for owner in owners}

    assert last_seen_by_owner[no_activity.pk] is None
    assert last_seen_by_owner[session_user.pk] == latest_session
    assert last_seen_by_owner[pull_user.pk] == latest_pull_timestamp.replace(tzinfo=UTC)
