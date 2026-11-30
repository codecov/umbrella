import json
import logging

from google.cloud import pubsub_v1
from sqlalchemy import event, inspect, select
from sqlalchemy.orm import Session, object_session

from database.models.core import Owner, Repository
from helpers.environment import is_enterprise
from shared.config import get_config
from shared.plan.change_log import (
    PLAN_TRACKED_FIELDS,
    has_plan_change,
    log_owner_plan_change,
)

_pubsub_publisher = None

_PENDING_OWNER_SYNCS = "shelter_pending_owner_syncs"

log = logging.getLogger(__name__)


def _is_shelter_enabled():
    return get_config(
        "setup", "shelter", "enabled", default=False if is_enterprise() else True
    )


def _get_pubsub_publisher():
    global _pubsub_publisher  # noqa: PLW0603
    if not _pubsub_publisher:
        _pubsub_publisher = pubsub_v1.PublisherClient()
    return _pubsub_publisher


def _publish_shelter_sync(sync_type: str, entity_id: int) -> None:
    try:
        pubsub_project_id = get_config("setup", "shelter", "pubsub_project_id")
        pubsub_topic_id = get_config("setup", "shelter", "sync_repo_topic_id")

        if pubsub_project_id and pubsub_topic_id:
            publisher = _get_pubsub_publisher()
            topic_path = publisher.topic_path(pubsub_project_id, pubsub_topic_id)
            publisher.publish(
                topic_path,
                json.dumps(
                    {
                        "type": sync_type,
                        "sync": "one",
                        "id": entity_id,
                    }
                ).encode("utf-8"),
            )
        log.info(
            "Message published for shelter sync",
            extra={"sync_type": sync_type, "entity_id": entity_id},
        )
    except Exception as e:
        log.warning(
            "Failed to publish shelter sync message",
            extra={"sync_type": sync_type, "entity_id": entity_id, "error": e},
        )


def _sync_repo(repository: Repository):
    log.info(f"Signal triggered for repository {repository.repoid}")
    _publish_shelter_sync("repo", repository.repoid)


def _sync_owner(owner: Owner):
    log.info(
        "Signal triggered for owner",
        extra={"ownerid": owner.ownerid},
    )
    _publish_shelter_sync("owner", owner.ownerid)


@event.listens_for(Owner, "after_insert")
def after_insert_owner(mapper, connection, target: Owner):
    if not _is_shelter_enabled():
        log.debug("Shelter is not enabled, skipping after_insert signal")
        return

    state = inspect(target)
    # Shelter serializes username, so an owner without one can't be synced yet
    if not state.dict.get("username"):
        return

    # Shelter keeps retrying ids it can't find, so wait for the insert to commit.
    # Hold the state rather than the owner so the identity map can still drop it.
    pending = object_session(target).info.setdefault(_PENDING_OWNER_SYNCS, [])
    pending.append(state)


@event.listens_for(Session, "after_commit")
def publish_pending_owner_syncs(session: Session):
    # after_commit also fires when a savepoint is released
    if session.in_nested_transaction():
        return

    for state in session.info.pop(_PENDING_OWNER_SYNCS, []):
        # a rolled back insert loses its identity key
        if state.identity and not state.was_deleted:
            _publish_shelter_sync("owner", state.identity[0])


@event.listens_for(Session, "after_transaction_end")
def discard_pending_owner_syncs(session: Session, transaction):
    if transaction.parent is None:
        session.info.pop(_PENDING_OWNER_SYNCS, None)


@event.listens_for(Repository, "after_insert")
def after_insert_repo(mapper, connection, target: Repository):
    if not _is_shelter_enabled():
        log.debug("Shelter is not enabled, skipping after_insert signal")
        return

    # Send to shelter service
    log.info("After insert signal", extra={"repoid": target.repoid})
    _sync_repo(target)


@event.listens_for(Repository, "after_update")
def after_update_repo(mapper, connection, target: Repository):
    if not _is_shelter_enabled():
        log.debug("Shelter is not enabled, skipping after_update signal")
        return

    # Send to shelter service
    state = inspect(target)

    for attr in state.attrs:
        if attr.key in ["name", "upload_token", "ownerid", "private"]:
            history = attr.history
            # Detects if there are changes and if said changes are different.
            # has_changes() is True when you update the an entry with the same value,
            # so we must ensure those values are different to trigger the signal
            if history.has_changes() and history.deleted and history.added:
                old_value = history.deleted[0]
                new_value = history.added[0]
                if old_value != new_value:
                    log.info("After update signal", extra={"repoid": target.repoid})
                    _sync_repo(target)
                    break


@event.listens_for(Owner, "after_update")
def after_update_owner(mapper, connection, target: Owner):
    if not _is_shelter_enabled():
        log.debug("Shelter is not enabled, skipping after_update signal")
        return

    # deleted is empty when the old value wasn't loaded, e.g. it expired on commit
    history = inspect(target).attrs.username.history
    if not history.added or not history.added[0]:
        return
    if history.deleted and history.deleted[0] == history.added[0]:
        return

    log.info("After owner username update signal", extra={"ownerid": target.ownerid})
    _sync_owner(target)
    repoids = connection.execute(
        select(Repository.repoid).where(Repository.ownerid == target.ownerid)
    ).scalars()
    for repoid in repoids:
        _publish_shelter_sync("repo", repoid)


@event.listens_for(Owner, "before_update")
def log_owner_plan_change_on_update(mapper, connection, target: Owner):
    state = inspect(target)
    added = {}
    for field in PLAN_TRACKED_FIELDS:
        history = state.attrs[field].history
        if history.added:
            added[field] = history.added[0]
    if not has_plan_change(added):
        return

    # Attribute history has no old value for expired attributes (e.g. after
    # commit), so read the row before it's updated.
    row = connection.execute(
        select(*(mapper.columns[field] for field in PLAN_TRACKED_FIELDS)).where(
            mapper.columns["ownerid"] == target.ownerid
        )
    ).one()
    previous = dict(zip(PLAN_TRACKED_FIELDS, row))
    log_owner_plan_change(target, previous, {**previous, **added})
