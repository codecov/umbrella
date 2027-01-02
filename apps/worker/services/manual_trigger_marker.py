from shared.helpers.redis import get_redis_connection

MANUAL_TRIGGER_MARKER_KEY_PREFIX = "manual_trigger_fired"
MANUAL_TRIGGER_MARKER_TTL_SECONDS = 24 * 60 * 60


def manual_trigger_marker_key(repo_id: int, commit_sha: str) -> str:
    return f"{MANUAL_TRIGGER_MARKER_KEY_PREFIX}_{repo_id}_{commit_sha}"


def mark_manual_trigger_fired(repo_id: int, commit_sha: str) -> None:
    get_redis_connection().set(
        manual_trigger_marker_key(repo_id, commit_sha),
        "1",
        ex=MANUAL_TRIGGER_MARKER_TTL_SECONDS,
    )


def has_manual_trigger_fired(repo_id: int, commit_sha: str) -> bool:
    return bool(
        get_redis_connection().exists(manual_trigger_marker_key(repo_id, commit_sha))
    )
