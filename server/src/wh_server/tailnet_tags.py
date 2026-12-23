"""Tailnet tag names (CONTRACTS §8)."""

ORCHESTRATOR_TAG = "tag:wh-orchestrator"
EPHEMERAL_TAG = "tag:wh-ephemeral"
WORKER_TAG_PREFIX = "tag:wh-worker-"
PERSONAL_TAG_PREFIX = "tag:wh-personal-"
POOL_TAG_PREFIX = "tag:wh-pool-"
SHARED_GROUP_NAME = "shared"


def worker_group_tag(group_name: str) -> str:
    """Tag held by the workers of a ``shared`` or ``named`` group."""
    return WORKER_TAG_PREFIX + group_name


def personal_tag(username: str) -> str:
    """Tag held by a user's personal workers."""
    return PERSONAL_TAG_PREFIX + username


def pool_tag(username: str) -> str:
    """Tag held by a user's pool workers."""
    return POOL_TAG_PREFIX + username


def pool_username_from_tag(tag: str) -> str | None:
    """Extract the owner username from a pool tag, or None if not a pool tag."""
    if tag.startswith(POOL_TAG_PREFIX) and len(tag) > len(POOL_TAG_PREFIX):
        return tag[len(POOL_TAG_PREFIX):]
    return None

