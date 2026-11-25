"""Tailnet tag names (CONTRACTS §8)."""

ORCHESTRATOR_TAG = "tag:wh-orchestrator"
EPHEMERAL_TAG = "tag:wh-ephemeral"
WORKER_TAG_PREFIX = "tag:wh-worker-"
PERSONAL_TAG_PREFIX = "tag:wh-personal-"
SHARED_GROUP_NAME = "shared"


def worker_group_tag(group_name: str) -> str:
    """Tag held by the workers of a ``shared`` or ``named`` group."""
    return WORKER_TAG_PREFIX + group_name


def personal_tag(username: str) -> str:
    """Tag held by a user's personal workers."""
    return PERSONAL_TAG_PREFIX + username
