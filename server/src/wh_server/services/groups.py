"""Admin management of worker groups (CONTRACTS §4.2): named groups, members, required storages."""

from __future__ import annotations

import re
import uuid
from typing import Any

from ..database import Conn, Database, IntegrityError, Row
from ..errors import ApiError, not_found
from ..ports import HeadscaleClient
from ..repos import groups as groups_repo
from ..repos import storages as storages_repo
from ..repos import users as users_repo
from ..tailnet_tags import worker_group_tag
from ..views import StorageView, UserView

GROUP_NAME_PATTERN = re.compile(r"^[a-z0-9-]{2,32}$")

async def group_view(conn: Conn, group: Row) -> dict[str, Any]:
    members = [await users_repo.get_user(conn, user_id) for user_id in await groups_repo.list_member_ids(conn, group["id"])]
    storages = await storages_repo.list_group_storages(conn, group["id"])
    return {
        "id": group["id"],
        "name": group["name"],
        "kind": group["kind"],
        "tailnet_tag": group["tailnet_tag"],
        "members": [UserView.of(user).model_dump() for user in members if user is not None],
        "storages": [StorageView.of(storage).model_dump() for storage in storages],
    }

async def list_group_views(conn: Conn) -> list[dict[str, Any]]:
    return [await group_view(conn, group) for group in await groups_repo.list_groups(conn)]

async def create_named_group(
    db: Database, headscale: HeadscaleClient, *, name: str, now: float
) -> dict[str, Any]:
    """Ensure ``tag:wh-worker-<name>`` in Headscale first, then store the group (409 on duplicates)."""
    if not GROUP_NAME_PATTERN.fullmatch(name):
        raise ApiError(422, "INVALID_GROUP_NAME", "group name must be 2-32 characters of a-z, 0-9 and -")
    tag = worker_group_tag(name)
    async with db.transaction() as tx:
        if await groups_repo.get_group_by_tag(tx, tag) is not None:
            raise ApiError(409, "GROUP_EXISTS", f"group {name!r} exists")
    await headscale.ensure_tag(tag)
    group_id = str(uuid.uuid4())
    try:
        async with db.transaction() as tx:
            await groups_repo.insert_group(
                tx, group_id=group_id, name=name, kind="named", tailnet_tag=tag, owner_user_id=None, now=now
            )
            group = await groups_repo.get_group(tx, group_id)
            assert group is not None
            return await group_view(tx, group)
    except IntegrityError as exc:
        raise ApiError(409, "GROUP_EXISTS", f"group {name!r} exists") from exc

async def set_members(db: Database, group_id: str, user_ids: list[str]) -> dict[str, Any]:
    """Replace a shared/named group's members; personal groups are immutable (409)."""
    async with db.transaction() as tx:
        group = await groups_repo.get_group(tx, group_id)
        if group is None:
            raise not_found("group")
        if group["kind"] == "personal":
            raise ApiError(409, "PERSONAL_GROUP_IMMUTABLE", "personal group membership cannot change")
        for user_id in user_ids:
            if await users_repo.get_user(tx, user_id) is None:
                raise ApiError(422, "UNKNOWN_USER", f"unknown user id {user_id!r}")
        await groups_repo.set_members(tx, group_id, user_ids)
        return await group_view(tx, group)

async def set_storages(db: Database, group_id: str, storage_ids: list[str]) -> dict[str, Any]:
    """Replace a group's required storages."""
    async with db.transaction() as tx:
        group = await groups_repo.get_group(tx, group_id)
        if group is None:
            raise not_found("group")
        unknown = set(storage_ids) - await storages_repo.existing_ids(tx, storage_ids)
        if unknown:
            raise ApiError(422, "UNKNOWN_STORAGE", f"unknown storage ids: {sorted(unknown)}")
        await storages_repo.set_group_storages(tx, group_id, storage_ids)
        return await group_view(tx, group)
