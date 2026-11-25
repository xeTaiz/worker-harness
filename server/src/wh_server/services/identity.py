"""User lifecycle: creation with personal group, bootstrap, admin updates, invites, enrollment."""

from __future__ import annotations

import uuid

from ..auth.credentials import hash_token, new_api_key, new_secret
from ..database import Database, IntegrityError, Row, Transaction
from ..repos import groups as groups_repo
from ..repos import invites as invites_repo
from ..repos import settings as settings_repo
from ..repos import users as users_repo
from ..ports import HeadscaleClient
from ..tailnet_tags import SHARED_GROUP_NAME, personal_tag, worker_group_tag


class IdentityConflict(Exception):
    """A request contradicts existing identity state (duplicate name, last admin, …)."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class AlreadyBootstrapped(Exception):
    """``bootstrap-admin`` already ran for this database."""


class InvalidInvite(Exception):
    """The invite code is unknown, used, expired, or its user is disabled."""


async def _insert_user_with_personal_group(
    tx: Transaction, *, username: str, display_name: str, password_hash: str | None, is_admin: bool, now: float
) -> str:
    user_id = str(uuid.uuid4())
    group_id = str(uuid.uuid4())
    try:
        await users_repo.insert_user(
            tx,
            user_id=user_id,
            username=username,
            display_name=display_name,
            password_hash=password_hash,
            is_admin=is_admin,
            now=now,
        )
        await groups_repo.insert_group(
            tx,
            group_id=group_id,
            name=username,
            kind="personal",
            tailnet_tag=personal_tag(username),
            owner_user_id=user_id,
            now=now,
        )
    except IntegrityError as exc:
        raise IdentityConflict("USERNAME_TAKEN", f"username {username!r} is taken") from exc
    await groups_repo.add_member(tx, group_id, user_id)
    return user_id


async def create_user(
    db: Database,
    *,
    username: str,
    display_name: str,
    password_hash: str | None,
    is_admin: bool,
    now: float,
    headscale: HeadscaleClient | None = None,
) -> Row:
    """Create a user and their ``personal`` group (tag ``tag:wh-personal-<username>``).

    With ``headscale`` the personal tag is added to the Headscale policy after the commit
    (installers ensure it again before minting keys, so a failure here is recoverable).
    """
    async with db.transaction() as tx:
        user_id = await _insert_user_with_personal_group(
            tx,
            username=username,
            display_name=display_name,
            password_hash=password_hash,
            is_admin=is_admin,
            now=now,
        )
        user = await users_repo.get_user(tx, user_id)
    assert user is not None
    if headscale is not None:
        await headscale.ensure_tag(personal_tag(username))
    return user


async def bootstrap_admin(
    db: Database,
    *,
    username: str,
    display_name: str,
    password_hash: str,
    now: float,
    headscale: HeadscaleClient | None = None,
) -> Row:
    """Create the first admin, their personal group and the ``shared`` group; once per database.

    With ``headscale`` the personal and shared tags are ensured after the commit.
    """
    async with db.transaction() as tx:
        if (await settings_repo.get_settings(tx))["bootstrap_user_id"] is not None:
            raise AlreadyBootstrapped("this database is already bootstrapped")
        user_id = await _insert_user_with_personal_group(
            tx,
            username=username,
            display_name=display_name,
            password_hash=password_hash,
            is_admin=True,
            now=now,
        )
        shared_id = str(uuid.uuid4())
        await groups_repo.insert_group(
            tx,
            group_id=shared_id,
            name=SHARED_GROUP_NAME,
            kind="shared",
            tailnet_tag=worker_group_tag(SHARED_GROUP_NAME),
            owner_user_id=None,
            now=now,
        )
        await groups_repo.add_member(tx, shared_id, user_id)
        await settings_repo.mark_bootstrapped(tx, user_id=user_id, shared_group_id=shared_id, now=now)
        user = await users_repo.get_user(tx, user_id)
    assert user is not None
    if headscale is not None:
        await headscale.ensure_tag(personal_tag(username))
        await headscale.ensure_tag(worker_group_tag(SHARED_GROUP_NAME))
    return user


async def update_user(
    db: Database,
    user_id: str,
    *,
    display_name: str | None,
    disabled: bool | None,
    is_admin: bool | None,
    now: float,
) -> Row | None:
    """Apply an admin edit; disabling revokes every key and session. None if no such user."""
    async with db.transaction() as tx:
        user = await users_repo.get_user(tx, user_id)
        if user is None:
            return None
        new_disabled = user["disabled"] if disabled is None else disabled
        new_admin = user["is_admin"] if is_admin is None else is_admin
        loses_admin = user["is_admin"] and not user["disabled"] and (new_disabled or not new_admin)
        if loses_admin and await users_repo.count_other_enabled_admins(tx, user_id) == 0:
            raise IdentityConflict("LAST_ADMIN", "cannot remove the last enabled administrator")
        await users_repo.update_user(
            tx,
            user_id,
            display_name=user["display_name"] if display_name is None else display_name,
            disabled=new_disabled,
            is_admin=new_admin,
            now=now,
        )
        if new_disabled and not user["disabled"]:
            await users_repo.revoke_all_api_keys(tx, user_id, now=now)
            await users_repo.delete_user_sessions(tx, user_id)
        return await users_repo.get_user(tx, user_id)


async def set_password(db: Database, user_id: str, password_hash: str, *, now: float) -> bool:
    """Replace the password and end the user's web sessions; False if no such user."""
    async with db.transaction() as tx:
        return await users_repo.set_password_hash(tx, user_id, password_hash, now=now)


async def issue_api_key(db: Database, user_id: str, label: str, *, now: float) -> tuple[Row, str]:
    """Create an API key; returns (key row, token). The token is never stored."""
    token, token_hash, prefix = new_api_key()
    async with db.transaction() as tx:
        key = await users_repo.insert_api_key(
            tx,
            key_id=str(uuid.uuid4()),
            user_id=user_id,
            label=label,
            token_hash=token_hash,
            prefix=prefix,
            now=now,
        )
    return key, token


async def create_invite(
    db: Database, *, user_id: str, created_by: str, ttl_seconds: float, now: float
) -> tuple[str, float] | None:
    """One-time enrollment code for ``user_id``; returns (code, expires_at), None if no such user."""
    code = new_secret()
    expires_at = now + ttl_seconds
    async with db.transaction() as tx:
        if await users_repo.get_user(tx, user_id) is None:
            return None
        await invites_repo.insert_invite(
            tx,
            invite_id=str(uuid.uuid4()),
            code_hash=hash_token(code),
            created_by=created_by,
            user_id=user_id,
            now=now,
            expires_at=expires_at,
        )
    return code, expires_at


async def enroll(
    db: Database, *, invite_code: str, label: str, password_hash: str | None, now: float
) -> tuple[Row, Row, str]:
    """Redeem an invite: consume it, optionally set the password, issue an API key.

    Returns (user, key row, token). All effects commit together or not at all.
    """
    token, token_hash, prefix = new_api_key()
    async with db.transaction() as tx:
        invite = await invites_repo.consume_invite(tx, hash_token(invite_code), now=now)
        if invite is None:
            raise InvalidInvite("invite code is invalid, used or expired")
        user = await users_repo.get_user(tx, invite["user_id"])
        if user is None or user["disabled"]:
            raise InvalidInvite("invite code is invalid, used or expired")
        if password_hash is not None:
            await users_repo.set_password_hash(tx, user["id"], password_hash, now=now)
        key = await users_repo.insert_api_key(
            tx,
            key_id=str(uuid.uuid4()),
            user_id=user["id"],
            label=label,
            token_hash=token_hash,
            prefix=prefix,
            now=now,
        )
    return user, key, token
