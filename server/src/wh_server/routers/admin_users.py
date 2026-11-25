"""Admin user management and invites (CONTRACTS §4.2, users part)."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..auth.credentials import normalize_username, validate_display_name, validate_password
from ..auth.principal import Principal, require_admin_web
from ..deps import Deps, get_deps
from ..errors import ApiError, not_found
from ..repos import users as users_repo
from ..services import identity
from ..views import UserView

router = APIRouter(prefix="/api/v1/admin/users", tags=["admin"])

MAX_INVITE_TTL_SECONDS = 30 * 24 * 60 * 60


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class UserCreateRequest(_Strict):
    username: str
    display_name: str
    is_admin: bool = False
    password: str | None = None

    @field_validator("username")
    @classmethod
    def _username(cls, value: str) -> str:
        return normalize_username(value)

    @field_validator("display_name")
    @classmethod
    def _display_name(cls, value: str) -> str:
        return validate_display_name(value)

    @field_validator("password")
    @classmethod
    def _password(cls, value: str | None) -> str | None:
        return None if value is None else validate_password(value)


class UserUpdateRequest(_Strict):
    display_name: str | None = None
    disabled: bool | None = None
    is_admin: bool | None = None

    @field_validator("display_name")
    @classmethod
    def _display_name(cls, value: str | None) -> str | None:
        return None if value is None else validate_display_name(value)


class PasswordResetRequest(_Strict):
    password: str

    @field_validator("password")
    @classmethod
    def _password(cls, value: str) -> str:
        return validate_password(value)


class InviteCreateRequest(_Strict):
    ttl_seconds: int = Field(default=86400, ge=60, le=MAX_INVITE_TTL_SECONDS)


class InviteView(BaseModel):
    code: str
    expires_at: float


def _conflict(exc: identity.IdentityConflict) -> ApiError:
    return ApiError(409, exc.code, exc.message)


@router.get("", response_model=list[UserView])
async def list_users(
    _admin: Principal = Depends(require_admin_web), deps: Deps = Depends(get_deps)
) -> list[UserView]:
    return [UserView.of(row) for row in await users_repo.list_users(deps.db)]


@router.post("", status_code=201, response_model=UserView)
async def create_user(
    payload: UserCreateRequest,
    _admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> UserView:
    password_hash = None if payload.password is None else await deps.passwords.hash(payload.password)
    try:
        user = await identity.create_user(
            deps.db,
            username=payload.username,
            display_name=payload.display_name,
            password_hash=password_hash,
            is_admin=payload.is_admin,
            now=deps.clock(),
            headscale=deps.headscale,
        )
    except identity.IdentityConflict as exc:
        raise _conflict(exc) from exc
    return UserView.of(user)


@router.patch("/{user_id}", response_model=UserView)
async def update_user(
    user_id: str,
    payload: UserUpdateRequest,
    _admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> UserView:
    try:
        user = await identity.update_user(
            deps.db,
            user_id,
            display_name=payload.display_name,
            disabled=payload.disabled,
            is_admin=payload.is_admin,
            now=deps.clock(),
        )
    except identity.IdentityConflict as exc:
        raise _conflict(exc) from exc
    if user is None:
        raise not_found("user")
    return UserView.of(user)


@router.post("/{user_id}/password", status_code=204)
async def reset_password(
    user_id: str,
    payload: PasswordResetRequest,
    _admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> Response:
    password_hash = await deps.passwords.hash(payload.password)
    if not await identity.set_password(deps.db, user_id, password_hash, now=deps.clock()):
        raise not_found("user")
    return Response(status_code=204)


@router.post("/{user_id}/invites", status_code=201, response_model=InviteView)
async def create_invite(
    user_id: str,
    payload: InviteCreateRequest | None = None,
    admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> InviteView:
    ttl = (payload or InviteCreateRequest()).ttl_seconds
    created = await identity.create_invite(
        deps.db, user_id=user_id, created_by=admin.user_id, ttl_seconds=ttl, now=deps.clock()
    )
    if created is None:
        raise not_found("user")
    code, expires_at = created
    return InviteView(code=code, expires_at=expires_at)
