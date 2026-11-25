"""Login, browser session, own password and own API keys (CONTRACTS §4.1)."""

from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, Request, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator

from ..auth.credentials import hash_token, new_secret, validate_label, validate_password
from ..auth.principal import SESSION_COOKIE, Principal, origin_matches, require_web_user
from ..auth.ratelimit import client_address
from ..deps import Deps, get_deps
from ..errors import ApiError, not_found
from ..repos import users as users_repo
from ..services import identity
from ..views import ApiKeyView, IssuedApiKey, UserView

SESSION_TTL_SECONDS = 12 * 60 * 60

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class LoginRequest(_Strict):
    username: str = Field(max_length=64)
    password: str = Field(max_length=1024)


class PasswordChangeRequest(_Strict):
    current_password: str = Field(max_length=1024)
    new_password: str

    @field_validator("new_password")
    @classmethod
    def _password(cls, value: str) -> str:
        return validate_password(value)


class KeyCreateRequest(_Strict):
    label: str

    @field_validator("label")
    @classmethod
    def _label(cls, value: str) -> str:
        return validate_label(value)


class SessionView(BaseModel):
    user: UserView
    csrf_token: str


def _invalid_login() -> ApiError:
    return ApiError(401, "INVALID_CREDENTIALS", "invalid username or password")


def _set_session_cookie(response: Response, deps: Deps, token: str) -> None:
    response.set_cookie(
        SESSION_COOKIE,
        token,
        max_age=SESSION_TTL_SECONDS,
        path="/",
        httponly=True,
        samesite="strict",
        secure=not deps.config.web_origin_is_loopback,
    )


def _clear_session_cookie(response: Response, deps: Deps) -> None:
    response.delete_cookie(
        SESSION_COOKIE,
        path="/",
        httponly=True,
        samesite="strict",
        secure=not deps.config.web_origin_is_loopback,
    )


@router.post("/login", response_model=SessionView)
async def login(
    payload: LoginRequest, request: Request, response: Response, deps: Deps = Depends(get_deps)
) -> SessionView:
    if not origin_matches(request, deps.config.web_origin):
        raise ApiError(403, "ORIGIN_NOT_ALLOWED", "request origin is not allowed")
    username = payload.username.strip().lower()
    client = client_address(request, deps.config.trusted_proxy_hops)
    keys = [f"user:{username}", f"client:{client}"]
    retry_after = deps.login_limiter.reserve(keys)
    if retry_after:
        raise ApiError(
            429, "RATE_LIMITED", "too many failed logins", headers={"Retry-After": str(retry_after)}
        )
    failed = True
    try:
        user = await users_repo.get_user_by_username(deps.db, username)
        password_hash = user["password_hash"] if user else None
        valid = await deps.passwords.verify(password_hash, payload.password)
        if not valid or user is None or user["disabled"] or password_hash is None:
            raise _invalid_login()
        if deps.passwords.needs_rehash(password_hash):
            upgraded = await deps.passwords.hash(payload.password)
            if await users_repo.rehash_password(
                deps.db, user["id"], upgraded, expected_hash=password_hash
            ):
                password_hash = upgraded
        token, csrf_token = new_secret(), new_secret()
        now = deps.clock()
        issued = await users_repo.insert_web_session(
            deps.db,
            session_id=str(uuid.uuid4()),
            user_id=user["id"],
            token_hash=hash_token(token),
            csrf_token=csrf_token,
            now=now,
            expires_at=now + SESSION_TTL_SECONDS,
            password_hash=password_hash,
        )
        if not issued:
            raise _invalid_login()
        failed = False
    finally:
        deps.login_limiter.release(keys, failed=failed)
    _set_session_cookie(response, deps, token)
    response.headers["Cache-Control"] = "no-store"
    return SessionView(user=UserView.of(user), csrf_token=csrf_token)


@router.post("/logout", status_code=204)
async def logout(
    principal: Principal = Depends(require_web_user), deps: Deps = Depends(get_deps)
) -> Response:
    assert principal.web_session_id is not None
    await users_repo.delete_web_session(deps.db, principal.web_session_id)
    response = Response(status_code=204)
    _clear_session_cookie(response, deps)
    return response


@router.get("/me", response_model=SessionView)
async def me(
    principal: Principal = Depends(require_web_user), deps: Deps = Depends(get_deps)
) -> SessionView:
    user = await users_repo.get_user(deps.db, principal.user_id)
    assert user is not None and principal.csrf_token is not None
    return SessionView(user=UserView.of(user), csrf_token=principal.csrf_token)


@router.post("/password", status_code=204)
async def change_password(
    payload: PasswordChangeRequest,
    principal: Principal = Depends(require_web_user),
    deps: Deps = Depends(get_deps),
) -> Response:
    user = await users_repo.get_user(deps.db, principal.user_id)
    assert user is not None
    if not await deps.passwords.verify(user["password_hash"], payload.current_password):
        raise ApiError(403, "INVALID_CREDENTIALS", "current password is incorrect")
    new_hash = await deps.passwords.hash(payload.new_password)
    await identity.set_password(deps.db, principal.user_id, new_hash, now=deps.clock())
    response = Response(status_code=204)
    _clear_session_cookie(response, deps)
    return response


@router.get("/keys", response_model=list[ApiKeyView])
async def list_keys(
    principal: Principal = Depends(require_web_user), deps: Deps = Depends(get_deps)
) -> list[ApiKeyView]:
    return [ApiKeyView.of(row) for row in await users_repo.list_api_keys(deps.db, principal.user_id)]


@router.post("/keys", status_code=201, response_model=IssuedApiKey)
async def create_key(
    payload: KeyCreateRequest,
    principal: Principal = Depends(require_web_user),
    deps: Deps = Depends(get_deps),
) -> IssuedApiKey:
    key, token = await identity.issue_api_key(
        deps.db, principal.user_id, payload.label, now=deps.clock()
    )
    return IssuedApiKey(key=ApiKeyView.of(key), token=token)


@router.delete("/keys/{key_id}", status_code=204)
async def revoke_key(
    key_id: str, principal: Principal = Depends(require_web_user), deps: Deps = Depends(get_deps)
) -> Response:
    if not await users_repo.revoke_api_key(deps.db, principal.user_id, key_id, now=deps.clock()):
        raise not_found("key")
    return Response(status_code=204)
