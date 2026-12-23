"""Request principals and the auth dependencies (CONTRACTS §3).

* ``Authorization: Bearer whk_…`` is an API key. A present but invalid bearer
  is a 401 and never falls back to the cookie.
* Cookie ``wh_session`` is a web session; mutating requests (non GET/HEAD/OPTIONS)
  need ``Origin == WH_WEB_ORIGIN`` and ``X-CSRF-Token``.
* ``require_user`` accepts either; ``require_web_user`` needs a web session;
  ``require_admin_web`` needs an admin's web session (admin API keys get 403
  ``WEB_SESSION_REQUIRED``).
"""

from __future__ import annotations

import hmac
from dataclasses import dataclass
from typing import Literal

from fastapi import Depends, Request
from starlette.requests import HTTPConnection

from ..deps import Deps, get_deps
from ..errors import ApiError
from ..repos import users as users_repo
from .credentials import API_KEY_PREFIX, hash_token

SESSION_COOKIE = "wh_session"
CSRF_HEADER = "x-csrf-token"
SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})

CredentialKind = Literal["api_key", "web_session", "tunnel_session"]
"""``tunnel_session`` = the ``wh_tunnel`` cookie, valid only on its own tunnel origin."""


@dataclass(frozen=True)
class Principal:
    user_id: str
    username: str
    display_name: str
    is_admin: bool
    credential_kind: CredentialKind
    actor_id: str
    web_session_id: str | None = None
    csrf_token: str | None = None


async def actor_valid(deps: Deps, actor_id: str, user_id: str) -> bool:
    """Whether the credential ``actor_id`` of the user still authenticates now: the API key is
    unrevoked or the web/tunnel session unexpired, and the user is enabled."""
    kind, _, credential_id = actor_id.partition(":")
    if kind == "api_key":
        sql = """SELECT 1 FROM api_keys AS k JOIN users AS u ON u.id = k.user_id
                 WHERE k.id=? AND k.user_id=? AND k.revoked_at IS NULL AND u.disabled=0"""
        params: tuple[object, ...] = (credential_id, user_id)
    elif kind in ("web_session", "tunnel_session"):
        table = "web_sessions" if kind == "web_session" else "tunnel_sessions"
        sql = f"""SELECT 1 FROM {table} AS s JOIN users AS u ON u.id = s.user_id
                  WHERE s.id=? AND s.user_id=? AND s.expires_at > ? AND u.disabled=0"""
        params = (credential_id, user_id, deps.clock())
    else:
        return False
    return await deps.db.fetchone(sql, params) is not None

async def credential_valid(deps: Deps, principal: Principal) -> bool:
    """:func:`actor_valid` for the principal's own credential. Long-lived responses (event
    streams, tunnel WebSockets) call this periodically because they authenticated only once."""
    return await actor_valid(deps, principal.actor_id, principal.user_id)


def unauthenticated(message: str = "authentication required") -> ApiError:
    return ApiError(401, "UNAUTHENTICATED", message, headers={"WWW-Authenticate": "Bearer"})


async def resolve_bearer(deps: Deps, header: str) -> Principal:
    """API-key principal of an ``Authorization`` header; 401 when it is not a valid key."""
    scheme, _, token = header.partition(" ")
    token = token.strip()
    if scheme.lower() != "bearer" or not token.startswith(API_KEY_PREFIX):
        raise unauthenticated("invalid credentials")
    resolved = await users_repo.resolve_api_key(deps.db, hash_token(token), now=deps.clock())
    if resolved is None:
        raise unauthenticated("invalid credentials")
    key_id, user = resolved
    return Principal(
        user_id=user["id"],
        username=user["username"],
        display_name=user["display_name"],
        is_admin=user["is_admin"],
        credential_kind="api_key",
        actor_id=f"api_key:{key_id}",
    )


async def _resolve_cookie(deps: Deps, token: str) -> Principal:
    resolved = await users_repo.resolve_web_session(deps.db, hash_token(token), now=deps.clock())
    if resolved is None:
        raise unauthenticated("session expired or invalid")
    session, user = resolved
    return Principal(
        user_id=user["id"],
        username=user["username"],
        display_name=user["display_name"],
        is_admin=user["is_admin"],
        credential_kind="web_session",
        actor_id=f"web_session:{session['id']}",
        web_session_id=session["id"],
        csrf_token=session["csrf_token"],
    )


def origin_matches(request: Request, web_origin: str) -> bool:
    origin = request.headers.get("origin")
    return origin is not None and hmac.compare_digest(origin, web_origin)


def _enforce_browser_mutation(request: Request, principal: Principal, web_origin: str) -> None:
    if request.method in SAFE_METHODS:
        return
    if not origin_matches(request, web_origin):
        raise ApiError(403, "ORIGIN_NOT_ALLOWED", "request origin is not allowed")
    token = request.headers.get(CSRF_HEADER, "")
    if not token or not principal.csrf_token or not hmac.compare_digest(token, principal.csrf_token):
        raise ApiError(403, "CSRF_FAILED", "missing or invalid CSRF token")


async def authenticate(conn: HTTPConnection, deps: Deps) -> Principal:
    """Bearer or ``wh_session`` principal of a control-API request; no CSRF check, no caching.

    Tunnel origins never use this: ``services/proxy.py`` accepts only bearer keys and
    the ``wh_tunnel`` cookie there.
    """
    header = conn.headers.get("authorization")
    if header is not None:
        return await resolve_bearer(deps, header)
    cookie = conn.cookies.get(SESSION_COOKIE)
    if not cookie:
        raise unauthenticated()
    return await _resolve_cookie(deps, cookie)


async def require_user(request: Request, deps: Deps = Depends(get_deps)) -> Principal:
    """Any authenticated user (API key or web session)."""
    cached = getattr(request.state, "principal", None)
    if cached is not None:
        return cached
    principal = await authenticate(request, deps)
    if principal.credential_kind == "web_session":
        _enforce_browser_mutation(request, principal, deps.config.web_origin)
    request.state.principal = principal
    return principal


async def optional_user(request: Request, deps: Deps = Depends(get_deps)) -> Principal | None:
    """The caller's principal on public read-only routes, or None. Missing, invalid or
    expired credentials of any kind make the caller anonymous: never a 401."""
    try:
        return await authenticate(request, deps)
    except ApiError as error:
        if error.status_code != 401:
            raise
        return None


async def require_web_user(principal: Principal = Depends(require_user)) -> Principal:
    if principal.credential_kind != "web_session":
        raise ApiError(403, "WEB_SESSION_REQUIRED", "this operation requires a browser session")
    return principal


async def require_admin_web(principal: Principal = Depends(require_web_user)) -> Principal:
    if not principal.is_admin:
        raise ApiError(403, "ADMIN_REQUIRED", "this operation requires an administrator")
    return principal
