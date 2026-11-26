"""Owner-only HTTP/WebSocket reverse proxy on isolated tunnel origins (CONTRACTS §4.7).

Every tunnel has its own origin ``<label>.<WH_TUNNEL_DOMAIN>``; the control app hands
requests for those hosts to the tunnel app (``tunnel_host_label`` decides,
``routers/tunnel_origin.py`` serves). ``<origin>/<path>?<query>`` →
``<upstream>/<path>?<query>`` where ``<upstream>`` is
``deps.tunnel_upstream(address, remote_port)``. ``address`` is the worker's Tailnet
IPv4 (userspace tailscaled forwards it to the worker's ``127.0.0.1:<port>``; IPv6
would land on ``::1``, so MagicDNS names are not used); tests inject a loopback server.

Why a separate origin: a tunnelled app runs arbitrary JavaScript. On the control
origin it could act with the viewer's harness session (review finding R4). On its
own origin it sees neither the control ``wh_session`` cookie (host-only on the
control host) nor any other tunnel's cookie.

Authority: the tunnel's owner, with ``Authorization: Bearer whk_…`` (API key) or the
``wh_tunnel`` cookie of exactly this tunnel (``services/tunnels.py`` issues it for a
one-time ticket); the worker must still be visible to them. ``wh_session`` is never
consulted here. A present but invalid bearer is 401 and never falls back to the
cookie; another user's valid key is 404 (existence is not revealed).

Browser mutation rule (cookie-authenticated, method not GET/HEAD/OPTIONS):
``Origin`` == this tunnel's origin *and* ``Sec-Fetch-Site: same-origin``; the control
origin and other tunnels are rejected (403 ``ORIGIN_NOT_ALLOWED``). Cookie WebSockets
need ``Origin`` == this tunnel's origin (and ``Sec-Fetch-Site``, when sent,
``same-origin``). Bearer requests carry no ambient authority and are not checked.
Open WebSockets are re-checked every ``WS_RECHECK_SECONDS`` and closed (1008) once the
tunnel is closed or the credential revoked.

Header hygiene: hop-by-hop headers (and those named in ``Connection``) are dropped
both ways; ``Authorization`` and the harness cookies (``wh_session``, ``wh_tunnel``)
never reach the upstream (other cookies do, so apps keep their own sessions).
Upstream ``Set-Cookie`` may not set a harness cookie and loses ``Domain`` (a parent
domain cookie would reach every other tunnel). Upstream-origin ``Location`` headers
become paths on the tunnel origin.
"""

from __future__ import annotations

import asyncio
import hmac
import re
from collections.abc import AsyncIterator, Iterable
from contextlib import suppress
from urllib.parse import urlsplit

import httpx
from fastapi import Request, WebSocket
from starlette.requests import HTTPConnection
from starlette.responses import Response, StreamingResponse
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidURI

from ..auth.credentials import hash_token
from ..auth.principal import (
    SAFE_METHODS,
    SESSION_COOKIE,
    Principal,
    credential_valid,
    resolve_bearer,
    unauthenticated,
)
from ..database import Row
from ..deps import Deps
from ..errors import ApiError, not_found
from ..ports import WorkerRecord
from ..repos import tunnels as tunnels_repo
from ..repos import workers as workers_repo
from . import tunnels as tunnels_service
from . import workers as workers_service

TUNNEL_COOKIE = "wh_tunnel"
HARNESS_COOKIES = frozenset({SESSION_COOKIE, TUNNEL_COOKIE})
RESERVED_PREFIX = "/__wh/"
HOP_BY_HOP = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "proxy-connection",
    "te", "trailer", "transfer-encoding", "upgrade",
})
_REQUEST_DROP = frozenset({"host", "authorization", "cookie", "content-length"})
_WEBSOCKET_DROP = frozenset({
    "sec-websocket-key", "sec-websocket-version", "sec-websocket-extensions", "sec-websocket-protocol",
})
_RESPONSE_DROP = frozenset({"set-cookie", "location", "date", "server"})
_LABEL = re.compile(r"[0-9a-f]{%d}" % tunnels_service.LABEL_LENGTH)
UPSTREAM_TIMEOUT = httpx.Timeout(30.0, read=None)
WS_SEND_TIMEOUT = 30.0
WS_POLICY_VIOLATION = 1008
WS_RECHECK_SECONDS = 15.0


# ── Host dispatch ─────────────────────────────────────────────────────

def tunnel_host_label(host: str | None, tunnel_domain: str) -> str | None:
    """For a ``Host`` header under ``tunnel_domain``: its tunnel label, or ``""`` when the
    host is under the domain but names no well-formed label. None for every other host."""
    if not host:
        return None
    name = host.strip().lower()
    if not name.endswith("]"):  # strip ``:port`` (IPv6 literals are never tunnel hosts)
        name = name.rsplit(":", 1)[0]
    name = name.rstrip(".")
    if name == tunnel_domain:
        return ""
    if not name.endswith(f".{tunnel_domain}"):
        return None
    label = name[: -len(tunnel_domain) - 1]
    return label if _LABEL.fullmatch(label) else ""


def host_label(conn: HTTPConnection, deps: Deps) -> str:
    label = tunnel_host_label(conn.headers.get("host"), deps.config.tunnel_domain)
    if not label:
        raise not_found("tunnel")
    return label


async def host_tunnel(deps: Deps, conn: HTTPConnection) -> Row:
    """The active tunnel named by the request's ``Host``; 404 otherwise."""
    tunnel = await tunnels_repo.get_active_tunnel_by_label(deps.db, host_label(conn, deps))
    if tunnel is None:
        raise not_found("tunnel")
    return tunnel


# ── Authority ─────────────────────────────────────────────────────────

async def _authenticate(deps: Deps, conn: HTTPConnection, tunnel: Row) -> Principal:
    """Bearer API key, else this tunnel's ``wh_tunnel`` cookie. Never ``wh_session``."""
    header = conn.headers.get("authorization")
    if header is not None:
        return await resolve_bearer(deps, header)
    cookie = conn.cookies.get(TUNNEL_COOKIE)
    if not cookie:
        raise unauthenticated()
    row = await tunnels_repo.resolve_session(deps.db, hash_token(cookie), tunnel["id"], now=deps.clock())
    if row is None:
        raise unauthenticated("tunnel session expired or invalid")
    return Principal(
        user_id=row["user_id"],
        username=row["username"],
        display_name=row["display_name"],
        is_admin=bool(row["is_admin"]),
        credential_kind="tunnel_session",
        actor_id=f"tunnel_session:{row['session_id']}",
    )


async def resolve_target(deps: Deps, conn: HTTPConnection) -> tuple[Row, Principal, str]:
    """(tunnel, principal, upstream base URL) for the owner of the Host's tunnel on a
    still-visible worker."""
    tunnel = await host_tunnel(deps, conn)
    principal = await _authenticate(deps, conn, tunnel)
    if tunnel["owner_user_id"] != principal.user_id:
        raise not_found("tunnel")
    worker: WorkerRecord | None = await workers_service.visible_worker(deps.db, principal, tunnel["worker_id"])
    row = await workers_repo.get_worker(deps.db, tunnel["worker_id"]) if worker is not None else None
    if row is None:
        raise not_found("tunnel")
    address = next((a for a in row["tailnet_addresses"] if ":" not in a), None)
    if address is None:
        raise ApiError(502, "UPSTREAM_UNAVAILABLE", "the worker has no Tailnet IPv4 address")
    return tunnel, principal, deps.tunnel_upstream(address, tunnel["remote_port"])


def _forbidden_origin() -> ApiError:
    return ApiError(403, "ORIGIN_NOT_ALLOWED", "browser mutations on a tunnel must come from its own origin")


def _origin_is(conn: HTTPConnection, origin: str) -> bool:
    sent = conn.headers.get("origin")
    return sent is not None and hmac.compare_digest(sent, origin)


def enforce_http_rule(request: Request, principal: Principal, tunnel_origin: str) -> None:
    if principal.credential_kind != "tunnel_session" or request.method in SAFE_METHODS:
        return
    if not _origin_is(request, tunnel_origin) or request.headers.get("sec-fetch-site") != "same-origin":
        raise _forbidden_origin()


def enforce_websocket_rule(websocket: WebSocket, principal: Principal, tunnel_origin: str) -> None:
    if principal.credential_kind != "tunnel_session":
        return
    site = websocket.headers.get("sec-fetch-site")
    if not _origin_is(websocket, tunnel_origin) or site not in (None, "same-origin"):
        raise _forbidden_origin()


def reject_reserved(conn: HTTPConnection) -> None:
    """``/__wh/`` belongs to the harness on every tunnel origin; never proxied."""
    if _raw_path(conn).startswith(RESERVED_PREFIX):
        raise not_found("path")


# ── Headers and URLs ──────────────────────────────────────────────────

def _connection_listed(headers: Iterable[tuple[str, str]]) -> set[str]:
    return {
        token.strip().lower()
        for name, value in headers
        if name.lower() == "connection"
        for token in value.split(",")
    }


def strip_harness_cookies(header: str) -> str:
    kept = [
        part.strip() for part in header.split(";")
        if part.strip() and part.split("=", 1)[0].strip() not in HARNESS_COOKIES
    ]
    return "; ".join(kept)


def upstream_request_headers(headers: Iterable[tuple[str, str]], *, websocket: bool = False) -> list[tuple[str, str]]:
    """Client headers minus hop-by-hop, Host, Authorization and the harness cookies."""
    items = list(headers)
    denied = HOP_BY_HOP | _REQUEST_DROP | _connection_listed(items)
    if websocket:
        denied |= _WEBSOCKET_DROP
    forwarded = [(name, value) for name, value in items if name.lower() not in denied]
    if not websocket:
        forwarded += [(name, value) for name, value in items if name.lower() == "content-length"]
    for name, value in items:
        if name.lower() == "cookie" and (kept := strip_harness_cookies(value)):
            forwarded.append(("cookie", kept))
    return forwarded


def rewrite_location(location: str, *, upstream: str) -> str:
    """An absolute URL on the upstream becomes the same path on the tunnel origin."""
    parts = urlsplit(location)
    base = urlsplit(upstream)
    if parts.scheme == base.scheme and parts.netloc == base.netloc:
        rest = parts.path or "/"
        return rest + (f"?{parts.query}" if parts.query else "") + (f"#{parts.fragment}" if parts.fragment else "")
    return location


def rewrite_set_cookie(header: str) -> str | None:
    """Drop ``Domain`` (host-only on the tunnel origin); None for a harness cookie."""
    parts = [part.strip() for part in header.split(";")]
    if parts[0].split("=", 1)[0].strip() in HARNESS_COOKIES:
        return None
    attributes = [
        attribute for attribute in parts[1:]
        if attribute and attribute.split("=", 1)[0].strip().lower() != "domain"
    ]
    return "; ".join([parts[0], *attributes])


def downstream_headers(response: httpx.Response, *, upstream: str) -> list[tuple[bytes, bytes]]:
    items = list(response.headers.multi_items())
    denied = HOP_BY_HOP | _RESPONSE_DROP | _connection_listed(items)
    out = [(name, value) for name, value in items if name.lower() not in denied]
    for name, value in items:
        lowered = name.lower()
        if lowered == "location":
            out.append((name, rewrite_location(value, upstream=upstream)))
        elif lowered == "set-cookie" and (cookie := rewrite_set_cookie(value)) is not None:
            out.append((name, cookie))
    return [(name.lower().encode("latin-1"), value.encode("latin-1")) for name, value in out]


def _raw_path(conn: HTTPConnection) -> str:
    """Raw (still percent-encoded) request path, always starting with ``/``."""
    raw = (conn.scope.get("raw_path") or conn.url.path.encode()).decode("latin-1")
    return raw if raw.startswith("/") else "/" + raw


def _target_url(base: str, conn: HTTPConnection) -> str:
    query = conn.scope.get("query_string", b"").decode("latin-1")
    return base + _raw_path(conn) + (f"?{query}" if query else "")


# ── HTTP ──────────────────────────────────────────────────────────────

def _has_body(request: Request) -> bool:
    return "content-length" in request.headers or "transfer-encoding" in request.headers


async def proxy_http(deps: Deps, request: Request) -> Response:
    tunnel, principal, base = await resolve_target(deps, request)
    reject_reserved(request)
    enforce_http_rule(request, principal, tunnels_service.tunnel_origin(deps, tunnel))
    url = _target_url(base, request)
    client = httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=UPSTREAM_TIMEOUT)
    outbound = client.build_request(
        request.method,
        url,
        headers=upstream_request_headers(request.headers.items()),
        content=request.stream() if _has_body(request) else None,
    )
    try:
        upstream = await client.send(outbound, stream=True)
    except httpx.HTTPError:
        await client.aclose()
        raise ApiError(502, "UPSTREAM_UNAVAILABLE", "the tunnel target did not answer") from None
    except BaseException:
        await client.aclose()
        raise

    async def body() -> AsyncIterator[bytes]:
        try:
            async for chunk in upstream.aiter_raw():
                yield chunk
        finally:
            await upstream.aclose()
            await client.aclose()

    response = StreamingResponse(body(), status_code=upstream.status_code)
    response.raw_headers = downstream_headers(upstream, upstream=base)
    return response


# ── WebSocket ─────────────────────────────────────────────────────────

def _close_code(code: int | None) -> int:
    """Codes that may be sent in a close frame (1005/1006/1015 are reserved for reporting)."""
    return 1000 if code is None or code in (1005, 1006, 1015) else code


async def _client_to_upstream(websocket: WebSocket, upstream: ClientConnection) -> None:
    while True:
        message = await websocket.receive()
        if message["type"] == "websocket.disconnect":
            await upstream.close(_close_code(message.get("code")))
            return
        data = message.get("bytes")
        await asyncio.wait_for(upstream.send(data if data is not None else message.get("text", "")), WS_SEND_TIMEOUT)


async def _upstream_to_client(websocket: WebSocket, upstream: ClientConnection) -> None:
    try:
        async for message in upstream:
            send = websocket.send_text if isinstance(message, str) else websocket.send_bytes
            await asyncio.wait_for(send(message), WS_SEND_TIMEOUT)
    except ConnectionClosed:
        pass
    await websocket.close(_close_code(upstream.close_code), upstream.close_reason or None)


async def _until_revoked(deps: Deps, principal: Principal, tunnel_id: str) -> None:
    """Return once the tunnel is closed or the credential no longer authenticates."""
    while True:
        await asyncio.sleep(WS_RECHECK_SECONDS)
        tunnel = await tunnels_repo.get_active_tunnel(deps.db, tunnel_id)
        if tunnel is None or tunnel["owner_user_id"] != principal.user_id:
            return
        if not await credential_valid(deps, principal):
            return


async def proxy_websocket(deps: Deps, websocket: WebSocket) -> None:
    try:
        tunnel, principal, base = await resolve_target(deps, websocket)
        reject_reserved(websocket)
        enforce_websocket_rule(websocket, principal, tunnels_service.tunnel_origin(deps, tunnel))
        url = "ws" + _target_url(base, websocket).removeprefix("http")
    except ApiError:
        await websocket.close(WS_POLICY_VIOLATION)  # before accept: the handshake is refused (403)
        return
    protocols = [p.strip() for p in websocket.headers.get("sec-websocket-protocol", "").split(",") if p.strip()]
    try:
        upstream = await connect(
            url,
            additional_headers=upstream_request_headers(websocket.headers.items(), websocket=True),
            subprotocols=protocols or None,  # type: ignore[arg-type]
            user_agent_header=None,
            proxy=None,
            compression=None,
            open_timeout=10,
            max_size=None,
        )
    except (OSError, TimeoutError, InvalidHandshake, InvalidURI):
        await websocket.close(1011)  # handshake refused: the upstream is unreachable
        return
    revoked = False
    async with upstream:
        await websocket.accept(subprotocol=upstream.subprotocol)
        watchdog = asyncio.create_task(_until_revoked(deps, principal, tunnel["id"]))
        tasks = [
            asyncio.create_task(_client_to_upstream(websocket, upstream)),
            asyncio.create_task(_upstream_to_client(websocket, upstream)),
            watchdog,
        ]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            revoked = watchdog.done() and not watchdog.cancelled() and watchdog.exception() is None
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with suppress(asyncio.CancelledError, ConnectionClosed, RuntimeError, OSError, TimeoutError):
                    await task
    with suppress(RuntimeError):
        await websocket.close(WS_POLICY_VIOLATION if revoked else 1000)
