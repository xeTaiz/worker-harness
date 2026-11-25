"""Owner-only HTTP/WebSocket reverse proxy for tunnels (CONTRACTS §4.7, ARCHITECTURE §12).

``/api/v1/tunnels/{id}/proxy/<path>?<query>`` → ``<upstream>/<path>?<query>`` where
``<upstream>`` is ``deps.tunnel_upstream(address, remote_port)``. ``address`` is the
worker's Tailnet IPv4 (userspace tailscaled forwards it to the worker's
``127.0.0.1:<port>``; IPv6 would land on ``::1``, so MagicDNS names are not used);
tests inject a loopback server.

Authority: the tunnel's owner, with a bearer API key or the web-session cookie,
and the worker must still be visible to them. Everything else is 404.

Browser mutation rule (cookie-authenticated, method not GET/HEAD/OPTIONS):
``Origin == WH_WEB_ORIGIN`` *and* ``Sec-Fetch-Site: same-origin``. The proxied app
(e.g. the marimo frontend) cannot send the harness ``X-CSRF-Token``, so the
proxy accepts the browser's own same-origin proof instead; cross-site and
same-site-but-other-origin requests are rejected (403 ``ORIGIN_NOT_ALLOWED``).
Cookie WebSockets need ``Origin == WH_WEB_ORIGIN`` (and ``Sec-Fetch-Site``, when
sent, ``same-origin``). Bearer requests carry no ambient authority and are not
checked.

Header hygiene: hop-by-hop headers (and those named in ``Connection``) are
dropped both ways; ``Authorization`` and the harness ``wh_session`` cookie never
reach the upstream (other cookies do, so apps keep their own sessions). Upstream
``Set-Cookie`` may not set ``wh_session``; its ``Path`` is re-rooted under the
tunnel prefix and ``Domain`` removed. Absolute-path and upstream-origin
``Location`` headers are re-rooted under the tunnel prefix.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import suppress
from urllib.parse import urlsplit

import httpx
from fastapi import Request, WebSocket
from starlette.requests import HTTPConnection
from starlette.responses import Response, StreamingResponse
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidURI

from ..auth.principal import SAFE_METHODS, SESSION_COOKIE, Principal, authenticate, origin_matches
from ..deps import Deps
from ..errors import ApiError, not_found
from ..ports import WorkerRecord
from ..repos import tunnels as tunnels_repo
from ..repos import workers as workers_repo
from . import tunnels as tunnels_service
from . import workers as workers_service

HOP_BY_HOP = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "proxy-connection",
    "te", "trailer", "transfer-encoding", "upgrade",
})
_REQUEST_DROP = frozenset({"host", "authorization", "cookie", "content-length"})
_WEBSOCKET_DROP = frozenset({
    "sec-websocket-key", "sec-websocket-version", "sec-websocket-extensions", "sec-websocket-protocol",
})
_RESPONSE_DROP = frozenset({"set-cookie", "location", "date", "server"})
UPSTREAM_TIMEOUT = httpx.Timeout(30.0, read=None)
WS_SEND_TIMEOUT = 30.0
WS_POLICY_VIOLATION = 1008


# ── Authority ─────────────────────────────────────────────────────────

async def resolve_target(deps: Deps, conn: HTTPConnection, tunnel_id: str) -> tuple[Principal, str]:
    """(principal, upstream base URL) of the caller's own tunnel on a still-visible worker."""
    principal = await authenticate(conn, deps)
    tunnel = await tunnels_repo.get_active_tunnel(deps.db, tunnel_id)
    if tunnel is None or tunnel["owner_user_id"] != principal.user_id:
        raise not_found("tunnel")
    worker: WorkerRecord | None = await workers_service.visible_worker(deps.db, principal, tunnel["worker_id"])
    row = await workers_repo.get_worker(deps.db, tunnel["worker_id"]) if worker is not None else None
    if row is None:
        raise not_found("tunnel")
    address = next((a for a in row["tailnet_addresses"] if ":" not in a), None)
    if address is None:
        raise ApiError(502, "UPSTREAM_UNAVAILABLE", "the worker has no Tailnet IPv4 address")
    return principal, deps.tunnel_upstream(address, tunnel["remote_port"])


def _forbidden_origin() -> ApiError:
    return ApiError(403, "ORIGIN_NOT_ALLOWED", "proxied browser mutations must be same-origin")


def enforce_http_rule(request: Request, principal: Principal, web_origin: str) -> None:
    if principal.credential_kind != "web_session" or request.method in SAFE_METHODS:
        return
    if not origin_matches(request, web_origin) or request.headers.get("sec-fetch-site") != "same-origin":
        raise _forbidden_origin()


def enforce_websocket_rule(websocket: WebSocket, principal: Principal, web_origin: str) -> None:
    if principal.credential_kind != "web_session":
        return
    site = websocket.headers.get("sec-fetch-site")
    if not origin_matches(websocket, web_origin) or site not in (None, "same-origin"):
        raise _forbidden_origin()


# ── Headers and URLs ──────────────────────────────────────────────────

def _connection_listed(headers: Iterable[tuple[str, str]]) -> set[str]:
    return {
        token.strip().lower()
        for name, value in headers
        if name.lower() == "connection"
        for token in value.split(",")
    }


def strip_harness_cookie(header: str) -> str:
    kept = [
        part.strip() for part in header.split(";")
        if part.strip() and part.split("=", 1)[0].strip() != SESSION_COOKIE
    ]
    return "; ".join(kept)


def upstream_request_headers(headers: Iterable[tuple[str, str]], *, websocket: bool = False) -> list[tuple[str, str]]:
    """Client headers minus hop-by-hop, Host, Authorization and the harness cookie."""
    items = list(headers)
    denied = HOP_BY_HOP | _REQUEST_DROP | _connection_listed(items)
    if websocket:
        denied |= _WEBSOCKET_DROP
    forwarded = [(name, value) for name, value in items if name.lower() not in denied]
    if not websocket:
        forwarded += [(name, value) for name, value in items if name.lower() == "content-length"]
    for name, value in items:
        if name.lower() == "cookie" and (kept := strip_harness_cookie(value)):
            forwarded.append(("cookie", kept))
    return forwarded


def rewrite_location(location: str, *, upstream: str, prefix: str) -> str:
    if location.startswith("/") and not location.startswith("//"):
        return prefix + location
    parts = urlsplit(location)
    base = urlsplit(upstream)
    if parts.scheme == base.scheme and parts.netloc == base.netloc:
        rest = parts.path or "/"
        return prefix + rest + (f"?{parts.query}" if parts.query else "") + (f"#{parts.fragment}" if parts.fragment else "")
    return location


def rewrite_set_cookie(header: str, *, prefix: str) -> str | None:
    """Re-root the cookie path under the tunnel and drop Domain; None for the harness cookie."""
    parts = [part.strip() for part in header.split(";")]
    if parts[0].split("=", 1)[0].strip() == SESSION_COOKIE:
        return None
    attributes: list[str] = []
    has_path = False
    for attribute in parts[1:]:
        key = attribute.split("=", 1)[0].strip().lower()
        if key == "domain" or not attribute:
            continue
        if key == "path":
            has_path = True
            value = attribute.split("=", 1)[1].strip() if "=" in attribute else "/"
            attribute = f"Path={prefix}{value if value.startswith('/') else '/'}"
        attributes.append(attribute)
    if not has_path:
        attributes.append(f"Path={prefix}/")
    return "; ".join([parts[0], *attributes])


def downstream_headers(response: httpx.Response, *, upstream: str, prefix: str) -> list[tuple[bytes, bytes]]:
    items = list(response.headers.multi_items())
    denied = HOP_BY_HOP | _RESPONSE_DROP | _connection_listed(items)
    out = [(name, value) for name, value in items if name.lower() not in denied]
    for name, value in items:
        lowered = name.lower()
        if lowered == "location":
            out.append((name, rewrite_location(value, upstream=upstream, prefix=prefix)))
        elif lowered == "set-cookie" and (cookie := rewrite_set_cookie(value, prefix=prefix)) is not None:
            out.append((name, cookie))
    return [(name.lower().encode("latin-1"), value.encode("latin-1")) for name, value in out]


def upstream_path(conn: HTTPConnection, prefix: str) -> str:
    """Raw (still percent-encoded) path after the tunnel prefix, always starting with ``/``."""
    raw = (conn.scope.get("raw_path") or conn.url.path.encode()).decode("latin-1")
    if not raw.startswith(prefix):
        raise not_found("tunnel")  # e.g. a percent-encoded tunnel id; never guess the split
    rest = raw[len(prefix):]
    return rest if rest.startswith("/") else "/" + rest


def _target_url(base: str, conn: HTTPConnection, prefix: str) -> str:
    query = conn.scope.get("query_string", b"").decode("latin-1")
    return base + upstream_path(conn, prefix) + (f"?{query}" if query else "")


# ── HTTP ──────────────────────────────────────────────────────────────

def _has_body(request: Request) -> bool:
    return "content-length" in request.headers or "transfer-encoding" in request.headers


async def proxy_http(deps: Deps, request: Request, tunnel_id: str) -> Response:
    principal, base = await resolve_target(deps, request, tunnel_id)
    enforce_http_rule(request, principal, deps.config.web_origin)
    prefix = tunnels_service.proxy_path(tunnel_id)
    url = _target_url(base, request, prefix)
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
    response.raw_headers = downstream_headers(upstream, upstream=base, prefix=prefix)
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


async def proxy_websocket(deps: Deps, websocket: WebSocket, tunnel_id: str) -> None:
    prefix = tunnels_service.proxy_path(tunnel_id)
    try:
        principal, base = await resolve_target(deps, websocket, tunnel_id)
        enforce_websocket_rule(websocket, principal, deps.config.web_origin)
        url = "ws" + _target_url(base, websocket, prefix).removeprefix("http")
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
    async with upstream:
        await websocket.accept(subprotocol=upstream.subprotocol)
        tasks = [
            asyncio.create_task(_client_to_upstream(websocket, upstream)),
            asyncio.create_task(_upstream_to_client(websocket, upstream)),
        ]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with suppress(asyncio.CancelledError, ConnectionClosed, RuntimeError, OSError, TimeoutError):
                    await task
    with suppress(RuntimeError):
        await websocket.close()
