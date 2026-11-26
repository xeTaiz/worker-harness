"""Routes served on tunnel origins ``<label>.<WH_TUNNEL_DOMAIN>`` (CONTRACTS §4.7).

The control app forwards requests for those hosts here (``app.TunnelHostDispatch``);
none of the control API or the web UI is reachable on a tunnel origin.

* ``GET /__wh/auth?ticket=`` swaps a one-time ticket for the host-only ``wh_tunnel``
  cookie and redirects to ``/``.
* Everything else (HTTP and WebSocket) is the owner-only reverse proxy
  (``services/proxy.py``).
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request, Response, WebSocket
from starlette.responses import RedirectResponse

from ..deps import Deps, get_deps
from ..errors import ApiError
from ..services import proxy
from ..services import tunnels as tunnels_service

router = APIRouter(tags=["tunnel-origin"])

PROXY_METHODS = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"]


@router.get(tunnels_service.AUTH_PATH, include_in_schema=False)
async def exchange_ticket(request: Request, ticket: str = "", deps: Deps = Depends(get_deps)) -> Response:
    tunnel = await proxy.host_tunnel(deps, request)
    redeemed = await tunnels_service.redeem_ticket(deps, tunnel, ticket) if ticket else None
    if redeemed is None:
        raise ApiError(401, "INVALID_TICKET", "the tunnel ticket is unknown, used or expired")
    token, _ = redeemed
    response = RedirectResponse("/", status_code=303)
    response.set_cookie(
        proxy.TUNNEL_COOKIE,
        token,
        max_age=tunnels_service.TUNNEL_SESSION_TTL_SECONDS,
        path="/",
        httponly=True,
        samesite="lax",
        secure=tunnels_service.tunnel_origin(deps, tunnel).startswith("https://"),
    )
    response.headers["Cache-Control"] = "no-store"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


@router.api_route("/{path:path}", methods=PROXY_METHODS, include_in_schema=False)
async def proxy_http(request: Request, deps: Deps = Depends(get_deps)) -> Response:
    return await proxy.proxy_http(deps, request)


@router.websocket("/{path:path}")
async def proxy_websocket(websocket: WebSocket) -> None:
    await proxy.proxy_websocket(websocket.app.state.deps, websocket)
