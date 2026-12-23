"""FastAPI application factories for the two listeners.

Extending: a server slice adds one module under ``wh_server/routers/`` that
defines ``router = APIRouter(prefix="/api/v1/…")`` with handlers taking
``deps: Deps = Depends(get_deps)`` and an auth dependency from
``wh_server.auth.principal`` (``require_user``, ``require_web_user``,
``require_admin_web``), then adds one entry to ``CONTROL_ROUTERS`` (control
API, port ``WH_API_PORT``) or ``REGISTRATION_ROUTERS`` (worker registration,
port ``WH_REGISTRATION_PORT``) below. Data access goes through
``wh_server/repos/<aggregate>.py``; multi-step logic through
``wh_server/services/<area>.py``; outbound effects through ``deps.tailnet``,
``deps.transport`` and ``deps.headscale``.

The control listener dispatches by ``Host`` (CONTRACTS §4.7): hosts under
``WH_TUNNEL_DOMAIN`` reach only the tunnel-origin app (ticket exchange and the
reverse proxy, ``routers/tunnel_origin.py``), every other host the control app.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, FastAPI
from fastapi.staticfiles import StaticFiles
from starlette.types import ASGIApp, Receive, Scope, Send

from .deps import Deps
from .errors import install_error_handlers
from .routers import admin_users, auth, enroll, health
from .routers import events as events_router
from .routers import leases as leases_router
from .routers import admin_groups, admin_storages, install, registration, setup, workers
from .routers import board, jobs, queue, usage
from .routers import notebooks, ssh, tunnel_origin, tunnels, worker_updates
from .services.proxy import tunnel_host_label

CONTROL_ROUTERS: tuple[APIRouter, ...] = (
    health.router,
    auth.router,
    enroll.router,
    admin_users.router,
    leases_router.router,
    events_router.router,
    workers.router,
    ssh.router,
    worker_updates.router,
    admin_groups.router,
    admin_storages.router,
    install.router,
    setup.router,
    jobs.router,
    queue.router,
    usage.router,
    board.router,
    tunnels.router,
    notebooks.router,
)

REGISTRATION_ROUTERS: tuple[APIRouter, ...] = (registration.router,)


def _build(title: str, deps: Deps, routers: tuple[APIRouter, ...]) -> FastAPI:
    app = FastAPI(title=title, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.deps = deps
    install_error_handlers(app)
    for router in routers:
        app.include_router(router)
    return app


class TunnelHostDispatch:
    """ASGI front of the control listener: tunnel hosts → ``tunnel``, all else → ``control``.

    Exposes the control app's attributes (``state``, ``dependency_overrides``, …) so it
    stands in for it everywhere.
    """

    def __init__(self, control: FastAPI, tunnel: FastAPI, tunnel_domain: str) -> None:
        self.control = control
        self.tunnel = tunnel
        self.tunnel_domain = tunnel_domain

    def __getattr__(self, name: str) -> Any:
        return getattr(self.control, name)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        target: ASGIApp = self.control
        if scope["type"] in ("http", "websocket"):
            host = next((v.decode("latin-1") for k, v in scope["headers"] if k == b"host"), None)
            if tunnel_host_label(host, self.tunnel_domain) is not None:
                target = self.tunnel
        await target(scope, receive, send)


def create_control_app(deps: Deps) -> TunnelHostDispatch:
    """Control API; also serves ``WH_WEB_DIR`` at ``/`` (and thus ``/admin/``) when it exists.
    Requests for tunnel hosts go to the tunnel-origin app instead."""
    app = _build("Worker Harness control API", deps, CONTROL_ROUTERS)
    web_dir = deps.config.web_dir
    if web_dir is not None and web_dir.is_dir():
        app.mount("/", StaticFiles(directory=web_dir, html=True), name="web")
    tunnel = _build("Worker Harness tunnel origins", deps, (tunnel_origin.router,))
    return TunnelHostDispatch(app, tunnel, deps.config.tunnel_domain)


def create_registration_app(deps: Deps) -> FastAPI:
    """Worker registration listener (Tailnet-only)."""
    return _build("Worker Harness registration", deps, REGISTRATION_ROUTERS)
