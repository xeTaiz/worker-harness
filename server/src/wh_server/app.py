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
"""

from __future__ import annotations

from fastapi import APIRouter, FastAPI
from fastapi.staticfiles import StaticFiles

from .deps import Deps
from .errors import install_error_handlers
from .routers import admin_users, auth, enroll, health
from .routers import events as events_router
from .routers import leases as leases_router
from .routers import admin_groups, admin_storages, install, registration, setup, workers
from .routers import board, jobs, queue, usage
from .routers import notebooks, ssh, worker_updates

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


def create_control_app(deps: Deps) -> FastAPI:
    """Control API; also serves ``WH_WEB_DIR`` at ``/`` (and thus ``/admin/``) when it exists."""
    app = _build("Worker Harness control API", deps, CONTROL_ROUTERS)
    web_dir = deps.config.web_dir
    if web_dir is not None and web_dir.is_dir():
        app.mount("/", StaticFiles(directory=web_dir, html=True), name="web")
    return app


def create_registration_app(deps: Deps) -> FastAPI:
    """Worker registration listener (Tailnet-only)."""
    return _build("Worker Harness registration", deps, REGISTRATION_ROUTERS)
