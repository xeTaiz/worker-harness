"""Image updates of workers (CONTRACTS §4.3): admin requests and the public first-update script."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends
from fastapi.responses import PlainTextResponse

from ..auth.principal import Principal, require_admin_web
from ..deps import Deps, get_deps
from ..services import install, worker_updates
from ..services import workers as workers_service

router = APIRouter(tags=["worker-updates"])

UPDATE_SCRIPT = Path("worker/install/worker-update.sh")

async def _view(deps: Deps, admin: Principal, worker_id: str) -> dict[str, Any]:
    view = await workers_service.get_worker_view(deps.db, admin, worker_id)
    assert view is not None
    return view

@router.post("/api/v1/workers/update")
async def update_all_workers(
    admin: Principal = Depends(require_admin_web), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await worker_updates.request_all(deps, admin)

@router.post("/api/v1/workers/{worker_id}/update")
async def update_worker(
    worker_id: str,
    payload: worker_updates.UpdateRequest | None = None,
    admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    await worker_updates.request_update(deps, admin, worker_id, force=payload is not None and payload.force)
    return await _view(deps, admin, worker_id)

@router.delete("/api/v1/workers/{worker_id}/update")
async def cancel_worker_update(
    worker_id: str, admin: Principal = Depends(require_admin_web), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    await worker_updates.cancel_update(deps, worker_id)
    return await _view(deps, admin, worker_id)

# Public: the script holds no secrets; ``curl -fsSL <WH_PUBLIC_URL>/worker-update.sh | bash``.
@router.get("/worker-update.sh")
async def first_update_script(deps: Deps = Depends(get_deps)) -> PlainTextResponse:
    return PlainTextResponse(
        install.asset(deps, UPDATE_SCRIPT), media_type="text/x-shellscript", headers={"Cache-Control": "no-store"}
    )
