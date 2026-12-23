"""Workers, the caller's storages and personal install tokens (CONTRACTS §4.3)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..errors import not_found
from ..repos import storages as storages_repo
from ..services import install
from ..services import workers as workers_service
from ..views import StorageView

router = APIRouter(prefix="/api/v1", tags=["workers"])

@router.get("/workers")
async def list_workers(
    principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> list[dict[str, Any]]:
    return await workers_service.list_worker_views(deps.db, principal)

@router.post("/workers/personal/install-tokens", response_model=install.InstallTokenView)
async def create_personal_install_token(
    payload: install.PersonalInstallTokenCreate,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> install.InstallTokenView:
    return await install.create_personal_token(deps, principal, payload)

class PoolToggleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool


@router.get("/workers/{worker_id}")
async def get_worker(
    worker_id: str, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    view = await workers_service.get_worker_view(deps.db, principal, worker_id)
    if view is None:
        raise not_found("worker")
    return view


@router.patch("/workers/{worker_id}/pool")
async def patch_worker_pool(
    worker_id: str,
    payload: PoolToggleRequest,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await workers_service.set_pool_enabled(deps, principal, worker_id, payload.enabled)


@router.get("/storages", response_model=list[StorageView])
async def list_storages(
    principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> list[StorageView]:
    rows = (
        await storages_repo.list_storages(deps.db)
        if principal.is_admin
        else await storages_repo.list_user_storages(deps.db, principal.user_id)
    )
    return [StorageView.of(row) for row in rows]
