"""Admin storages and write verification (CONTRACTS §4.2, §7)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal, require_admin_web
from ..deps import Deps, get_deps
from ..repos import storages as storages_repo
from ..services import storages as storages_service
from ..views import STORAGE_NAME_PATTERN, StorageView

router = APIRouter(prefix="/api/v1/admin/storages", tags=["admin"])

class StorageCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(pattern=STORAGE_NAME_PATTERN)
    description: str = Field(default="", max_length=1000)

@router.get("", response_model=list[StorageView])
async def list_storages(
    _admin: Principal = Depends(require_admin_web), deps: Deps = Depends(get_deps)
) -> list[StorageView]:
    return [StorageView.of(row) for row in await storages_repo.list_storages(deps.db)]

@router.post("", status_code=201, response_model=StorageView)
async def create_storage(
    payload: StorageCreateRequest,
    _admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> StorageView:
    return await storages_service.create_storage(
        deps.db, name=payload.name, description=payload.description, now=deps.clock()
    )

@router.post("/{storage_id}/verify")
async def verify_storage(
    storage_id: str,
    _admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await storages_service.verify_storage(deps, storage_id)
