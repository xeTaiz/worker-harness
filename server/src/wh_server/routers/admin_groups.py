"""Admin worker groups and their install tokens (CONTRACTS §4.2)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel, ConfigDict

from ..auth.principal import Principal, require_admin_web
from ..deps import Deps, get_deps
from ..services import groups as groups_service
from ..services import install

router = APIRouter(prefix="/api/v1/admin/groups", tags=["admin"])

class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")

class GroupCreateRequest(_Strict):
    name: str

class MembersRequest(_Strict):
    user_ids: list[str]

class StoragesRequest(_Strict):
    storage_ids: list[str]

@router.get("")
async def list_groups(
    _admin: Principal = Depends(require_admin_web), deps: Deps = Depends(get_deps)
) -> list[dict[str, Any]]:
    return await groups_service.list_group_views(deps.db)

@router.post("", status_code=201)
async def create_group(
    payload: GroupCreateRequest,
    _admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await groups_service.create_named_group(
        deps.db, deps.headscale, name=payload.name, now=deps.clock()
    )

@router.put("/{group_id}/members")
async def set_members(
    group_id: str,
    payload: MembersRequest,
    _admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await groups_service.set_members(deps.db, group_id, payload.user_ids)

@router.put("/{group_id}/storages")
async def set_storages(
    group_id: str,
    payload: StoragesRequest,
    _admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await groups_service.set_storages(deps.db, group_id, payload.storage_ids)

@router.post("/{group_id}/install-tokens", response_model=install.InstallTokenView)
async def create_install_token(
    group_id: str,
    payload: install.GroupInstallTokenCreate | None = None,
    admin: Principal = Depends(require_admin_web),
    deps: Deps = Depends(get_deps),
) -> install.InstallTokenView:
    return await install.create_group_token(
        deps, admin, group_id, payload or install.GroupInstallTokenCreate()
    )
