"""Compute usage (CONTRACTS §4.4): GPU seconds and CPU job seconds per user and per worker."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..services import usage as usage_service

router = APIRouter(prefix="/api/v1", tags=["usage"])

@router.get("/usage")
async def usage(
    principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> dict[str, list[dict[str, Any]]]:
    return await usage_service.usage(deps, principal)
