"""Job board (CONTRACTS §4.4): per-GPU timeline projection, optionally authenticated."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends

from ..auth.principal import Principal, optional_user
from ..deps import Deps, get_deps
from ..services import queue as queue_service

router = APIRouter(prefix="/api/v1", tags=["board"])

@router.get("/board")
async def board(
    principal: Principal | None = Depends(optional_user), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await queue_service.job_board(deps, principal)
