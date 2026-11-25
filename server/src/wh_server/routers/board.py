"""Public job board (CONTRACTS §4.4, stage 1: no auth): redacted queues of shared/named workers."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends

from ..deps import Deps, get_deps
from ..services import queue as queue_service

router = APIRouter(prefix="/api/v1", tags=["board"])

@router.get("/board")
async def board(deps: Deps = Depends(get_deps)) -> list[dict[str, Any]]:
    return await queue_service.public_board(deps)
