"""Per-worker queue boards and audited reordering (CONTRACTS §4.4)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..services import queue as queue_service

router = APIRouter(prefix="/api/v1", tags=["queue"])

class PreviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_id: str = Field(min_length=1, max_length=64)
    to_position: int = Field(ge=1)

class CommitRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    preview_id: str = Field(min_length=1, max_length=64)

@router.get("/workers/{worker_id}/queue")
async def get_queue(
    worker_id: str, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await queue_service.get_board(deps, principal, worker_id)

@router.post("/workers/{worker_id}/queue/preview")
async def preview(
    worker_id: str,
    req: PreviewRequest,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await queue_service.preview_move(
        deps, principal, worker_id, job_id=req.job_id, to_position=req.to_position
    )

@router.post("/workers/{worker_id}/queue/commit")
async def commit(
    worker_id: str,
    req: CommitRequest,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await queue_service.commit_move(deps, principal, worker_id, req.preview_id)

@router.get("/queue/changes")
async def changes(
    worker_id: str | None = None,
    limit: int = Query(default=100, ge=1, le=1000),
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> list[dict[str, Any]]:
    return await queue_service.list_changes(deps, principal, worker_id=worker_id, limit=limit)
