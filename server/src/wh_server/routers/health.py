"""Unauthenticated liveness probe: ``GET /api/v1/health``."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from ..deps import Deps, get_deps

router = APIRouter(prefix="/api/v1", tags=["health"])


@router.get("/health")
async def health(deps: Deps = Depends(get_deps)) -> dict[str, str]:
    await deps.db.fetchone("SELECT 1")
    return {"status": "ok"}
