"""Marimo notebooks (CONTRACTS §4.7); lifecycle in ``services/notebooks.py``."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Response

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..services import notebooks as notebooks_service

router = APIRouter(prefix="/api/v1/notebooks", tags=["notebooks"])


@router.post("", status_code=201)
async def create_notebook(
    body: notebooks_service.NotebookCreate,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await notebooks_service.create_notebook(deps, principal, body)


@router.get("")
async def list_notebooks(
    principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> list[dict[str, Any]]:
    return await notebooks_service.list_notebooks(deps, principal)


@router.get("/{notebook_id}")
async def get_notebook(
    notebook_id: str, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await notebooks_service.get_notebook(deps, principal, notebook_id)


@router.delete("/{notebook_id}", status_code=204)
async def delete_notebook(
    notebook_id: str, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> Response:
    await notebooks_service.delete_notebook(deps, principal, notebook_id)
    return Response(status_code=204)
