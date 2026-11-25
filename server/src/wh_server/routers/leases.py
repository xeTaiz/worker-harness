"""Leases for ephemeral workers (CONTRACTS §4.5)."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Response

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..services import leases as leases_service
from ..services.leases import LeaseCreate, LeaseObservation

router = APIRouter(prefix="/api/v1/leases", tags=["leases"])


@router.post("", status_code=201)
async def create_lease(
    body: LeaseCreate,
    response: Response,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    grant, created = await leases_service.create_lease(deps, principal, body)
    if not created:
        response.status_code = 200
    return grant


@router.get("")
async def list_leases(
    principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> list[dict[str, Any]]:
    return await leases_service.list_leases(deps, principal)


@router.get("/{lease_id}")
async def get_lease(
    lease_id: str, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await leases_service.get_lease(deps, principal, lease_id)


@router.patch("/{lease_id}")
async def observe_lease(
    lease_id: str,
    body: LeaseObservation,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> dict[str, Any]:
    return await leases_service.observe_lease(deps, principal, lease_id, body)
