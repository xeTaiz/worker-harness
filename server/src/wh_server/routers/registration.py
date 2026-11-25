"""Worker registration listener (CONTRACTS §5); mounted only on ``WH_REGISTRATION_PORT``."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from ..deps import Deps, get_deps
from ..services import registration
from ..services.registration import RegisterResponse, WorkerReport

router = APIRouter(tags=["registration"])

def _bearer(request: Request) -> str | None:
    header = request.headers.get("authorization")
    if header is None:
        return None
    scheme, _, token = header.partition(" ")
    return token.strip() or None if scheme.lower() == "bearer" else None

@router.post("/register", response_model=RegisterResponse)
async def register(
    report: WorkerReport, request: Request, deps: Deps = Depends(get_deps)
) -> RegisterResponse:
    # No proxy sits in front of this listener: the socket peer is the Tailnet address.
    peer_ip = request.client.host if request.client else ""
    if not peer_ip:
        raise registration.unknown_node("peer address unavailable")
    return await registration.register(deps, peer_ip=peer_ip, report=report, lease_token=_bearer(request))
