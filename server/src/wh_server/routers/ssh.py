"""SSH access to workers and the public relay map (CONTRACTS §4.3); logic in ``services/ssh_access.py``."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..errors import not_found
from ..services import ssh_access

router = APIRouter(tags=["ssh"])

@router.post("/api/v1/workers/{worker_id}/ssh")
async def open_ssh_access(
    worker_id: str,
    payload: ssh_access.SshAccessRequest,
    principal: Principal = Depends(require_user),
    deps: Deps = Depends(get_deps),
) -> ssh_access.SshAccessView:
    return await ssh_access.open_access(deps, principal, worker_id, payload.client_key)

# Public: tailcat fetches it on workers and clients without credentials.
@router.get(ssh_access.DERPMAP_PATH)
async def get_derp_map(deps: Deps = Depends(get_deps)) -> dict[str, Any]:
    derp_map = ssh_access.derp_map(deps.config)
    if derp_map is None:
        raise not_found("relay map")
    return derp_map
