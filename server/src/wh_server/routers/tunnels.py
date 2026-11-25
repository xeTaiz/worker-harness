"""Tunnels and their reverse proxy (CONTRACTS §4.7); rules in ``services/proxy.py``."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Request, Response, WebSocket
from pydantic import BaseModel, ConfigDict, Field

from ..auth.principal import Principal, require_user
from ..deps import Deps, get_deps
from ..services import proxy
from ..services import tunnels as tunnels_service

router = APIRouter(prefix="/api/v1/tunnels", tags=["tunnels"])

PROXY_METHODS = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"]


class TunnelCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    worker_id: str = Field(min_length=1, max_length=64)
    remote_port: int = Field(ge=1, le=65535)
    name: str = Field(min_length=1, max_length=200)


@router.post("", status_code=201)
async def create_tunnel(
    body: TunnelCreate, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> dict[str, Any]:
    return await tunnels_service.create_tunnel(
        deps, principal, worker_id=body.worker_id, remote_port=body.remote_port, name=body.name
    )


@router.get("")
async def list_tunnels(
    principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> list[dict[str, Any]]:
    return await tunnels_service.list_tunnels(deps, principal)


@router.delete("/{tunnel_id}", status_code=204)
async def delete_tunnel(
    tunnel_id: str, principal: Principal = Depends(require_user), deps: Deps = Depends(get_deps)
) -> Response:
    await tunnels_service.close_tunnel(deps, principal, tunnel_id)
    return Response(status_code=204)


@router.api_route("/{tunnel_id}/proxy", methods=PROXY_METHODS, include_in_schema=False)
@router.api_route("/{tunnel_id}/proxy/{path:path}", methods=PROXY_METHODS, include_in_schema=False)
async def proxy_http(tunnel_id: str, request: Request, deps: Deps = Depends(get_deps)) -> Response:
    return await proxy.proxy_http(deps, request, tunnel_id)


@router.websocket("/{tunnel_id}/proxy")
@router.websocket("/{tunnel_id}/proxy/{path:path}")
async def proxy_websocket(websocket: WebSocket, tunnel_id: str) -> None:
    await proxy.proxy_websocket(websocket.app.state.deps, websocket, tunnel_id)
