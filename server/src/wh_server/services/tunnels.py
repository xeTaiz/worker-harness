"""Tunnel lifecycle and TunnelView (CONTRACTS §4.7).

A tunnel names one port on a worker the owner can see; the orchestrator
reverse-proxies ``/api/v1/tunnels/{id}/proxy/…`` to it over the Tailnet
(``services/proxy.py``). Only the owner sees or uses a tunnel.
"""

from __future__ import annotations

import uuid
from typing import Any

from ..auth.principal import Principal
from ..database import Conn, Row, Transaction
from ..deps import Deps
from ..errors import not_found
from ..repos import tunnels as tunnels_repo
from ..services import workers as workers_service

PROXY_PREFIX = "/api/v1/tunnels"


def proxy_path(tunnel_id: str) -> str:
    """Public path prefix of a tunnel's proxy (no trailing slash)."""
    return f"{PROXY_PREFIX}/{tunnel_id}/proxy"


def tunnel_view(deps: Deps, row: Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "worker_id": row["worker_id"],
        "remote_port": row["remote_port"],
        "name": row["name"],
        "proxy_url": f"{deps.config.public_url}{proxy_path(row['id'])}/",
        "created_at": row["created_at"],
    }


async def insert_tunnel(
    tx: Transaction, *, owner_user_id: str, worker_id: str, name: str, remote_port: int, now: float
) -> Row:
    tunnel_id = str(uuid.uuid4())
    await tunnels_repo.insert_tunnel(
        tx,
        tunnel_id=tunnel_id,
        owner_user_id=owner_user_id,
        worker_id=worker_id,
        name=name,
        remote_port=remote_port,
        now=now,
    )
    row = await tunnels_repo.get_active_tunnel(tx, tunnel_id)
    assert row is not None
    return row


async def create_tunnel(
    deps: Deps, principal: Principal, *, worker_id: str, remote_port: int, name: str
) -> dict[str, Any]:
    if await workers_service.visible_worker(deps.db, principal, worker_id) is None:
        raise not_found("worker")
    async with deps.db.transaction() as tx:
        row = await insert_tunnel(
            tx,
            owner_user_id=principal.user_id,
            worker_id=worker_id,
            name=name,
            remote_port=remote_port,
            now=deps.clock(),
        )
    return tunnel_view(deps, row)


async def owned_tunnel(conn: Conn, principal: Principal, tunnel_id: str) -> Row:
    """The caller's active tunnel, else 404 (never reveals other users' tunnels)."""
    row = await tunnels_repo.get_active_tunnel(conn, tunnel_id)
    if row is None or row["owner_user_id"] != principal.user_id:
        raise not_found("tunnel")
    return row


async def list_tunnels(deps: Deps, principal: Principal) -> list[dict[str, Any]]:
    rows = await tunnels_repo.list_active_tunnels(deps.db, principal.user_id)
    return [tunnel_view(deps, row) for row in rows]


async def close_tunnel(deps: Deps, principal: Principal, tunnel_id: str) -> None:
    await owned_tunnel(deps.db, principal, tunnel_id)
    if not await tunnels_repo.close_tunnel(deps.db, tunnel_id, now=deps.clock()):
        raise not_found("tunnel")
