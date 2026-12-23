"""Tunnel lifecycle, TunnelView and browser tickets (CONTRACTS §4.7).

A tunnel names one port on a worker the owner can see. It is served on its own
origin ``<scheme>://<label>.<WH_TUNNEL_DOMAIN>[:port]`` (``label`` = first 12 hex
of the id), so a tunnelled app never shares an origin with the control UI or with
another tunnel; ``services/proxy.py`` serves those hosts. Only the owner sees or
uses a tunnel.

Browsers authenticate on the tunnel origin with a ticket: the owner asks the
control API for ``POST /tunnels/{id}/ticket`` (one-time, 60 s, stored hashed) and
opens ``<origin>/__wh/auth?ticket=…``, which swaps it for the host-only
``wh_tunnel`` cookie (12 h, stored hashed, bound to this tunnel and user).
Closing the tunnel, disabling the user or a password change revokes them.
"""

from __future__ import annotations

import uuid
from typing import Any

from ..auth.credentials import hash_token, new_secret
from ..auth.principal import Principal
from ..database import Conn, Row, Transaction
from ..deps import Deps
from ..errors import ApiError, not_found
from ..repos import tunnels as tunnels_repo
from ..services import workers as workers_service

LABEL_LENGTH = 12
TICKET_TTL_SECONDS = 60
TUNNEL_SESSION_TTL_SECONDS = 12 * 60 * 60
AUTH_PATH = "/__wh/auth"


def label_of(tunnel_id: str) -> str:
    return tunnel_id.replace("-", "")[:LABEL_LENGTH]


def tunnel_origin(deps: Deps, row: Row) -> str:
    return deps.config.tunnel_origin(row["label"])


def tunnel_view(deps: Deps, row: Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "worker_id": row["worker_id"],
        "remote_port": row["remote_port"],
        "name": row["name"],
        "origin": tunnel_origin(deps, row),
        "created_at": row["created_at"],
    }


async def insert_tunnel(
    tx: Transaction, *, owner_user_id: str, worker_id: str, name: str, remote_port: int, now: float
) -> Row:
    tunnel_id = str(uuid.uuid4())
    while await tunnels_repo.label_taken(tx, label_of(tunnel_id)):  # 48-bit labels: practically never
        tunnel_id = str(uuid.uuid4())
    await tunnels_repo.insert_tunnel(
        tx,
        tunnel_id=tunnel_id,
        label=label_of(tunnel_id),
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
    worker = await workers_service.visible_worker(deps.db, principal, worker_id)
    if worker is None:
        raise not_found("worker")
    if worker.kind == "pool":
        raise ApiError(409, "POOL_UNSUPPORTED", "tunnels are not supported on pool workers")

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
    async with deps.db.transaction() as tx:
        await owned_tunnel(tx, principal, tunnel_id)
        if not await tunnels_repo.close_tunnel(tx, tunnel_id, now=deps.clock()):
            raise not_found("tunnel")


async def issue_ticket(deps: Deps, principal: Principal, tunnel_id: str) -> dict[str, Any]:
    """``{url, expires_at}``: a one-time browser login URL on the tunnel's origin."""
    ticket = new_secret()
    now = deps.clock()
    expires_at = now + TICKET_TTL_SECONDS
    async with deps.db.transaction() as tx:
        row = await owned_tunnel(tx, principal, tunnel_id)
        await tunnels_repo.insert_ticket(
            tx, token_hash=hash_token(ticket), tunnel_id=tunnel_id, user_id=principal.user_id,
            now=now, expires_at=expires_at,
        )
    return {"url": f"{tunnel_origin(deps, row)}{AUTH_PATH}?ticket={ticket}", "expires_at": expires_at}


async def redeem_ticket(deps: Deps, tunnel: Row, ticket: str) -> tuple[str, float] | None:
    """Swap a ticket for a ``wh_tunnel`` cookie value of this tunnel; None if the ticket is
    unknown, used, expired, for another tunnel, or its user no longer owns the tunnel."""
    now = deps.clock()
    async with deps.db.transaction() as tx:
        row = await tunnels_repo.consume_ticket(tx, hash_token(ticket), now=now)
        if row is None or row["tunnel_id"] != tunnel["id"] or row["user_id"] != tunnel["owner_user_id"]:
            return None
        token = new_secret()
        expires_at = now + TUNNEL_SESSION_TTL_SECONDS
        await tunnels_repo.insert_session(
            tx, session_id=str(uuid.uuid4()), token_hash=hash_token(token), tunnel_id=tunnel["id"],
            user_id=row["user_id"], now=now, expires_at=expires_at,
        )
    return token, expires_at
