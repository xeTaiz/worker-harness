"""User-owned HTTP/WebSocket tunnels to a worker port (``tunnels``)."""

from __future__ import annotations

from ..database import Conn, Row, Transaction


async def insert_tunnel(
    tx: Transaction,
    *,
    tunnel_id: str,
    owner_user_id: str,
    worker_id: str,
    name: str,
    remote_port: int,
    now: float,
) -> None:
    await tx.execute(
        """INSERT INTO tunnels (id, owner_user_id, worker_id, name, remote_port, created_at)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (tunnel_id, owner_user_id, worker_id, name, remote_port, now),
    )


async def get_active_tunnel(conn: Conn, tunnel_id: str) -> Row | None:
    return await conn.fetchone(
        "SELECT * FROM tunnels WHERE id=? AND state='active'", (tunnel_id,)
    )


async def list_active_tunnels(conn: Conn, owner_user_id: str) -> list[Row]:
    return await conn.fetchall(
        """SELECT * FROM tunnels WHERE owner_user_id=? AND state='active'
           ORDER BY created_at, id""",
        (owner_user_id,),
    )


async def active_ports_on_worker(conn: Conn, worker_id: str) -> set[int]:
    """Remote ports of every active tunnel to a worker (any owner)."""
    rows = await conn.fetchall(
        "SELECT remote_port FROM tunnels WHERE worker_id=? AND state='active'", (worker_id,)
    )
    return {row["remote_port"] for row in rows}


async def close_tunnel(conn: Conn, tunnel_id: str, *, now: float) -> bool:
    """Close an active tunnel; False when it was not active."""
    changed = await conn.execute(
        "UPDATE tunnels SET state='closed', closed_at=? WHERE id=? AND state='active'",
        (now, tunnel_id),
    )
    return changed > 0
