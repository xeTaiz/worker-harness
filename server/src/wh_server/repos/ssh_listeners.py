"""Tailcat SSH listeners that may run on a worker (``ssh_listeners``)."""

from __future__ import annotations

from ..database import Conn, Row, Transaction

async def upsert_listener(
    tx: Transaction,
    *,
    new_id: str,
    user_id: str,
    worker_id: str,
    client_key: str,
    actor_id: str,
    now: float,
) -> str:
    """Record a use by ``actor_id``; the id of the existing listener, else ``new_id``."""
    await tx.execute(
        """INSERT INTO ssh_listeners (id, user_id, worker_id, client_key, actor_id, created_at, last_used_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT (worker_id, user_id, client_key) DO UPDATE SET
               actor_id = excluded.actor_id, last_used_at = excluded.last_used_at""",
        (new_id, user_id, worker_id, client_key, actor_id, now, now),
    )
    row = await tx.fetchone(
        "SELECT id FROM ssh_listeners WHERE worker_id=? AND user_id=? AND client_key=?",
        (worker_id, user_id, client_key),
    )
    assert row is not None
    return row["id"]

async def get_listener(conn: Conn, listener_id: str) -> Row | None:
    return await conn.fetchone("SELECT * FROM ssh_listeners WHERE id=?", (listener_id,))

async def list_on_reachable_workers(conn: Conn) -> list[Row]:
    return await conn.fetchall(
        """SELECT l.* FROM ssh_listeners AS l JOIN workers AS w ON w.id = l.worker_id
           WHERE w.status != 'offline' ORDER BY l.created_at, l.id"""
    )

async def delete_listener(conn: Conn, listener_id: str) -> None:
    await conn.execute("DELETE FROM ssh_listeners WHERE id=?", (listener_id,))
