"""Image updates (``worker_updates``): the latest one of each worker."""

from __future__ import annotations

from typing import Any

from ..database import Conn, Row, Transaction

# While an update is in one of these states, no job of the worker starts.
HOLD_STATES = ("waiting", "installing")

async def get_update(conn: Conn, worker_id: str) -> Row | None:
    row = await conn.fetchone(
        """SELECT p.*, u.username AS requested_by_username
           FROM worker_updates AS p LEFT JOIN users AS u ON u.id = p.requested_by
           WHERE p.worker_id=?""",
        (worker_id,),
    )
    if row is not None:
        row["force"] = bool(row["force"])
    return row

async def hold_state(conn: Conn, worker_id: str) -> str | None:
    """``waiting`` or ``installing`` while an update keeps the worker's jobs queued, else None."""
    row = await conn.fetchone(
        "SELECT state FROM worker_updates WHERE worker_id=? AND state IN (?, ?)", (worker_id, *HOLD_STATES)
    )
    return row["state"] if row else None

async def replace_update(
    tx: Transaction, *, worker_id: str, update_id: str, force: bool, requested_by: str, now: float
) -> None:
    await tx.execute("DELETE FROM worker_updates WHERE worker_id=?", (worker_id,))
    await tx.execute(
        """INSERT INTO worker_updates (worker_id, id, state, force, requested_by, requested_at)
           VALUES (?, ?, 'waiting', ?, ?, ?)""",
        (worker_id, update_id, int(force), requested_by, now),
    )

async def set_fields(conn: Conn, worker_id: str, fields: dict[str, Any]) -> None:
    assignments = ", ".join(f"{column}=?" for column in fields)
    await conn.execute(
        f"UPDATE worker_updates SET {assignments} WHERE worker_id=?", (*fields.values(), worker_id)
    )

async def fail_overdue(conn: Conn, *, before: float, message: str, now: float) -> int:
    """Updates confirmed before ``before``, or sent before it and never confirmed."""
    return await conn.execute(
        """UPDATE worker_updates SET state='failed', message=?, finished_at=?
           WHERE state='installing' AND COALESCE(started_at, sent_at) < ?""",
        (message, now, before),
    )
