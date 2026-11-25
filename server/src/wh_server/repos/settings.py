"""The singleton ``settings`` row."""

from __future__ import annotations

from ..database import Conn, Row, Transaction


async def get_settings(conn: Conn) -> Row:
    row = await conn.fetchone(
        "SELECT bootstrap_user_id, shared_group_id, bootstrapped_at FROM settings WHERE id=1"
    )
    assert row is not None, "migration 0001 inserts the settings row"
    return row


async def mark_bootstrapped(
    tx: Transaction, *, user_id: str, shared_group_id: str, now: float
) -> bool:
    """Record the bootstrap exactly once; False if it already happened."""
    return bool(
        await tx.execute(
            """UPDATE settings SET bootstrap_user_id=?, shared_group_id=?, bootstrapped_at=?
               WHERE id=1 AND bootstrap_user_id IS NULL""",
            (user_id, shared_group_id, now),
        )
    )
