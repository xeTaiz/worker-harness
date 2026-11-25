"""One-time enrollment invites (only the code hash is stored)."""

from __future__ import annotations

from ..database import Row, Transaction


async def insert_invite(
    tx: Transaction,
    *,
    invite_id: str,
    code_hash: str,
    created_by: str,
    user_id: str,
    now: float,
    expires_at: float,
) -> None:
    await tx.execute(
        """INSERT INTO invites (id, code_hash, created_by, user_id, created_at, expires_at)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (invite_id, code_hash, created_by, user_id, now, expires_at),
    )


async def consume_invite(tx: Transaction, code_hash: str, *, now: float) -> Row | None:
    """Mark an unused, unexpired invite used; return it, or None when not redeemable."""
    changed = await tx.execute(
        "UPDATE invites SET used_at=? WHERE code_hash=? AND used_at IS NULL AND expires_at > ?",
        (now, code_hash, now),
    )
    if not changed:
        return None
    return await tx.fetchone(
        "SELECT id, user_id, created_by, expires_at, used_at FROM invites WHERE code_hash=?",
        (code_hash,),
    )

