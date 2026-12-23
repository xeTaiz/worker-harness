"""One-time client setup tokens (only the token hash is stored)."""

from __future__ import annotations

from ..database import Conn, Row, Transaction

TOKEN_COLUMNS = "id, user_id, label, worker, pool, created_at, expires_at, redeemed_at"

async def insert_token(
    tx: Transaction,
    *,
    token_id: str,
    token_hash: str,
    user_id: str,
    label: str | None,
    worker: str,
    now: float,
    expires_at: float,
    pool: bool = False,
) -> None:
    await tx.execute(
        """INSERT INTO setup_tokens (id, token_hash, user_id, label, worker, pool, created_at, expires_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (token_id, token_hash, user_id, label, worker, 1 if pool else 0, now, expires_at),
    )


async def get_redeemable(conn: Conn, token_hash: str, *, now: float) -> Row | None:
    """An unused, unexpired token (read only; does not consume)."""
    return await conn.fetchone(
        f"""SELECT {TOKEN_COLUMNS} FROM setup_tokens
            WHERE token_hash=? AND redeemed_at IS NULL AND expires_at > ?""",
        (token_hash, now),
    )

async def consume(tx: Transaction, token_hash: str, *, now: float) -> Row | None:
    """Mark an unused, unexpired token redeemed; return it, or None when not redeemable."""
    changed = await tx.execute(
        """UPDATE setup_tokens SET redeemed_at=?
           WHERE token_hash=? AND redeemed_at IS NULL AND expires_at > ?""",
        (now, token_hash, now),
    )
    if not changed:
        return None
    return await tx.fetchone(f"SELECT {TOKEN_COLUMNS} FROM setup_tokens WHERE token_hash=?", (token_hash,))
