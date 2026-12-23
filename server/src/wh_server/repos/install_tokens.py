"""One-time worker install tokens (only the token hash is stored)."""

from __future__ import annotations

import json
from typing import Any

from ..database import Conn, Row, Transaction

TOKEN_COLUMNS = "id, kind, group_id, created_by, lease_spec, worker_id, pool, created_at, expires_at, redeemed_at"

def _token(row: Row) -> Row:
    row["lease_spec"] = None if row["lease_spec"] is None else json.loads(row["lease_spec"])
    row["pool"] = bool(row.get("pool", 0))
    return row

async def insert_token(
    tx: Transaction,
    *,
    token_id: str,
    token_hash: str,
    kind: str,
    group_id: str,
    created_by: str,
    lease_spec: dict[str, Any] | None,
    now: float,
    expires_at: float,
    pool: bool = False,
) -> None:
    await tx.execute(
        """INSERT INTO install_tokens (id, token_hash, kind, group_id, created_by, lease_spec,
               pool, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            token_id,
            token_hash,
            kind,
            group_id,
            created_by,
            None if lease_spec is None else json.dumps(lease_spec),
            1 if pool else 0,
            now,
            expires_at,
        ),
    )


async def get_redeemable(conn: Conn, token_hash: str, *, now: float) -> Row | None:
    """An unused, unexpired token (read only; does not consume)."""
    row = await conn.fetchone(
        f"""SELECT {TOKEN_COLUMNS} FROM install_tokens
            WHERE token_hash=? AND redeemed_at IS NULL AND expires_at > ?""",
        (token_hash, now),
    )
    return _token(row) if row else None

async def consume(tx: Transaction, token_hash: str, *, now: float) -> Row | None:
    """Mark an unused, unexpired token redeemed; return it, or None when not redeemable."""
    changed = await tx.execute(
        """UPDATE install_tokens SET redeemed_at=?
           WHERE token_hash=? AND redeemed_at IS NULL AND expires_at > ?""",
        (now, token_hash, now),
    )
    if not changed:
        return None
    row = await tx.fetchone(
        f"SELECT {TOKEN_COLUMNS} FROM install_tokens WHERE token_hash=?", (token_hash,)
    )
    return _token(row) if row else None

async def set_worker(tx: Transaction, token_id: str, worker_id: str) -> None:
    await tx.execute("UPDATE install_tokens SET worker_id=? WHERE id=?", (worker_id, token_id))
