"""User-owned HTTP/WebSocket tunnels to a worker port (``tunnels``) and the browser
credentials of their isolated origins (``tunnel_tickets``, ``tunnel_sessions``).

Tickets and session cookies are stored only as sha256 hashes.
"""

from __future__ import annotations

from ..database import Conn, Row, Transaction


async def insert_tunnel(
    tx: Transaction,
    *,
    tunnel_id: str,
    label: str,
    owner_user_id: str,
    worker_id: str,
    name: str,
    remote_port: int,
    now: float,
) -> None:
    await tx.execute(
        """INSERT INTO tunnels (id, label, owner_user_id, worker_id, name, remote_port, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (tunnel_id, label, owner_user_id, worker_id, name, remote_port, now),
    )


async def label_taken(conn: Conn, label: str) -> bool:
    return await conn.fetchone("SELECT 1 FROM tunnels WHERE label=?", (label,)) is not None


async def get_active_tunnel(conn: Conn, tunnel_id: str) -> Row | None:
    return await conn.fetchone(
        "SELECT * FROM tunnels WHERE id=? AND state='active'", (tunnel_id,)
    )


async def get_active_tunnel_by_label(conn: Conn, label: str) -> Row | None:
    return await conn.fetchone(
        "SELECT * FROM tunnels WHERE label=? AND state='active'", (label,)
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
    """Close an active tunnel and revoke its tickets and cookies; False when it was not active."""
    changed = await conn.execute(
        "UPDATE tunnels SET state='closed', closed_at=? WHERE id=? AND state='active'",
        (now, tunnel_id),
    )
    await conn.execute("DELETE FROM tunnel_tickets WHERE tunnel_id=?", (tunnel_id,))
    await conn.execute("DELETE FROM tunnel_sessions WHERE tunnel_id=?", (tunnel_id,))
    return changed > 0


# ── Tickets (one-time, short-lived) ───────────────────────────────────

async def insert_ticket(
    conn: Conn, *, token_hash: str, tunnel_id: str, user_id: str, now: float, expires_at: float
) -> None:
    await conn.execute(
        """INSERT INTO tunnel_tickets (token_hash, tunnel_id, user_id, created_at, expires_at)
           VALUES (?, ?, ?, ?, ?)""",
        (token_hash, tunnel_id, user_id, now, expires_at),
    )
    await conn.execute("DELETE FROM tunnel_tickets WHERE expires_at <= ?", (now,))


async def consume_ticket(tx: Transaction, token_hash: str, *, now: float) -> Row | None:
    """Delete the ticket and return it if it was still unexpired (a ticket works once)."""
    row = await tx.fetchone("SELECT * FROM tunnel_tickets WHERE token_hash=?", (token_hash,))
    if row is None:
        return None
    await tx.execute("DELETE FROM tunnel_tickets WHERE token_hash=?", (token_hash,))
    return row if row["expires_at"] > now else None


# ── Tunnel sessions (``wh_tunnel`` cookie) ────────────────────────────

async def insert_session(
    conn: Conn,
    *,
    session_id: str,
    token_hash: str,
    tunnel_id: str,
    user_id: str,
    now: float,
    expires_at: float,
) -> None:
    await conn.execute(
        """INSERT INTO tunnel_sessions (id, token_hash, tunnel_id, user_id, created_at, expires_at)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (session_id, token_hash, tunnel_id, user_id, now, expires_at),
    )
    await conn.execute("DELETE FROM tunnel_sessions WHERE expires_at <= ?", (now,))


async def resolve_session(conn: Conn, token_hash: str, tunnel_id: str, *, now: float) -> Row | None:
    """The live cookie session for exactly this tunnel, with its enabled user's columns."""
    return await conn.fetchone(
        """SELECT s.id AS session_id, u.id AS user_id, u.username, u.display_name, u.is_admin
           FROM tunnel_sessions AS s JOIN users AS u ON u.id = s.user_id
           WHERE s.token_hash=? AND s.tunnel_id=? AND s.expires_at > ? AND u.disabled=0""",
        (token_hash, tunnel_id, now),
    )
