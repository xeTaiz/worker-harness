"""Marimo notebooks: one CPU job plus one tunnel per row (``notebooks``)."""

from __future__ import annotations

from ..database import Conn, Row, Transaction


async def insert_notebook(
    tx: Transaction,
    *,
    notebook_id: str,
    owner_user_id: str,
    worker_id: str,
    job_id: str | None,
    tunnel_id: str,
    cwd: str,
    notebook_path: str | None,
    url_token: str,
    now: float,
) -> None:
    await tx.execute(
        """INSERT INTO notebooks (id, owner_user_id, worker_id, job_id, tunnel_id, cwd,
                                  notebook_path, url_token, state, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'starting', ?)""",
        (notebook_id, owner_user_id, worker_id, job_id, tunnel_id, cwd, notebook_path, url_token, now),
    )


async def get_owned_notebook(conn: Conn, notebook_id: str, owner_user_id: str) -> Row | None:
    return await conn.fetchone(
        "SELECT * FROM notebooks WHERE id=? AND owner_user_id=?", (notebook_id, owner_user_id)
    )


async def list_owned_notebooks(conn: Conn, owner_user_id: str) -> list[Row]:
    return await conn.fetchall(
        "SELECT * FROM notebooks WHERE owner_user_id=? ORDER BY created_at, id", (owner_user_id,)
    )


async def set_job(conn: Conn, notebook_id: str, job_id: str) -> None:
    await conn.execute("UPDATE notebooks SET job_id=? WHERE id=?", (job_id, notebook_id))


async def set_state(conn: Conn, notebook_id: str, state: str, *, now: float) -> None:
    """Record a state; terminal states (``stopped``/``failed``) also set ``stopped_at`` once."""
    terminal = state in ("stopped", "failed")
    await conn.execute(
        "UPDATE notebooks SET state=?, stopped_at=COALESCE(stopped_at, ?) WHERE id=?",
        (state, now if terminal else None, notebook_id),
    )


async def delete_notebook(conn: Conn, notebook_id: str) -> None:
    await conn.execute("DELETE FROM notebooks WHERE id=?", (notebook_id,))
