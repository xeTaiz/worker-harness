"""Per-worker queue bookkeeping: revisions, reorder previews, committed changes and their impacts."""

from __future__ import annotations

import json

from ..database import Conn, Row, Transaction
from . import workers as workers_repo

async def get_worker_row(conn: Conn, worker_id: str) -> Row | None:
    return await workers_repo.get_worker(conn, worker_id)

async def list_board_workers(conn: Conn) -> list[Row]:
    """Workers of ``shared``/``named`` groups with their group, for the public board."""
    return await conn.fetchall(
        """SELECT w.id, w.name, w.kind, w.group_id, g.name AS group_name, g.kind AS group_kind
           FROM workers AS w JOIN worker_groups AS g ON g.id = w.group_id
           WHERE w.kind = 'shared' AND g.kind IN ('shared', 'named')
           ORDER BY g.name, w.name, w.id"""
    )

async def get_revision(conn: Conn, worker_id: str) -> int:
    row = await conn.fetchone("SELECT queue_revision FROM workers WHERE id=?", (worker_id,))
    return int(row["queue_revision"]) if row else 0

async def bump_revision(tx: Transaction, worker_id: str) -> None:
    await tx.execute("UPDATE workers SET queue_revision = queue_revision + 1 WHERE id=?", (worker_id,))

# ── Previews ──────────────────────────────────────────────────────────

async def insert_preview(tx: Transaction, row: Row) -> None:
    values = {**row, "impacts": json.dumps(row["impacts"])}
    columns = ", ".join(values)
    await tx.execute(
        f"INSERT INTO queue_previews ({columns}) VALUES ({','.join('?' for _ in values)})",
        tuple(values.values()),
    )

async def get_preview(conn: Conn, preview_id: str) -> Row | None:
    row = await conn.fetchone("SELECT * FROM queue_previews WHERE id=?", (preview_id,))
    if row is not None:
        row["impacts"] = json.loads(row["impacts"])
    return row

async def mark_preview_committed(tx: Transaction, preview_id: str, *, now: float) -> bool:
    return bool(await tx.execute(
        "UPDATE queue_previews SET committed_at=? WHERE id=? AND committed_at IS NULL", (now, preview_id)
    ))

async def delete_expired_previews(conn: Conn, *, now: float) -> int:
    return await conn.execute(
        "DELETE FROM queue_previews WHERE committed_at IS NULL AND expires_at < ?", (now,)
    )

# ── Committed changes ─────────────────────────────────────────────────

async def insert_change(tx: Transaction, row: Row, impacts: list[tuple[str, float]]) -> None:
    columns = ", ".join(row)
    await tx.execute(
        f"INSERT INTO queue_changes ({columns}) VALUES ({','.join('?' for _ in row)})", tuple(row.values())
    )
    await tx.executemany(
        "INSERT INTO queue_change_impacts (change_id, job_id, delay_seconds) VALUES (?, ?, ?)",
        [(row["id"], job_id, delay) for job_id, delay in impacts],
    )

async def list_changes(conn: Conn, *, worker_ids: list[str], limit: int) -> list[Row]:
    """Changes on the given workers, newest first, with actor username and job name."""
    if not worker_ids:
        return []
    marks = ",".join("?" for _ in worker_ids)
    return await conn.fetchall(
        f"""SELECT c.*, u.username AS actor_username, j.name AS job_name
            FROM queue_changes AS c
            LEFT JOIN users AS u ON u.id = c.actor_user_id
            LEFT JOIN jobs AS j ON j.id = c.job_id
            WHERE c.worker_id IN ({marks}) ORDER BY c.created_at DESC, c.id LIMIT ?""",
        (*worker_ids, limit),
    )

async def list_impacts(conn: Conn, change_ids: list[str]) -> list[Row]:
    if not change_ids:
        return []
    marks = ",".join("?" for _ in change_ids)
    return await conn.fetchall(
        f"""SELECT i.change_id, i.job_id, i.delay_seconds, j.owner_user_id, u.username AS owner_username
            FROM queue_change_impacts AS i
            JOIN jobs AS j ON j.id = i.job_id JOIN users AS u ON u.id = j.owner_user_id
            WHERE i.change_id IN ({marks}) ORDER BY i.change_id, i.job_id""",
        tuple(change_ids),
    )
