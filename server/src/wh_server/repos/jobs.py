"""Jobs (``jobs`` table): inserts, lookups, guarded state transitions, GPU allocation."""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

from ..database import Conn, Row, Transaction

ACTIVE_STATES = ("starting", "running", "stopping")
TERMINAL_STATES = ("finished", "failed", "stopped")

# ``worker_gpus`` resolves the target UUIDs of a job to indices; jobs without targets do not need it.
_SELECT = """SELECT j.*, u.username AS owner_username, w.status AS worker_status,
                    w.last_heartbeat AS worker_last_heartbeat, p.state AS worker_update,
                    CASE WHEN j.target_gpu_uuids IS NOT NULL THEN w.gpus END AS worker_gpus
             FROM jobs AS j JOIN users AS u ON u.id = j.owner_user_id
             LEFT JOIN workers AS w ON w.id = j.worker_id
             LEFT JOIN worker_updates AS p
                    ON p.worker_id = j.worker_id AND p.state IN ('waiting', 'installing')"""

_JSON_JOB_COLUMNS = ("gpu_indices", "storages", "target_gpu_uuids")

def _decode(row: Row) -> Row:
    row["gpu_indices"] = json.loads(row["gpu_indices"])
    if row["target_gpu_uuids"] is not None:
        row["target_gpu_uuids"] = json.loads(row["target_gpu_uuids"])
        row["worker_gpus"] = json.loads(row["worker_gpus"] or "[]")
    if "storages" in row and isinstance(row["storages"], str):
        row["storages"] = json.loads(row["storages"])
    if "preemptible" in row:
        row["preemptible"] = bool(row["preemptible"])
    return row

def _encode(fields: dict[str, Any]) -> dict[str, Any]:
    return {
        key: json.dumps(value) if key in _JSON_JOB_COLUMNS and value is not None else value
        for key, value in fields.items()
    }

def _marks(values: Iterable[Any]) -> str:
    return ",".join("?" for _ in values)

async def insert_job(tx: Transaction, fields: dict[str, Any]) -> None:
    values = _encode(fields)
    columns = ", ".join(values)
    await tx.execute(
        f"INSERT INTO jobs ({columns}) VALUES ({_marks(values)})", tuple(values.values())
    )

async def get_job(conn: Conn, job_id: str) -> Row | None:
    row = await conn.fetchone(f"{_SELECT} WHERE j.id=?", (job_id,))
    return _decode(row) if row else None

async def ids_with_prefix(conn: Conn, prefix: str, *, owner_user_id: str | None, limit: int) -> list[str]:
    """Ids starting with ``prefix`` (lowercase hex and dashes), sorted; ``owner_user_id=None`` searches all."""
    owned = "" if owner_user_id is None else "AND owner_user_id=?"
    owner = () if owner_user_id is None else (owner_user_id,)
    # "g" sorts after every character of an id, so the range is exactly the prefix and uses the primary key.
    rows = await conn.fetchall(
        f"SELECT id FROM jobs WHERE id>=? AND id<? {owned} ORDER BY id LIMIT ?",
        (prefix, prefix + "g", *owner, limit),
    )
    return [row["id"] for row in rows]


async def get_by_submission_key(conn: Conn, owner_user_id: str, submission_key: str) -> Row | None:
    row = await conn.fetchone(
        f"{_SELECT} WHERE j.owner_user_id=? AND j.submission_key=?", (owner_user_id, submission_key)
    )
    return _decode(row) if row else None

async def list_jobs(
    conn: Conn,
    *,
    owner_user_id: str | None,
    worker_id: str | None,
    state: str | None,
    limit: int,
) -> list[Row]:
    """Newest first; ``owner_user_id=None`` lists every owner's jobs."""
    clauses, params = [], []
    for column, value in (("j.owner_user_id", owner_user_id), ("j.worker_id", worker_id), ("j.state", state)):
        if value is not None:
            clauses.append(f"{column}=?")
            params.append(value)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    rows = await conn.fetchall(
        f"{_SELECT} {where} ORDER BY j.created_at DESC, j.id LIMIT ?", (*params, limit)
    )
    return [_decode(row) for row in rows]

async def list_worker_jobs(conn: Conn, worker_id: str, states: Iterable[str]) -> list[Row]:
    """Jobs of one worker in the given states; queued ones in FIFO order, others by start."""
    states = tuple(states)
    rows = await conn.fetchall(
        f"""{_SELECT} WHERE j.worker_id=? AND j.state IN ({_marks(states)})
            ORDER BY j.queue_position IS NULL, j.queue_position, j.started_at, j.created_at, j.id""",
        (worker_id, *states),
    )
    return [_decode(row) for row in rows]

async def count_active_jobs(conn: Conn, worker_id: str) -> int:
    row = await conn.fetchone(
        f"SELECT COUNT(*) AS n FROM jobs WHERE worker_id=? AND state IN ({_marks(ACTIVE_STATES)})",
        (worker_id, *ACTIVE_STATES),
    )
    return int(row["n"]) if row else 0

async def list_jobs_in_states(conn: Conn, states: Iterable[str]) -> list[Row]:
    states = tuple(states)
    rows = await conn.fetchall(
        f"{_SELECT} WHERE j.state IN ({_marks(states)}) ORDER BY j.created_at, j.id", states
    )
    return [_decode(row) for row in rows]

async def workers_with_queued_jobs(conn: Conn) -> list[str]:
    rows = await conn.fetchall(
        """SELECT DISTINCT worker_id FROM jobs
           WHERE state IN ('queued', 'waiting_for_worker') AND worker_id IS NOT NULL"""
    )
    return [row["worker_id"] for row in rows]

async def allocated_gpus(conn: Conn, worker_id: str) -> dict[int, str]:
    """GPU index → id of the active job holding it on this worker."""
    rows = await conn.fetchall(
        f"""SELECT id, gpu_indices FROM jobs
            WHERE worker_id=? AND state IN ({_marks(ACTIVE_STATES)}) AND gpu_count > 0""",
        (worker_id, *ACTIVE_STATES),
    )
    return {index: row["id"] for row in rows for index in json.loads(row["gpu_indices"])}

async def queue_tail_position(conn: Conn, worker_id: str) -> int:
    row = await conn.fetchone(
        "SELECT COALESCE(MAX(queue_position), 0) AS tail FROM jobs WHERE worker_id=? AND state='queued'",
        (worker_id,),
    )
    return int(row["tail"]) if row else 0

async def transition(
    conn: Conn, job_id: str, *, from_states: Iterable[str], fields: dict[str, Any]
) -> bool:
    """Update ``fields`` only while the job is in one of ``from_states``; True if it was."""
    from_states = tuple(from_states)
    values = _encode(fields)
    assignments = ", ".join(f"{column}=?" for column in values)
    changed = await conn.execute(
        f"UPDATE jobs SET {assignments} WHERE id=? AND state IN ({_marks(from_states)})",
        (*values.values(), job_id, *from_states),
    )
    return bool(changed)

async def update_job(conn: Conn, job_id: str, fields: dict[str, Any]) -> None:
    values = _encode(fields)
    assignments = ", ".join(f"{column}=?" for column in values)
    await conn.execute(f"UPDATE jobs SET {assignments} WHERE id=?", (*values.values(), job_id))

async def set_queue_positions(tx: Transaction, worker_id: str, ordered_job_ids: list[str]) -> None:
    """Renumber the queued jobs 1..n in the given order (two passes keep the slot index unique)."""
    await tx.execute(
        "UPDATE jobs SET queue_position = -queue_position WHERE worker_id=? AND state='queued'",
        (worker_id,),
    )
    await tx.executemany(
        "UPDATE jobs SET queue_position=? WHERE id=? AND worker_id=? AND state='queued'",
        [(position, job_id, worker_id) for position, job_id in enumerate(ordered_job_ids, start=1)],
    )

async def list_started_jobs(conn: Conn) -> list[Row]:
    """Every job that ever started, with owner and worker names, for usage accounting."""
    return await conn.fetchall(
        """SELECT j.owner_user_id, u.username AS owner_username, j.worker_id,
                  COALESCE(w.name, j.worker_name) AS worker_name, w.group_id,
                  j.gpu_count, j.state, j.started_at, j.finished_at
           FROM jobs AS j JOIN users AS u ON u.id = j.owner_user_id
           LEFT JOIN workers AS w ON w.id = j.worker_id
           WHERE j.started_at IS NOT NULL"""
    )
