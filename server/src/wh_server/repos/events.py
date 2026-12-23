"""Per-user event log (CONTRACTS §4.6). Writers append inside their own transaction."""

from __future__ import annotations

import json
from typing import Any

from ..database import Conn, Row

EVENT_TYPES = frozenset({
    "job_started", "job_finished", "job_failed", "job_stopped", "job_lost",
    "job_preempting",
    "worker_ready", "worker_degraded", "lease_failed", "lease_ended",
    "checkpoint_requested",
})



async def append_event(
    conn: Conn,
    *,
    user_id: str,
    type: str,
    now: float,
    worker_id: str | None = None,
    job_id: str | None = None,
    lease_id: str | None = None,
    recipient: str | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    if type not in EVENT_TYPES:
        raise ValueError(f"unknown event type {type!r}")
    await conn.execute(
        """INSERT INTO events (user_id, recipient, type, worker_id, job_id, lease_id, details, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
        (user_id, recipient, type, worker_id, job_id, lease_id, json.dumps(details or {}), now),
    )


async def list_events(
    conn: Conn, *, user_id: str, after: int, recipient: str | None, limit: int = 500
) -> list[Row]:
    """Caller's events after a sequence; with a recipient, untargeted events are included too."""
    if recipient is None:
        return await conn.fetchall(
            "SELECT * FROM events WHERE user_id=? AND sequence>? ORDER BY sequence LIMIT ?",
            (user_id, after, limit),
        )
    return await conn.fetchall(
        """SELECT * FROM events WHERE user_id=? AND sequence>? AND (recipient IS NULL OR recipient=?)
           ORDER BY sequence LIMIT ?""",
        (user_id, after, recipient, limit),
    )
