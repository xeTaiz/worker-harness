"""Leases (ephemeral workers) and the reserved worker row each lease owns."""

from __future__ import annotations

from ..database import Conn, Row, Transaction

LEASE_COLUMNS = """l.id, l.worker_id, l.owner_user_id, u.username AS owner_username, l.launcher,
    l.request_id, l.spec, l.token_hash, l.authkey, l.state, l.scheduler_job_id, l.reason,
    l.initial_job_id, l.created_at, l.updated_at, l.observed_at, l.ready_at, l.finished_at,
    l.expires_at"""
LEASE_FROM = "leases AS l JOIN users AS u ON u.id = l.owner_user_id"
TERMINAL_STATES = ("ended", "failed", "cancelled")
# ``authkey`` of a claimed lease request whose Headscale key is still being minted.
MINTING = ""
# A claim still minting after this long was interrupted (server restart) and is failed.
MINTING_STALE_SECONDS = 300
_TERMINAL_SQL = "('ended', 'failed', 'cancelled')"


async def insert_ephemeral_worker(
    tx: Transaction, *, worker_id: str, name: str, group_id: str, owner_user_id: str, now: float
) -> None:
    await tx.execute(
        """INSERT INTO workers (id, name, kind, group_id, owner_user_id, status, created_at)
           VALUES (?, ?, 'ephemeral', ?, ?, 'offline', ?)""",
        (worker_id, name, group_id, owner_user_id, now),
    )


async def insert_lease(
    tx: Transaction,
    *,
    lease_id: str,
    worker_id: str,
    owner_user_id: str,
    launcher: str,
    request_id: str,
    spec_json: str,
    token_hash: str,
    authkey: str | None,
    now: float,
    expires_at: float,
) -> None:
    """Insert a reserved lease; raises ``IntegrityError`` on a duplicate request id or token hash."""
    await tx.execute(
        """INSERT INTO leases (id, worker_id, owner_user_id, launcher, request_id, spec, token_hash,
               authkey, state, created_at, updated_at, expires_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'reserved', ?, ?, ?)""",
        (lease_id, worker_id, owner_user_id, launcher, request_id, spec_json, token_hash, authkey,
         now, now, expires_at),
    )


async def complete_claim(tx: Transaction, lease_id: str, authkey: str) -> bool:
    """Store the minted pre-auth key of a claimed lease request, exactly once."""
    changed = await tx.execute(
        "UPDATE leases SET authkey=? WHERE id=? AND state='reserved' AND authkey=?",
        (authkey, lease_id, MINTING),
    )
    return changed > 0


async def delete_claim(tx: Transaction, lease_id: str) -> None:
    """Undo a claimed lease request whose key could not be minted (lease, worker, initial job)."""
    row = await tx.fetchone("SELECT worker_id FROM leases WHERE id=? AND authkey=?", (lease_id, MINTING))
    if row is None:
        return
    await tx.execute("DELETE FROM jobs WHERE lease_id=?", (lease_id,))
    await tx.execute("DELETE FROM leases WHERE id=?", (lease_id,))
    await tx.execute("DELETE FROM workers WHERE id=?", (row["worker_id"],))


async def set_initial_job(tx: Transaction, lease_id: str, job_id: str) -> None:
    await tx.execute("UPDATE leases SET initial_job_id=? WHERE id=?", (job_id, lease_id))


async def get_lease(conn: Conn, lease_id: str) -> Row | None:
    return await conn.fetchone(f"SELECT {LEASE_COLUMNS} FROM {LEASE_FROM} WHERE l.id=?", (lease_id,))


async def get_lease_by_request(conn: Conn, owner_user_id: str, request_id: str) -> Row | None:
    return await conn.fetchone(
        f"SELECT {LEASE_COLUMNS} FROM {LEASE_FROM} WHERE l.owner_user_id=? AND l.request_id=?",
        (owner_user_id, request_id),
    )


async def get_lease_by_token_hash(conn: Conn, token_hash: str) -> Row | None:
    return await conn.fetchone(
        f"SELECT {LEASE_COLUMNS} FROM {LEASE_FROM} WHERE l.token_hash=?", (token_hash,)
    )


async def get_lease_by_worker(conn: Conn, worker_id: str) -> Row | None:
    return await conn.fetchone(
        f"SELECT {LEASE_COLUMNS} FROM {LEASE_FROM} WHERE l.worker_id=?", (worker_id,)
    )


async def list_owner_leases(conn: Conn, owner_user_id: str) -> list[Row]:
    return await conn.fetchall(
        f"SELECT {LEASE_COLUMNS} FROM {LEASE_FROM} WHERE l.owner_user_id=? ORDER BY l.created_at DESC",
        (owner_user_id,),
    )


async def list_expired_ids(conn: Conn, *, now: float) -> list[str]:
    """Non-terminal leases past their deadline, and claims whose minting was interrupted."""
    rows = await conn.fetchall(
        f"""SELECT id FROM leases WHERE state NOT IN {_TERMINAL_SQL}
               AND (expires_at<=? OR (state='reserved' AND authkey=? AND created_at<=?))
            ORDER BY expires_at""",
        (now, MINTING, now - MINTING_STALE_SECONDS),
    )
    return [row["id"] for row in rows]


async def get_initial_job_spec(conn: Conn, job_id: str) -> Row | None:
    """The submitted fields of a lease's initial job (for idempotency digests)."""
    return await conn.fetchone(
        "SELECT name, command, gpu_count, cwd, expected_seconds FROM jobs WHERE id=?", (job_id,)
    )


async def record_observation(
    tx: Transaction,
    lease_id: str,
    *,
    state: str,
    scheduler_job_id: str | None,
    reason: str | None,
    observed_at: float,
    now: float,
) -> None:
    """Non-terminal client observation; ``None`` keeps the stored scheduler id / reason."""
    await tx.execute(
        """UPDATE leases SET state=?, scheduler_job_id=COALESCE(?, scheduler_job_id),
               reason=COALESCE(?, reason), observed_at=?, updated_at=? WHERE id=?""",
        (state, scheduler_job_id, reason, observed_at, now, lease_id),
    )


async def finish_lease(
    tx: Transaction,
    lease_id: str,
    *,
    state: str,
    scheduler_job_id: str | None,
    reason: str | None,
    observed_at: float | None,
    now: float,
) -> None:
    """Terminal transition; drops the stored pre-auth key."""
    await tx.execute(
        """UPDATE leases SET state=?, scheduler_job_id=COALESCE(?, scheduler_job_id),
               reason=COALESCE(?, reason), observed_at=COALESCE(?, observed_at), authkey=NULL,
               finished_at=?, updated_at=? WHERE id=?""",
        (state, scheduler_job_id, reason, observed_at, now, now, lease_id),
    )


async def mark_ready(
    tx: Transaction, lease_id: str, worker_id: str, *, now: float, slack_seconds: float
) -> bool:
    """reserved…starting → ready (single-use pre-auth key is spent); the execution deadline starts
    now: ``expires_at = ready_at + walltime_seconds + slack``. False if not applicable."""
    changed = await tx.execute(
        """UPDATE leases SET state='ready', ready_at=?, authkey=NULL, updated_at=?,
               expires_at=? + json_extract(spec, '$.walltime_seconds') + ?
           WHERE id=? AND worker_id=? AND state IN ('reserved', 'submitted', 'pending', 'starting')""",
        (now, now, now, slack_seconds, lease_id, worker_id),
    )
    return changed > 0


async def request_worker_stop(tx: Transaction, worker_id: str) -> None:
    await tx.execute("UPDATE workers SET stop_requested=1 WHERE id=?", (worker_id,))


async def list_releasable_nodes(conn: Conn, *, worker_id: str | None = None) -> list[Row]:
    """Offline, stop-requested ephemeral workers that still hold a Tailnet node (id, tailnet_node_id)."""
    sql = """SELECT id, tailnet_node_id FROM workers
             WHERE kind='ephemeral' AND stop_requested=1 AND status='offline' AND tailnet_node_id IS NOT NULL"""
    if worker_id is None:
        return await conn.fetchall(sql)
    return await conn.fetchall(sql + " AND id=?", (worker_id,))


async def clear_node_id(conn: Conn, worker_id: str, node_id: str) -> None:
    await conn.execute(
        "UPDATE workers SET tailnet_node_id=NULL WHERE id=? AND tailnet_node_id=?", (worker_id, node_id)
    )
