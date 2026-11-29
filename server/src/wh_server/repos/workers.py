"""Workers and the storages they observe (``workers``, ``worker_storages``)."""

from __future__ import annotations

import json
import re
from typing import Any

from ..database import Conn, Row, Transaction

ACTIVE_JOB_STATES = ("starting", "running", "stopping")

JSON_COLUMNS = (
    "tailnet_addresses", "tailnet_tags", "health_reasons", "gpus", "cpu", "ram", "disk", "environment",
)

def _decode(row: Row) -> Row:
    for column in JSON_COLUMNS:
        row[column] = json.loads(row[column])
    row["stop_requested"] = bool(row["stop_requested"])
    return row

def worker_hostname(kind: str, worker_id: str) -> str:
    """The DNS-safe Tailnet hostname / instance name of a worker: ``wh-<kind>-<8 hex of id>``."""
    return f"wh-{kind}-{re.sub(r'[^a-z0-9]', '', worker_id.lower())[:8]}"

async def get_worker_by_node(conn: Conn, node_id: str) -> Row | None:
    row = await conn.fetchone("SELECT * FROM workers WHERE tailnet_node_id=?", (node_id,))
    return _decode(row) if row else None

async def count_active_jobs(conn: Conn, worker_id: str) -> int:
    row = await conn.fetchone(
        f"SELECT COUNT(*) AS n FROM jobs WHERE worker_id=? AND state IN ({','.join('?' * len(ACTIVE_JOB_STATES))})",
        (worker_id, *ACTIVE_JOB_STATES),
    )
    return int(row["n"]) if row else 0

async def supersede(tx: Transaction, worker_id: str, *, by_worker_id: str) -> None:
    """Retire a worker row whose Tailnet node re-registered under a new worker id: it drops the
    node binding and goes offline; its jobs stay where they are (none is active, see registration)."""
    await tx.execute(
        """UPDATE workers SET tailnet_node_id=NULL, status='offline', health_reasons=?
           WHERE id=?""",
        (json.dumps([f"superseded by worker {by_worker_id}"]), worker_id),
    )

async def get_worker(conn: Conn, worker_id: str) -> Row | None:
    row = await conn.fetchone("SELECT * FROM workers WHERE id=?", (worker_id,))
    return _decode(row) if row else None

async def list_workers(conn: Conn) -> list[Row]:
    rows = await conn.fetchall("SELECT * FROM workers ORDER BY name, id")
    return [_decode(row) for row in rows]

async def list_workers_in_user_groups(conn: Conn, user_id: str) -> list[Row]:
    rows = await conn.fetchall(
        """SELECT w.* FROM workers AS w JOIN group_members AS m ON m.group_id = w.group_id
           WHERE m.user_id=? ORDER BY w.name, w.id""",
        (user_id,),
    )
    return [_decode(row) for row in rows]

async def insert_worker(
    tx: Transaction,
    *,
    worker_id: str,
    name: str,
    kind: str,
    group_id: str,
    owner_user_id: str | None,
    now: float,
) -> None:
    await tx.execute(
        """INSERT INTO workers (id, name, kind, group_id, owner_user_id, created_at)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (worker_id, name, kind, group_id, owner_user_id, now),
    )

async def record_registration(
    tx: Transaction, worker_id: str, *, fields: dict[str, Any], now: float
) -> None:
    """Store one registration's identity, self-report and health (JSON columns are encoded here)."""
    values = {
        key: json.dumps(value) if key in JSON_COLUMNS else value for key, value in fields.items()
    }
    assignments = ", ".join(f"{column}=:{column}" for column in values)
    await tx.execute(
        f"""UPDATE workers SET {assignments}, last_heartbeat=:now,
                registered_at=COALESCE(registered_at, :now) WHERE id=:worker_id""",
        {**values, "now": now, "worker_id": worker_id},
    )

async def mark_stale_offline(conn: Conn, *, cutoff: float) -> int:
    """Workers online/degraded whose last report is older than ``cutoff`` become offline."""
    return await conn.execute(
        """UPDATE workers SET status='offline'
           WHERE status != 'offline' AND (last_heartbeat IS NULL OR last_heartbeat < ?)""",
        (cutoff,),
    )

# ── Observed storages ─────────────────────────────────────────────────

async def replace_worker_storages(
    tx: Transaction, worker_id: str, observed: dict[str, str], *, now: float
) -> None:
    """Keep exactly the observed {storage_id: path}; a changed path forgets the write verification."""
    await tx.execute(
        f"""DELETE FROM worker_storages WHERE worker_id=?
            AND storage_id NOT IN ({",".join("?" * len(observed))})""",
        (worker_id, *observed),
    )
    await tx.executemany(
        """INSERT INTO worker_storages (worker_id, storage_id, path, observed_at)
           VALUES (?, ?, ?, ?)
           ON CONFLICT (worker_id, storage_id) DO UPDATE SET
               write_verified_at = CASE WHEN worker_storages.path = excluded.path
                                        THEN worker_storages.write_verified_at END,
               path = excluded.path, observed_at = excluded.observed_at""",
        [(worker_id, storage_id, path, now) for storage_id, path in observed.items()],
    )

async def list_worker_storages(conn: Conn, worker_id: str) -> list[Row]:
    return await conn.fetchall(
        """SELECT ws.storage_id, s.name, ws.path, ws.write_verified_at
           FROM worker_storages AS ws JOIN storages AS s ON s.id = ws.storage_id
           WHERE ws.worker_id=? ORDER BY s.name""",
        (worker_id,),
    )

async def list_online_storage_holders(conn: Conn, storage_id: str) -> list[Row]:
    """Online/degraded workers reporting a storage, oldest registration first."""
    rows = await conn.fetchall(
        """SELECT w.*, ws.path AS storage_path FROM worker_storages AS ws
           JOIN workers AS w ON w.id = ws.worker_id
           WHERE ws.storage_id=? AND w.status != 'offline'
             AND w.tailnet_dns_name IS NOT NULL AND w.ssh_user IS NOT NULL
             AND w.harness_dir IS NOT NULL
           ORDER BY w.registered_at, w.id""",
        (storage_id,),
    )
    return [_decode(row) for row in rows]

async def set_write_verified(conn: Conn, worker_id: str, storage_id: str, *, now: float) -> None:
    await conn.execute(
        "UPDATE worker_storages SET write_verified_at=? WHERE worker_id=? AND storage_id=?",
        (now, worker_id, storage_id),
    )
