"""Storages and the per-group required sets (``storages``, ``group_storages``)."""

from __future__ import annotations

from ..database import Conn, Row, Transaction

STORAGE_COLUMNS = "id, name, description, created_at"

async def insert_storage(
    tx: Transaction, *, storage_id: str, name: str, description: str, now: float
) -> None:
    """Insert a storage; raises ``IntegrityError`` on a duplicate name."""
    await tx.execute(
        "INSERT INTO storages (id, name, description, created_at) VALUES (?, ?, ?, ?)",
        (storage_id, name, description, now),
    )

async def get_storage(conn: Conn, storage_id: str) -> Row | None:
    return await conn.fetchone(f"SELECT {STORAGE_COLUMNS} FROM storages WHERE id=?", (storage_id,))

async def list_storages(conn: Conn) -> list[Row]:
    return await conn.fetchall(f"SELECT {STORAGE_COLUMNS} FROM storages ORDER BY name")

async def existing_ids(conn: Conn, storage_ids: list[str]) -> set[str]:
    if not storage_ids:
        return set()
    rows = await conn.fetchall(
        f"SELECT id FROM storages WHERE id IN ({','.join('?' * len(storage_ids))})", storage_ids
    )
    return {row["id"] for row in rows}

async def names_by_id(conn: Conn, storage_ids: list[str]) -> dict[str, str]:
    """{id: name} of the given ids that exist."""
    if not storage_ids:
        return {}
    rows = await conn.fetchall(
        f"SELECT id, name FROM storages WHERE id IN ({','.join('?' * len(storage_ids))})", storage_ids
    )
    return {row["id"]: row["name"] for row in rows}

async def list_group_storages(conn: Conn, group_id: str) -> list[Row]:
    return await conn.fetchall(
        """SELECT s.id, s.name, s.description, s.created_at FROM storages AS s
           JOIN group_storages AS gs ON gs.storage_id = s.id
           WHERE gs.group_id=? ORDER BY s.name""",
        (group_id,),
    )

async def list_user_storages(conn: Conn, user_id: str) -> list[Row]:
    """Storages required by any group the user is a member of."""
    return await conn.fetchall(
        """SELECT DISTINCT s.id, s.name, s.description, s.created_at FROM storages AS s
           JOIN group_storages AS gs ON gs.storage_id = s.id
           JOIN group_members AS m ON m.group_id = gs.group_id
           WHERE m.user_id=? ORDER BY s.name""",
        (user_id,),
    )

async def set_group_storages(tx: Transaction, group_id: str, storage_ids: list[str]) -> None:
    """Replace the required set; raises ``IntegrityError`` for unknown storage ids."""
    await tx.execute("DELETE FROM group_storages WHERE group_id=?", (group_id,))
    await tx.executemany(
        "INSERT INTO group_storages (group_id, storage_id) VALUES (?, ?)",
        [(group_id, storage_id) for storage_id in dict.fromkeys(storage_ids)],
    )
